import math
from asyncio import Lock, as_completed, gather, sleep, to_thread
from dataclasses import dataclass, replace
from datetime import datetime
from time import tzname
from typing import Any, Callable, Coroutine, Generator

from deepdiff import DeepDiff
from sanic.log import logger
from yggdrasil.application.usecases.create.galleryinfo import CreateGalleryinfoUseCase
from yggdrasil.application.usecases.create.info import CreateInfoUseCase
from yggdrasil.application.usecases.get.galleryinfo import (
    GetAllGalleryinfoIdsUseCase,
    GetAllGalleryinfoIdsWithoutDeletedUseCase,
    GetGalleryinfoUseCase,
)
from yggdrasil.application.usecases.get.info import GetAllInfoIdsUseCase
from yggdrasil.application.usecases.update.galleryinfo import UpdateGalleryinfoUseCase
from yggdrasil.application.usecases.update.info import UpdateInfoUseCase
from yggdrasil.domain.entities.galleryinfo import Galleryinfo
from yggdrasil.domain.entities.info import Info
from yggdrasil.domain.exceptions import GalleryinfoNotFound, SourceUnavailable
from yggdrasil.domain.repositories.deletion import DeletionRepository
from yggdrasil.domain.serializer import Serializer
from yggdrasil.infrastructure.hitomila.repositories.galleryinfo import (
    HitomiLaGalleryinfoRepository,
)
from yggdrasil.infrastructure.mongodb.repositories.info import MongoDBInfoRepository
from yggdrasil.infrastructure.sqlalchemy.repositories.galleryinfo import (
    SAGalleryinfoRepository,
)

from sunflower import __version__
from sunflower.application.tasks.deletion import GalleryDeletionTracker


def now() -> str:
    return f"({tzname[0]}) {datetime.now()}"


@dataclass
class MirroringStatus(Serializer):
    version: str
    index_files: list[str]
    total_items: int
    batch_total: int
    batch_completed: int
    items_processed: int
    is_mirroring_galleryinfo: bool
    is_converting_to_info: bool
    is_checking_integrity: bool
    last_checked_at: str
    last_mirrored_at: str

    def reset(self) -> None:
        self.batch_completed = 0
        self.total_items = 0
        self.batch_total = 0

    @classmethod
    def default(cls) -> "MirroringStatus":
        return cls(
            version=__version__,
            index_files=[],
            total_items=0,
            batch_total=0,
            batch_completed=0,
            items_processed=0,
            is_mirroring_galleryinfo=False,
            is_converting_to_info=False,
            is_checking_integrity=False,
            last_checked_at="",
            last_mirrored_at="",
        )


class MirroringTask:
    REMOTE_CONCURRENT_SIZE: int = 50
    LOCAL_CONCURRENT_SIZE: int = 25
    INTEGRITY_PARTIAL_CHECK_RANGE_SIZE: int = 100

    def __init__(
        self,
        hitomi_la_repo: HitomiLaGalleryinfoRepository,
        sqlalchemy_repo: SAGalleryinfoRepository,
        mongodb_repo: MongoDBInfoRepository,
        run_as_once: bool,
        *,
        deletion_repository: DeletionRepository,
        integrity_check_enabled: bool = True,
    ) -> None:
        self.hitomi_la = hitomi_la_repo
        self.sqlalchemy = sqlalchemy_repo
        self.mongodb = mongodb_repo
        self.run_as_once = run_as_once
        self.status = MirroringStatus.default()
        self.status.index_files = hitomi_la_repo.hitomi_la.index_files
        self._task_lock = Lock()
        self.deletions = GalleryDeletionTracker(
            sqlalchemy_repo, deletion_repository, mongodb_repo
        )
        self._retry_ids: set[int] = set()
        self.integrity_check_enabled = integrity_check_enabled

    # Edge case: 1783616 <=> 1669497
    async def _preprocess(
        self, execute: Callable[[int], Coroutine[Any, Any, Galleryinfo]], id: int
    ) -> Galleryinfo:
        galleryinfo = await execute(id)
        galleryinfo.id = id
        return galleryinfo

    async def _begin_check(self) -> set[int]:
        try:
            listed: set[int] = set(
                await GetAllGalleryinfoIdsUseCase(self.hitomi_la).execute()
            )
        except SourceUnavailable:
            listed = set()
        await self.deletions.begin_check(listed)
        if not listed:
            logger.warning("Invalid source index. Retrying on the next check.")
        return listed

    async def _read_origin(self, ids: tuple[int, ...]) -> list[Galleryinfo]:
        found: list[Galleryinfo] = []
        read = GetGalleryinfoUseCase(self.hitomi_la).execute
        results = await gather(
            *(self._preprocess(read, id) for id in ids), return_exceptions=True
        )
        for id, result in zip(ids, results, strict=True):
            if isinstance(result, SourceUnavailable):
                self.deletions.reset(id)
                self._retry_ids.add(id)
                logger.warning(f"Retrying gallery {id} on the next check.")
                continue
            self._retry_ids.discard(id)
            if isinstance(result, GalleryinfoNotFound):
                await self.deletions.missing(id)
                continue
            if isinstance(result, BaseException):
                raise result
            self.deletions.reset(id)
            found.append(result)
        return found

    def _get_splited_id(
        self, ids: tuple[int, ...], size: int
    ) -> Generator[tuple[int, ...]]:
        for i in range(0, len(ids), size):
            yield tuple(ids[i : i + size])

    async def _process_in_jobs(
        self,
        ids: tuple[int, ...],
        process_function: Callable[[tuple[int, ...]], Any],
        *,
        is_remote: bool,
    ) -> None:
        size = self.REMOTE_CONCURRENT_SIZE if is_remote else self.LOCAL_CONCURRENT_SIZE
        self.status.total_items = len(ids)
        self.status.batch_total = math.ceil(len(ids) / size)

        for job in self._get_splited_id(ids, size):
            await process_function(job)
            self.status.batch_completed += 1

        self.status.reset()
        self.status.items_processed = len(ids)

    async def _fetch_and_store_galleryinfo(
        self, ids: tuple[int, ...], target_repository: SAGalleryinfoRepository
    ) -> None:
        for result in await self._read_origin(ids):
            await CreateGalleryinfoUseCase(target_repository).execute(result)

    async def _fetch_and_store_info(self, ids: tuple[int, ...]) -> None:
        tasks = [GetGalleryinfoUseCase(self.sqlalchemy).execute(id) for id in ids]
        async for result in as_completed(tasks):
            result = await result
            await CreateInfoUseCase(self.mongodb).execute(Info.from_galleryinfo(result))

    async def _integrity_check(self, ids: tuple[int, ...]) -> None:
        for remote_result in await self._read_origin(ids):
            try:
                local_result = await GetGalleryinfoUseCase(self.sqlalchemy).execute(
                    remote_result.id
                )
            except GalleryinfoNotFound:
                continue
            if remote_result.id in self.deletions.deleted_ids:
                if local_result != remote_result:
                    await UpdateGalleryinfoUseCase(self.sqlalchemy).execute(
                        local_result, remote_result
                    )
                await self.deletions.restore(remote_result)
                continue
            if local_result == remote_result:
                continue
            # A newly linked external ID is an expected change during a refresh.
            updated = replace(
                local_result, nhentaigalleryid=remote_result.nhentaigalleryid
            )
            # Skip quadratic matching of added and removed files when testing equality.
            if updated != remote_result and await to_thread(
                DeepDiff,
                updated.to_dict(),
                remote_result.to_dict(),
                ignore_order=True,
                cutoff_intersection_for_pairs=0,
            ):
                logger.warning(f"Integrity check failed for ID {remote_result.id}")
                # Keep the difference visible for the next check if a write fails.
                info = Info.from_galleryinfo(remote_result)
                if info != Info.from_galleryinfo(local_result):
                    await UpdateInfoUseCase(self.mongodb).execute(info)
                updated = remote_result
            if updated != local_result:
                await UpdateGalleryinfoUseCase(self.sqlalchemy).execute(
                    local_result, updated
                )

    async def _check_galleries(
        self, ids: tuple[int, ...], *, presence_only: bool = False
    ) -> None:
        if not ids:
            return
        self.status.is_checking_integrity = True
        # Only completed lookups may carry a pending result into the next check.
        self.deletions.pending_ids.difference_update(ids)
        before = self.deletions.deleted_ids.copy()
        try:
            process = self._read_origin if presence_only else self._integrity_check
            await self._process_in_jobs(ids, process, is_remote=False)
            if before != self.deletions.deleted_ids:
                self.status.last_mirrored_at = now()
            logger.info(
                f"Gallery deletion check: {len(self.deletions.pending_ids)} pending, "
                f"{len(self.deletions.deleted_ids)} confirmed"
            )
        finally:
            self.status.is_checking_integrity = False
            self.status.reset()

    async def perform_integrity_check(self, ids: tuple[int, ...]) -> None:
        async with self._task_lock:
            if (
                self.status.is_mirroring_galleryinfo
                or self.status.is_converting_to_info
            ):
                return
            if ids and await self._begin_check():
                await self._check_galleries(tuple(dict.fromkeys(ids)))

    async def perform_full_integrity_check(self) -> None:
        ids = await GetAllGalleryinfoIdsUseCase(self.sqlalchemy).execute()
        await self.perform_integrity_check(tuple(ids))

    async def perform_partial_integrity_check(self) -> None:
        if self.INTEGRITY_PARTIAL_CHECK_RANGE_SIZE <= 0:
            return
        ids = await GetAllGalleryinfoIdsUseCase(self.sqlalchemy).execute()
        await self.perform_integrity_check(
            tuple(ids[-self.INTEGRITY_PARTIAL_CHECK_RANGE_SIZE :])
        )

    async def start_partial_integrity_check(
        self,
        partial_check_delay: float,
    ) -> None:
        logger.info(
            f"Starting partial integrity check task with partial check delay: {partial_check_delay}"
        )
        while True:
            await sleep(partial_check_delay)
            await self.perform_partial_integrity_check()

            if self.run_as_once:
                break

    async def start_full_integrity_check(
        self,
        full_check_delay: float,
    ) -> None:
        logger.info(
            f"Starting full integrity check task with full check delay: {full_check_delay}"
        )
        while True:
            await sleep(full_check_delay)
            await self.perform_full_integrity_check()

            if self.run_as_once:
                break

    async def perform_mirroring(self) -> None:
        self.status.items_processed = 0
        listed = await self._begin_check()
        checked: set[int] = set()
        if listed:
            stored = set(await GetAllGalleryinfoIdsUseCase(self.sqlalchemy).execute())
            self._retry_ids.intersection_update(stored)
            new_ids = listed - stored
            if new_ids:
                self.status.is_mirroring_galleryinfo = True
                try:
                    await self._process_in_jobs(
                        tuple(new_ids),
                        lambda batch: self._fetch_and_store_galleryinfo(
                            batch, self.sqlalchemy
                        ),
                        is_remote=True,
                    )
                finally:
                    self.status.is_mirroring_galleryinfo = False

            if self.integrity_check_enabled:
                deleted = self.deletions.deleted_ids
                # Unlisted URLs can serve another gallery. A presence check
                # must never replace an existing record with the response body.
                unlisted = stored - listed - deleted
                await self._check_galleries(tuple(unlisted), presence_only=True)
                refresh = (deleted & listed) | (self._retry_ids & stored & listed)
                await self._check_galleries(tuple(refresh))
                checked = unlisted | refresh

        # Reconcile writes interrupted between PostgreSQL and MongoDB.
        active = set(
            await GetAllGalleryinfoIdsWithoutDeletedUseCase(self.sqlalchemy).execute()
        )
        indexed = set(await GetAllInfoIdsUseCase(self.mongodb).execute())
        for id in self.deletions.deleted_ids & indexed:
            await self.deletions.hide(id)

        missing = active - indexed
        if missing:
            self.status.is_converting_to_info = True
            try:
                await self._process_in_jobs(
                    tuple(missing), self._fetch_and_store_info, is_remote=False
                )
                self.status.last_mirrored_at = now()
            finally:
                self.status.is_converting_to_info = False
            if listed and self.integrity_check_enabled:
                await self._check_galleries(tuple(missing - checked))

    async def start_mirroring(self, delay: float) -> None:
        logger.info(f"Starting mirroring task with delay: {delay}")
        while True:
            self.status.last_checked_at = now()
            async with self._task_lock:
                if not self.status.is_checking_integrity:
                    try:
                        await self.perform_mirroring()
                    finally:
                        self.status.is_converting_to_info = False
                        self.status.is_mirroring_galleryinfo = False
                        self.status.reset()

                if self.run_as_once:
                    break

            await sleep(delay)
