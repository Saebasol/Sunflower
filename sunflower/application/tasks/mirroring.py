import math
from asyncio import Lock, as_completed, sleep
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
    GetGalleryinfoWithoutDeletedUseCase,
)
from yggdrasil.application.usecases.get.info import GetAllInfoIdsUseCase
from yggdrasil.application.usecases.update.galleryinfo import UpdateGalleryinfoUseCase
from yggdrasil.application.usecases.update.info import UpdateInfoUseCase
from yggdrasil.domain.entities.galleryinfo import Galleryinfo
from yggdrasil.domain.entities.info import Info
from yggdrasil.domain.exceptions import GalleryinfoNotFound
from yggdrasil.domain.serializer import Serializer
from yggdrasil.infrastructure.hitomila.repositories.galleryinfo import (
    HitomiLaGalleryinfoRepository,
)
from yggdrasil.infrastructure.mongodb.repositories.info import MongoDBInfoRepository
from yggdrasil.infrastructure.sqlalchemy.repositories.galleryinfo import (
    SAGalleryinfoRepository,
)

from sunflower import __version__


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
    ) -> None:
        self.hitomi_la = hitomi_la_repo
        self.sqlalchemy = sqlalchemy_repo
        self.mongodb = mongodb_repo
        self.run_as_once = run_as_once
        self.status = MirroringStatus.default()
        self.status.index_files = hitomi_la_repo.hitomi_la.index_files
        self._task_lock = Lock()
        self.skip_ids: set[int] = set()

    # Edge case: 1783616 <=> 1669497
    async def _preprocess(
        self, execute: Callable[[int], Coroutine[Any, Any, Galleryinfo]], id: int
    ) -> Galleryinfo:
        galleryinfo = await execute(id)
        galleryinfo.id = id
        return galleryinfo

    async def _get_differences(
        self,
        source_usecase: GetAllGalleryinfoIdsUseCase
        | GetAllGalleryinfoIdsWithoutDeletedUseCase,
        target_usecase: GetAllGalleryinfoIdsUseCase | GetAllInfoIdsUseCase,
    ) -> tuple[int, ...]:
        source_ids = await source_usecase.execute()
        target_ids = await target_usecase.execute()
        return tuple(set(source_ids) - set(target_ids))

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
        tasks = [
            self._preprocess(GetGalleryinfoUseCase(self.hitomi_la).execute, id)
            for id in ids
        ]
        async for result in as_completed(tasks):
            result = await result
            await CreateGalleryinfoUseCase(target_repository).execute(result)

    async def _fetch_and_store_info(self, ids: tuple[int, ...]) -> None:
        tasks = [GetGalleryinfoUseCase(self.sqlalchemy).execute(id) for id in ids]
        async for result in as_completed(tasks):
            result = await result
            await CreateInfoUseCase(self.mongodb).execute(Info.from_galleryinfo(result))

    async def _integrity_check(self, ids: tuple[int, ...]) -> None:
        async def __safety(id: int) -> Galleryinfo | None:
            try:
                return await self._preprocess(
                    GetGalleryinfoUseCase(self.hitomi_la).execute, id
                )
            except GalleryinfoNotFound:
                logger.warning(
                    f"Galleryinfo with ID {id} not found remotely. Maybe deleted?"
                    " I'll skip it and not check it next time."
                )
                self.skip_ids.add(id)

        tasks = [__safety(id) for id in ids]
        async for result in as_completed(tasks):
            remote_result = await result
            if remote_result is None:
                continue
            try:
                local_result = await GetGalleryinfoWithoutDeletedUseCase(
                    self.sqlalchemy
                ).execute(remote_result.id)
            except GalleryinfoNotFound:
                continue
            if local_result == remote_result:
                continue
            # A newly linked external ID is an expected change during a refresh.
            updated = replace(
                local_result, nhentaigalleryid=remote_result.nhentaigalleryid
            )
            diff = DeepDiff(
                updated.to_dict(),
                remote_result.to_dict(),
                ignore_order=True,
            )
            if diff:
                logger.warning(
                    f"Integrity check failed for ID {remote_result.id}: {diff}"
                )
                # Keep the difference visible for the next check if a write fails.
                info = Info.from_galleryinfo(remote_result)
                if info != Info.from_galleryinfo(local_result):
                    await UpdateInfoUseCase(self.mongodb).execute(info)
                updated = remote_result
            if updated != local_result:
                await UpdateGalleryinfoUseCase(self.sqlalchemy).execute(
                    local_result, updated
                )

    async def perform_integrity_check(self, ids: tuple[int, ...]) -> None:
        async with self._task_lock:
            if (
                not self.status.is_mirroring_galleryinfo
                and not self.status.is_converting_to_info
            ):
                self.status.is_checking_integrity = True
                try:
                    await self._process_in_jobs(
                        ids,
                        self._integrity_check,
                        is_remote=False,
                    )
                except:
                    self.skip_ids.clear()
                finally:
                    self.status.is_checking_integrity = False
                    self.status.reset()

    async def perform_full_integrity_check(self) -> None:
        all_info_ids = await GetAllInfoIdsUseCase(self.mongodb)
        ids_to_check = set(all_info_ids) - set(self.skip_ids)
        await self.perform_integrity_check(tuple(ids_to_check))

    async def perform_partial_integrity_check(self) -> None:
        all_info_ids = await GetAllInfoIdsUseCase(self.mongodb)
        ids_to_check = set(all_info_ids) - set(self.skip_ids)
        await self.perform_integrity_check(
            tuple(ids_to_check)[: self.INTEGRITY_PARTIAL_CHECK_RANGE_SIZE]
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
        remote_differences = await self._get_differences(
            GetAllGalleryinfoIdsUseCase(self.hitomi_la),
            GetAllGalleryinfoIdsUseCase(self.sqlalchemy),
        )

        if remote_differences:
            self.status.is_mirroring_galleryinfo = True
            await self._process_in_jobs(
                remote_differences,
                lambda batch: self._fetch_and_store_galleryinfo(batch, self.sqlalchemy),
                is_remote=True,
            )
            self.status.is_mirroring_galleryinfo = False

        local_differences = await self._get_differences(
            GetAllGalleryinfoIdsWithoutDeletedUseCase(self.sqlalchemy),
            GetAllInfoIdsUseCase(self.mongodb),
        )

        if local_differences:
            self.status.is_converting_to_info = True
            await self._process_in_jobs(
                local_differences, self._fetch_and_store_info, is_remote=False
            )
            self.status.is_converting_to_info = False
            self.status.last_mirrored_at = now()

        await self._process_in_jobs(
            local_differences, self._integrity_check, is_remote=False
        )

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
