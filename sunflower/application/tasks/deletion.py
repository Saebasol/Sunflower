from yggdrasil.application.usecases.create.deletion import (
    CreateGalleryinfoDeletionUseCase,
)
from yggdrasil.application.usecases.delete.deletion import RestoreGalleryinfoUseCase
from yggdrasil.application.usecases.delete.info import DeleteInfoUseCase
from yggdrasil.application.usecases.get.deletion import GetDeletedGalleryinfoIdsUseCase
from yggdrasil.application.usecases.update.info import UpdateInfoUseCase
from yggdrasil.domain.entities.galleryinfo import Galleryinfo
from yggdrasil.domain.entities.info import Info
from yggdrasil.domain.exceptions import GalleryinfoNotFound, InfoNotFound
from yggdrasil.domain.repositories.deletion import DeletionRepository
from yggdrasil.domain.repositories.galleryinfo import GalleryinfoRepository
from yggdrasil.domain.repositories.info import InfoRepository


class GalleryDeletionTracker:
    """Only confirmed source deletions survive a process restart."""

    def __init__(
        self,
        galleries: GalleryinfoRepository,
        deletions: DeletionRepository,
        search: InfoRepository,
    ) -> None:
        self._get_deleted = GetDeletedGalleryinfoIdsUseCase(deletions)
        self._mark = CreateGalleryinfoDeletionUseCase(deletions, galleries)
        self._restore = RestoreGalleryinfoUseCase(deletions)
        self._hide = DeleteInfoUseCase(search)
        self._index = UpdateInfoUseCase(search)
        self.deleted_ids: set[int] = set()
        self.pending_ids: set[int] = set()
        self._listed: set[int] = set()
        self._previous: set[int] = set()

    async def begin_check(self, listed: set[int]) -> None:
        self._listed = listed
        self.deleted_ids = set(await self._get_deleted.execute())
        if not listed:
            self.pending_ids.clear()
        self.pending_ids.difference_update(listed, self.deleted_ids)
        # A duplicate ID or a retry within this check cannot count twice.
        self._previous = self.pending_ids.copy()

    def reset(self, id: int) -> None:
        self.pending_ids.discard(id)
        self._previous.discard(id)

    async def missing(self, id: int) -> None:
        if not self._listed or id in self._listed or id in self.deleted_ids:
            return
        if id not in self._previous:
            self.pending_ids.add(id)
            return
        self.reset(id)
        try:
            await self._mark.execute(id)
        except GalleryinfoNotFound:
            return
        self.deleted_ids.add(id)
        await self.hide(id)

    async def hide(self, id: int) -> None:
        try:
            await self._hide.execute(id)
        except InfoNotFound:
            pass

    async def restore(self, gallery: Galleryinfo) -> None:
        await self._restore.execute(gallery.id)
        self.deleted_ids.discard(gallery.id)
        await self._index.execute(Info.from_galleryinfo(gallery))
