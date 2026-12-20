from dataclasses import replace
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from yggdrasil.domain.entities.galleryinfo import Galleryinfo
from yggdrasil.domain.entities.info import Info
from yggdrasil.infrastructure.sqlalchemy.repositories.deletion import (
    SADeletionRepository,
)

from sunflower.infrastructure.sanic.app import Sunflower


@pytest_asyncio.fixture(autouse=True)
async def source_index(
    asgi_client: httpx.AsyncClient,
    sunflower: Sunflower,
    sample_galleryinfo: Galleryinfo,
    monkeypatch: pytest.MonkeyPatch,
):
    index = AsyncMock(return_value=[sample_galleryinfo.id])
    monkeypatch.setattr(
        sunflower.ctx.hitomi_la_galleryinfo_repository,
        "get_all_galleryinfo_ids",
        index,
    )
    return index


@pytest.mark.asyncio
async def test_mirror_nhentaigalleryid(
    asgi_client: httpx.AsyncClient,
    sunflower: Sunflower,
    sample_galleryinfo: Galleryinfo,
    sample_info: Info,
    monkeypatch: pytest.MonkeyPatch,
):
    ctx = sunflower.ctx
    updated = replace(sample_galleryinfo, nhentaigalleryid=467613)
    monkeypatch.setattr(
        ctx.hitomi_la_galleryinfo_repository,
        "get_galleryinfo",
        AsyncMock(return_value=updated),
    )

    await ctx.mirroring_task.perform_integrity_check((updated.id,))

    stored = await ctx.sa_galleryinfo_repository.get_galleryinfo_without_deleted(
        updated.id
    )
    assert stored == updated
    assert await ctx.mongodb_repository.get_info(updated.id) == sample_info


@pytest.mark.asyncio
async def test_mirror_updated_galleryinfo(
    asgi_client: httpx.AsyncClient,
    sunflower: Sunflower,
    sample_galleryinfo: Galleryinfo,
    monkeypatch: pytest.MonkeyPatch,
):
    ctx = sunflower.ctx
    updated = replace(sample_galleryinfo, title="Updated", nhentaigalleryid=467613)
    monkeypatch.setattr(
        ctx.hitomi_la_galleryinfo_repository,
        "get_galleryinfo",
        AsyncMock(return_value=updated),
    )

    await ctx.mirroring_task.perform_integrity_check((updated.id,))

    stored = await ctx.sa_galleryinfo_repository.get_galleryinfo_without_deleted(
        updated.id
    )
    assert stored == updated
    assert await ctx.mongodb_repository.get_info(updated.id) == Info.from_galleryinfo(
        updated
    )


@pytest.mark.asyncio
async def test_confirm_source_deletion_and_restore(
    sunflower: Sunflower,
    sample_galleryinfo: Galleryinfo,
    sample_info: Info,
    source_index: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
):
    ctx = sunflower.ctx
    id = sample_galleryinfo.id
    source_index.return_value = [id + 1]
    source = AsyncMock(return_value=None)
    monkeypatch.setattr(ctx.hitomi_la_galleryinfo_repository, "get_galleryinfo", source)
    deletions = SADeletionRepository(ctx.sa)
    # A legacy index may contain more than one search document for a gallery.
    await ctx.mongodb_repository.add_info(sample_info)

    await ctx.mirroring_task.perform_mirroring()
    assert await deletions.get_deleted_galleryinfo_ids() == []
    assert await ctx.mongodb_repository.count_info() == 2
    assert ctx.mirroring_task.deletions.pending_ids == {id}

    await ctx.mirroring_task.perform_mirroring()
    assert await deletions.get_deleted_galleryinfo_ids() == [id]
    assert await ctx.sa_galleryinfo_repository.get_galleryinfo(id) == sample_galleryinfo
    assert (
        await ctx.sa_galleryinfo_repository.get_all_galleryinfo_ids_without_deleted()
        == []
    )
    assert await ctx.mongodb_repository.count_info() == 0

    await ctx.mirroring_task.perform_mirroring()
    assert await ctx.mongodb_repository.get_info(id) is None

    source_index.return_value = [id]
    source.return_value = sample_galleryinfo
    await ctx.mirroring_task.perform_mirroring()

    assert await deletions.get_deleted_galleryinfo_ids() == []
    assert (
        await ctx.sa_galleryinfo_repository.get_all_galleryinfo_ids_without_deleted()
        == [id]
    )
    assert await ctx.mongodb_repository.get_info(id) == Info.from_galleryinfo(
        sample_galleryinfo
    )
    assert await ctx.mongodb_repository.count_info() == 1


@pytest.mark.asyncio
async def test_unlisted_gallery_serving_a_different_id_preserves_original(
    sunflower: Sunflower,
    sample_galleryinfo: Galleryinfo,
    sample_info: Info,
    source_index: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
):
    ctx = sunflower.ctx
    id = sample_galleryinfo.id
    source_index.return_value = [id + 1]

    async def get_galleryinfo(requested_id: int):
        if requested_id == id:
            return replace(
                sample_galleryinfo,
                id=id + 1,
                title="Replacement",
                nhentaigalleryid=467613,
            )
        return None

    monkeypatch.setattr(
        ctx.hitomi_la_galleryinfo_repository, "get_galleryinfo", get_galleryinfo
    )
    await ctx.mirroring_task.perform_mirroring()
    await ctx.mirroring_task.perform_mirroring()

    assert await ctx.sa_galleryinfo_repository.get_galleryinfo(id) == sample_galleryinfo
    assert await ctx.mongodb_repository.get_info(id) == sample_info
    assert await SADeletionRepository(ctx.sa).get_deleted_galleryinfo_ids() == []
    assert not ctx.mirroring_task.deletions.pending_ids


@pytest.mark.asyncio
async def test_restore_updated_gallery_on_full_check(
    sunflower: Sunflower,
    sample_galleryinfo: Galleryinfo,
    monkeypatch: pytest.MonkeyPatch,
):
    ctx = sunflower.ctx
    id = sample_galleryinfo.id
    deletions = SADeletionRepository(ctx.sa)
    await deletions.mark_galleryinfo_deleted(id)
    await ctx.mongodb_repository.delete_info(id)
    updated = replace(sample_galleryinfo, title="Restored", nhentaigalleryid=467613)
    monkeypatch.setattr(
        ctx.hitomi_la_galleryinfo_repository,
        "get_galleryinfo",
        AsyncMock(return_value=updated),
    )

    await ctx.mirroring_task.perform_full_integrity_check()

    assert await deletions.get_deleted_galleryinfo_ids() == []
    assert (
        await ctx.sa_galleryinfo_repository.get_galleryinfo_without_deleted(id)
        == updated
    )
    assert await ctx.mongodb_repository.get_info(id) == Info.from_galleryinfo(updated)


@pytest.mark.asyncio
async def test_retry_interrupted_search_removal(
    sunflower: Sunflower,
    sample_galleryinfo: Galleryinfo,
    sample_info: Info,
    source_index: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
):
    ctx = sunflower.ctx
    id = sample_galleryinfo.id
    deletions = SADeletionRepository(ctx.sa)
    source_index.return_value = [id + 1]
    monkeypatch.setattr(
        ctx.hitomi_la_galleryinfo_repository,
        "get_galleryinfo",
        AsyncMock(return_value=None),
    )
    await ctx.mongodb_repository.add_info(replace(sample_info, id=id + 2))
    await ctx.mirroring_task.perform_integrity_check((id, id))
    assert await deletions.get_deleted_galleryinfo_ids() == []

    with monkeypatch.context() as failure:
        failure.setattr(
            ctx.mongodb_repository,
            "delete_info",
            AsyncMock(side_effect=ConnectionError()),
        )
        with pytest.raises(ConnectionError):
            await ctx.mirroring_task.perform_integrity_check((id,))
    assert await deletions.get_deleted_galleryinfo_ids() == [id]
    assert await ctx.mongodb_repository.count_info() == 2

    await ctx.mirroring_task.perform_mirroring()

    assert await ctx.mongodb_repository.get_info(id) is None
    assert await ctx.mongodb_repository.get_all_info_ids() == [id + 2]
    assert await ctx.sa_galleryinfo_repository.get_galleryinfo(id) == sample_galleryinfo


@pytest.mark.asyncio
async def test_retry_interrupted_search_restore(
    sunflower: Sunflower,
    sample_galleryinfo: Galleryinfo,
    monkeypatch: pytest.MonkeyPatch,
):
    ctx = sunflower.ctx
    id = sample_galleryinfo.id
    deletions = SADeletionRepository(ctx.sa)
    await deletions.mark_galleryinfo_deleted(id)
    await ctx.mongodb_repository.delete_info(id)
    monkeypatch.setattr(
        ctx.hitomi_la_galleryinfo_repository,
        "get_galleryinfo",
        AsyncMock(return_value=sample_galleryinfo),
    )

    with monkeypatch.context() as failure:
        failure.setattr(
            ctx.mongodb_repository,
            "update_info",
            AsyncMock(side_effect=ConnectionError()),
        )
        with pytest.raises(ConnectionError):
            await ctx.mirroring_task.perform_mirroring()
    assert await deletions.get_deleted_galleryinfo_ids() == []
    assert await ctx.mongodb_repository.get_info(id) is None

    await ctx.mirroring_task.perform_mirroring()

    assert await ctx.mongodb_repository.get_info(id) == Info.from_galleryinfo(
        sample_galleryinfo
    )
    assert await ctx.mongodb_repository.count_info() == 1
