from dataclasses import replace
from unittest.mock import AsyncMock

import httpx
import pytest
from yggdrasil.domain.entities.galleryinfo import Galleryinfo
from yggdrasil.domain.entities.info import Info

from sunflower.infrastructure.sanic.app import Sunflower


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
