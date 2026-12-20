# pyright: reportPrivateUsage=false
from dataclasses import replace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from yggdrasil.domain.entities.galleryinfo import Galleryinfo
from yggdrasil.domain.entities.info import Info
from yggdrasil.domain.exceptions import SourceUnavailable

from sunflower.application.tasks.mirroring import (
    MirroringStatus,
    MirroringTask,
    now,
)


@pytest.fixture
def mock_hitomi_la_repo():
    repo = MagicMock()
    repo.get_all_galleryinfo_ids = AsyncMock(return_value=[1, 2, 3])
    repo.hitomi_la.index_files = ["file1.js", "file2.js"]
    return repo


@pytest.fixture
def mock_sqlalchemy_repo():
    repo = MagicMock()
    repo.get_all_galleryinfo_ids = AsyncMock(return_value=[1, 2, 3])
    repo.get_all_galleryinfo_ids_without_deleted = AsyncMock(return_value=[1, 2, 3])
    return repo


@pytest.fixture
def mock_mongodb_repo():
    repo = MagicMock()
    repo.get_all_info_ids = AsyncMock(return_value=[1, 2, 3])
    return repo


@pytest.fixture
def mock_deletion_repo():
    repo = AsyncMock()
    repo.get_deleted_galleryinfo_ids.return_value = []
    return repo


@pytest.fixture
def status_dict() -> dict[str, Any]:
    return {
        "index_files": [],
        "total_items": 0,
        "batch_total": 0,
        "batch_completed": 0,
        "items_processed": 0,
        "is_mirroring_galleryinfo": False,
        "is_converting_to_info": False,
        "is_checking_integrity": False,
        "last_checked_at": "",
        "last_mirrored_at": "",
    }


@pytest.fixture
def mirroring_task(
    mock_hitomi_la_repo: MagicMock,
    mock_sqlalchemy_repo: MagicMock,
    mock_mongodb_repo: MagicMock,
    mock_deletion_repo: AsyncMock,
    status_dict: dict[str, Any],
):
    return MirroringTask(
        mock_hitomi_la_repo,
        mock_sqlalchemy_repo,
        mock_mongodb_repo,
        run_as_once=True,
        deletion_repository=mock_deletion_repo,
    )


def test_mirroring_status_default():
    status = MirroringStatus.default()
    assert status.index_files == []
    assert status.total_items == 0
    assert status.batch_total == 0
    assert status.batch_completed == 0
    assert status.items_processed == 0
    assert status.is_mirroring_galleryinfo is False
    assert status.is_converting_to_info is False
    assert status.is_checking_integrity is False
    assert status.last_checked_at == ""
    assert status.last_mirrored_at == ""


def test_mirroring_status_reset():
    status = MirroringStatus.default()
    status.batch_completed = 10
    status.total_items = 100
    status.batch_total = 20
    status.reset()
    assert status.batch_completed == 0
    assert status.total_items == 0
    assert status.batch_total == 0


def test_mirroring_task_init(
    mirroring_task: MirroringTask,
    mock_hitomi_la_repo: MagicMock,
    status_dict: dict[str, Any],
):
    assert mirroring_task.hitomi_la == mock_hitomi_la_repo
    assert mirroring_task.status.index_files == ["file1.js", "file2.js"]
    assert mirroring_task.deletions.pending_ids == set()
    assert mirroring_task.REMOTE_CONCURRENT_SIZE == 50
    assert mirroring_task.LOCAL_CONCURRENT_SIZE == 25
    assert mirroring_task.INTEGRITY_PARTIAL_CHECK_RANGE_SIZE == 100


@pytest.mark.asyncio
async def test_preprocess(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    async def mock_execute(id: int) -> Galleryinfo:
        galleryinfo = sample_galleryinfo
        galleryinfo.id = 999  # Different ID to test preprocessing
        return galleryinfo

    result = await mirroring_task._preprocess(mock_execute, 12345)
    assert result.id == 12345  # Should be overridden by preprocessing


@pytest.mark.asyncio
async def test_begin_check_resets_pending_for_listed_galleries(
    mirroring_task: MirroringTask,
):
    mirroring_task.deletions.pending_ids.update({1, 4})

    assert await mirroring_task._begin_check() == {1, 2, 3}
    assert mirroring_task.deletions.pending_ids == {4}


def test_get_splited_id(mirroring_task: MirroringTask):
    ids = (1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
    size = 3
    result = list(mirroring_task._get_splited_id(ids, size))
    expected = [(1, 2, 3), (4, 5, 6), (7, 8, 9), (10,)]
    assert result == expected


def test_get_splited_id_empty(mirroring_task: MirroringTask):
    ids = ()
    size = 3
    result = list(mirroring_task._get_splited_id(ids, size))
    assert result == []


@pytest.mark.asyncio
async def test_process_in_jobs_remote(mirroring_task: MirroringTask):
    ids = (1, 2, 3, 4, 5)
    process_calls = []

    async def mock_process(batch):
        process_calls.append(batch)

    # Store status values before calling the method (since it resets)
    await mirroring_task._process_in_jobs(ids, mock_process, is_remote=True)

    # Status is reset at the end, but items_processed should be set
    assert mirroring_task.status.items_processed == 5
    assert len(process_calls) == 1
    assert process_calls[0] == ids


@pytest.mark.asyncio
async def test_process_in_jobs_local(mirroring_task: MirroringTask):
    ids = tuple(range(1, 51))  # 50 items
    process_calls: list[Any] = []

    async def mock_process(batch):
        process_calls.append(batch)

    await mirroring_task._process_in_jobs(ids, mock_process, is_remote=False)

    # Status is reset at the end, but items_processed should be set
    assert mirroring_task.status.items_processed == 50
    assert len(process_calls) == 2


@pytest.mark.asyncio
async def test_fetch_and_store_galleryinfo(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    ids = (1, 2, 3)
    mock_target_repo = AsyncMock()

    # Mock GetGalleryinfoUseCase creation and execution
    with patch(
        "sunflower.application.tasks.mirroring.GetGalleryinfoUseCase"
    ) as mock_get_usecase:
        with patch(
            "sunflower.application.tasks.mirroring.CreateGalleryinfoUseCase"
        ) as mock_create_usecase:
            # Mock the use case instance
            mock_get_instance = AsyncMock()
            mock_get_instance.execute.return_value = sample_galleryinfo
            mock_get_usecase.return_value = mock_get_instance

            mock_create_instance = AsyncMock()
            mock_create_usecase.return_value = mock_create_instance

            await mirroring_task._fetch_and_store_galleryinfo(ids, mock_target_repo)

            # Should create and execute for each ID
            assert mock_create_instance.execute.call_count == 3


@pytest.mark.asyncio
async def test_fetch_and_store_info(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    ids = (1, 2, 3)

    with patch(
        "sunflower.application.tasks.mirroring.GetGalleryinfoUseCase"
    ) as mock_get_usecase:
        with patch(
            "sunflower.application.tasks.mirroring.CreateInfoUseCase"
        ) as mock_create_usecase:
            mock_get_instance = AsyncMock()
            mock_get_instance.execute.return_value = sample_galleryinfo
            mock_get_usecase.return_value = mock_get_instance

            mock_create_instance = AsyncMock()
            mock_create_usecase.return_value = mock_create_instance

            await mirroring_task._fetch_and_store_info(ids)

            assert mock_create_instance.execute.call_count == 3


@pytest.mark.asyncio
@patch("sunflower.application.tasks.mirroring.logger")
async def test_integrity_check_success(
    mock_logger: MagicMock,
    mirroring_task: MirroringTask,
    sample_galleryinfo: Galleryinfo,
):
    ids = (1, 2, 3)

    with patch(
        "sunflower.application.tasks.mirroring.GetGalleryinfoUseCase"
    ) as mock_get_usecase:
        with patch("sunflower.application.tasks.mirroring.DeepDiff", return_value={}):
            mock_get_instance = AsyncMock()
            mock_get_instance.execute.return_value = sample_galleryinfo
            mock_get_usecase.return_value = mock_get_instance

            # Mock _preprocess to handle the remote call
            with patch.object(
                mirroring_task, "_preprocess", return_value=sample_galleryinfo
            ):
                await mirroring_task._integrity_check(ids)

                # Should not log any warnings for identical data
                warning_calls = [
                    call
                    for call in mock_logger.warning.call_args_list
                    if "Integrity check failed" in str(call)
                ]
                assert len(warning_calls) == 0


@pytest.mark.asyncio
@patch("sunflower.application.tasks.mirroring.logger")
async def test_integrity_check_with_differences(
    mock_logger: MagicMock,
    mirroring_task: MirroringTask,
    sample_galleryinfo: Galleryinfo,
):
    updated = replace(sample_galleryinfo, title="Updated", nhentaigalleryid=467613)
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(return_value=updated)
    mirroring_task.sqlalchemy.get_galleryinfo = AsyncMock(
        return_value=sample_galleryinfo
    )
    mirroring_task.sqlalchemy.update_galleryinfo = AsyncMock()
    mirroring_task.mongodb.update_info = AsyncMock()

    await mirroring_task._integrity_check((sample_galleryinfo.id,))

    mock_logger.warning.assert_called_once()
    mirroring_task.sqlalchemy.update_galleryinfo.assert_awaited_once_with(
        sample_galleryinfo, updated
    )
    mirroring_task.mongodb.update_info.assert_awaited_once_with(
        Info.from_galleryinfo(updated)
    )


@pytest.mark.asyncio
@patch("sunflower.application.tasks.mirroring.logger")
async def test_integrity_check_only_nhentaigalleryid_changed(
    mock_logger: MagicMock,
    mirroring_task: MirroringTask,
    sample_galleryinfo: Galleryinfo,
):
    updated = replace(sample_galleryinfo, nhentaigalleryid=467613)
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(return_value=updated)
    mirroring_task.sqlalchemy.get_galleryinfo = AsyncMock(
        return_value=sample_galleryinfo
    )
    mirroring_task.sqlalchemy.update_galleryinfo = AsyncMock()
    mirroring_task.mongodb.update_info = AsyncMock()

    await mirroring_task._integrity_check((sample_galleryinfo.id,))

    mock_logger.warning.assert_not_called()
    mirroring_task.sqlalchemy.update_galleryinfo.assert_awaited_once_with(
        sample_galleryinfo, updated
    )
    mirroring_task.mongodb.update_info.assert_not_awaited()
    mirroring_task.sqlalchemy.delete_galleryinfo.assert_not_called()
    mirroring_task.mongodb.delete_info.assert_not_called()


@pytest.mark.asyncio
async def test_listed_gallery_not_found(mirroring_task: MirroringTask):
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(return_value=None)

    await mirroring_task.perform_integrity_check((1,))
    await mirroring_task.perform_integrity_check((1,))

    assert not mirroring_task.deletions.pending_ids
    assert not mirroring_task.deletions.deleted_ids
    mirroring_task.sqlalchemy.delete_galleryinfo.assert_not_called()


@pytest.mark.asyncio
async def test_perform_mirroring_with_remote_differences(mirroring_task: MirroringTask):
    mirroring_task.sqlalchemy.get_all_galleryinfo_ids.return_value = [1, 2]
    with patch.object(mirroring_task, "_fetch_and_store_galleryinfo") as fetch:
        await mirroring_task.perform_mirroring()

    fetch.assert_awaited_once_with((3,), mirroring_task.sqlalchemy)


@pytest.mark.asyncio
async def test_perform_mirroring_with_local_differences(mirroring_task: MirroringTask):
    mirroring_task.mongodb.get_all_info_ids.return_value = [1, 3]
    with (
        patch.object(mirroring_task, "_fetch_and_store_info") as store,
        patch.object(mirroring_task, "_integrity_check") as check,
    ):
        await mirroring_task.perform_mirroring()

    store.assert_awaited_once_with((2,))
    check.assert_awaited_once_with((2,))
    assert mirroring_task.status.last_mirrored_at


@pytest.mark.asyncio
async def test_perform_mirroring_no_differences(mirroring_task: MirroringTask):
    with patch.object(mirroring_task, "_process_in_jobs") as process:
        await mirroring_task.perform_mirroring()

    process.assert_not_awaited()
    assert not mirroring_task.status.last_mirrored_at


@pytest.mark.asyncio
@patch("sunflower.application.tasks.mirroring.sleep")
@patch("sunflower.application.tasks.mirroring.logger")
async def test_start_mirroring_single_iteration(
    mock_logger: MagicMock, mock_sleep: MagicMock, mirroring_task: MirroringTask
):
    # Mock sleep to break the infinite loop after first iteration
    call_count = 0

    async def mock_sleep_func(delay):
        nonlocal call_count
        call_count += 1
        if call_count > 1:
            raise Exception("Break loop")

    mock_sleep.side_effect = mock_sleep_func

    with patch.object(mirroring_task, "perform_mirroring") as mock_mirror:
        try:
            await mirroring_task.start_mirroring(1.0)
        except Exception as e:
            if str(e) != "Break loop":
                raise

    mock_logger.info.assert_called_with("Starting mirroring task with delay: 1.0")
    # perform_mirroring() should be called at least once
    assert mock_mirror.call_count >= 1
    assert mirroring_task.status.last_checked_at != ""


@pytest.mark.asyncio
@patch("sunflower.application.tasks.mirroring.logger")
async def test_start_mirroring_sleep_is_awaited(
    mock_logger: MagicMock, mirroring_task: MirroringTask
):
    # Create a new task with run_as_once=False so sleep() path is exercised
    task = MirroringTask(
        mirroring_task.hitomi_la,
        mirroring_task.sqlalchemy,
        mirroring_task.mongodb,
        run_as_once=False,
        deletion_repository=AsyncMock(),
    )

    with patch(
        "sunflower.application.tasks.mirroring.sleep", new_callable=AsyncMock
    ) as mock_sleep:
        with patch.object(
            task, "perform_mirroring", new_callable=AsyncMock
        ) as mock_perform:

            async def break_loop(delay: float) -> None:
                # Break the infinite loop after first sleep
                raise Exception("Break loop")

            mock_sleep.side_effect = break_loop

            try:
                await task.start_mirroring(0.5)
            except Exception as e:
                if str(e) != "Break loop":
                    raise

            # sleep should have been awaited exactly once with the provided delay
            await_call = mock_sleep.await_args
            assert await_call is not None
            assert await_call.args[0] == 0.5

            # perform_mirroring should have been awaited at least once
            assert mock_perform.await_count >= 1
            mock_logger.info.assert_called_with(
                "Starting mirroring task with delay: 0.5"
            )


@pytest.mark.asyncio
@patch("sunflower.application.tasks.mirroring.sleep")
@patch("sunflower.application.tasks.mirroring.logger")
async def test_start_partial_integrity_check_single_iteration(
    mock_logger: MagicMock, mock_sleep: MagicMock, mirroring_task: MirroringTask
):
    # Mock sleep to break the infinite loop after first iteration
    call_count = 0

    async def mock_sleep_func(delay):
        nonlocal call_count
        call_count += 1
        if call_count > 1:
            raise Exception("Break loop")

    mock_sleep.side_effect = mock_sleep_func

    with patch.object(
        mirroring_task, "perform_partial_integrity_check", new_callable=AsyncMock
    ) as mock_perform:
        try:
            await mirroring_task.start_partial_integrity_check(1.0)
        except Exception as e:
            if str(e) != "Break loop":
                raise

        mock_logger.info.assert_called_with(
            "Starting partial integrity check task with partial check delay: 1.0"
        )
        assert mock_perform.await_count == 1


@pytest.mark.asyncio
async def test_empty_index_cancels_confirmation(mirroring_task: MirroringTask):
    mirroring_task.deletions.pending_ids.add(1)
    mirroring_task.hitomi_la.get_all_galleryinfo_ids.return_value = []

    await mirroring_task.perform_mirroring()

    assert not mirroring_task.deletions.pending_ids
    mirroring_task.hitomi_la.get_galleryinfo.assert_not_called()
    mirroring_task.mongodb.delete_info.assert_not_called()


@pytest.mark.asyncio
async def test_mirroring_with_empty_target(mirroring_task: MirroringTask):
    mirroring_task.sqlalchemy.get_all_galleryinfo_ids.return_value = []
    with patch.object(mirroring_task, "_fetch_and_store_galleryinfo") as fetch:
        await mirroring_task.perform_mirroring()

    assert set(fetch.await_args.args[0]) == {1, 2, 3}


@pytest.mark.asyncio
async def test_process_in_jobs_empty_ids(mirroring_task: MirroringTask):
    ids = ()
    process_calls = []

    async def mock_process(batch):
        process_calls.append(batch)

    await mirroring_task._process_in_jobs(ids, mock_process, is_remote=True)

    # Status is reset at the end, but items_processed should be set
    assert mirroring_task.status.items_processed == 0
    assert len(process_calls) == 0


@pytest.mark.asyncio
async def test_duplicate_id_cannot_confirm_deletion(mirroring_task: MirroringTask):
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(return_value=None)
    await mirroring_task.perform_integrity_check((4, 4))

    assert mirroring_task.deletions.pending_ids == {4}
    assert not mirroring_task.deletions.deleted_ids
    mirroring_task.hitomi_la.get_galleryinfo.assert_awaited_once_with(4)


@pytest.mark.asyncio
async def test_start_mirroring_with_integrity_checking_flag(
    mirroring_task: MirroringTask,
):
    # Set integrity checking flag to True
    mirroring_task.status.is_checking_integrity = True

    with patch.object(mirroring_task, "perform_mirroring") as mock_mirror:
        with patch(
            "sunflower.application.tasks.mirroring.sleep",
            side_effect=[None, Exception("Break loop")],
        ):
            try:
                await mirroring_task.start_mirroring(0.1)
            except Exception as e:
                if str(e) != "Break loop":
                    raise

            # perform_mirroring() should not be called when integrity checking is active
            mock_mirror.assert_not_called()


@pytest.mark.asyncio
async def test_start_partial_integrity_check_with_mirroring_flags(
    mirroring_task: MirroringTask,
):
    mirroring_task.status.is_mirroring_galleryinfo = True
    mirroring_task.status.is_converting_to_info = True

    with (
        patch.object(mirroring_task, "_process_in_jobs") as process,
        patch("sunflower.application.tasks.mirroring.sleep"),
    ):
        await mirroring_task.start_partial_integrity_check(1.0)

    process.assert_not_awaited()


@pytest.mark.asyncio
async def test_unavailable_index_cancels_confirmation(mirroring_task: MirroringTask):
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(return_value=None)
    mirroring_task.hitomi_la.get_all_galleryinfo_ids.side_effect = [
        [2, 3],
        SourceUnavailable(),
        [2, 3],
    ]

    await mirroring_task.perform_mirroring()
    assert mirroring_task.deletions.pending_ids == {1}
    await mirroring_task.perform_mirroring()
    assert not mirroring_task.deletions.pending_ids
    await mirroring_task.perform_mirroring()

    assert mirroring_task.deletions.pending_ids == {1}
    assert not mirroring_task.deletions.deleted_ids
    mirroring_task.mongodb.delete_info.assert_not_called()


@pytest.mark.asyncio
async def test_unexpected_failure_reaches_task_manager(mirroring_task: MirroringTask):
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(
        side_effect=RuntimeError("error")
    )

    with pytest.raises(RuntimeError, match="error"):
        await mirroring_task.perform_integrity_check((1,))

    assert not mirroring_task.status.is_checking_integrity
    assert mirroring_task.status.total_items == 0


@pytest.mark.asyncio
async def test_preprocess_edge_case_comment(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    """Test the edge case mentioned in the comment: 1783616 <=> 1669497"""

    async def mock_execute(id: int) -> Galleryinfo:
        galleryinfo = sample_galleryinfo
        galleryinfo.id = 1669497  # Different ID as mentioned in comment
        return galleryinfo

    result = await mirroring_task._preprocess(mock_execute, 1783616)
    assert result.id == 1783616  # Should be overridden by preprocessing


@pytest.mark.asyncio
async def test_perform_mirroring_with_both_differences(mirroring_task: MirroringTask):
    mirroring_task.sqlalchemy.get_all_galleryinfo_ids.return_value = [1, 2]
    mirroring_task.mongodb.get_all_info_ids.return_value = [1, 3]
    with (
        patch.object(mirroring_task, "_fetch_and_store_galleryinfo") as fetch,
        patch.object(mirroring_task, "_fetch_and_store_info") as store,
        patch.object(mirroring_task, "_integrity_check") as check,
    ):
        await mirroring_task.perform_mirroring()

    fetch.assert_awaited_once_with((3,), mirroring_task.sqlalchemy)
    store.assert_awaited_once_with((2,))
    check.assert_awaited_once_with((2,))


@pytest.mark.asyncio
async def test_fetch_and_store_galleryinfo_with_different_target_repo(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    ids = (1, 2)
    different_target_repo = AsyncMock()

    with patch(
        "sunflower.application.tasks.mirroring.GetGalleryinfoUseCase"
    ) as mock_get_usecase:
        with patch(
            "sunflower.application.tasks.mirroring.CreateGalleryinfoUseCase"
        ) as mock_create_usecase:
            mock_get_instance = AsyncMock()
            mock_get_instance.execute.return_value = sample_galleryinfo
            mock_get_usecase.return_value = mock_get_instance

            mock_create_instance = AsyncMock()
            mock_create_usecase.return_value = mock_create_instance

            await mirroring_task._fetch_and_store_galleryinfo(
                ids, different_target_repo
            )

            # Should create usecase with the provided target repository
            mock_create_usecase.assert_called_with(different_target_repo)
            assert mock_create_instance.execute.call_count == 2


# Additional tests for better coverage and edge cases


@patch("sunflower.application.tasks.mirroring.tzname", ["UTC"])
@patch("sunflower.application.tasks.mirroring.datetime")
def test_now_function(mock_datetime: MagicMock):
    mock_datetime.now.return_value.strftime = MagicMock(
        return_value="2023-10-14 10:30:00"
    )
    mock_datetime.now.return_value.__str__ = MagicMock(
        return_value="2023-10-14 10:30:00"
    )

    result = now()
    assert result.startswith("(UTC)")
    assert "2023-10-14" in result


def test_get_splited_id_edge_cases(mirroring_task: MirroringTask):
    # Test with size larger than ids length
    ids = (1, 2, 3)
    size = 10
    result = list(mirroring_task._get_splited_id(ids, size))
    assert result == [(1, 2, 3)]

    # Test with size = 1
    ids = (1, 2, 3, 4, 5)
    size = 1
    result = list(mirroring_task._get_splited_id(ids, size))
    expected = [(1,), (2,), (3,), (4,), (5,)]
    assert result == expected


def test_get_splited_id_zero_size_error(mirroring_task: MirroringTask):
    """Test that zero size raises an error or handles gracefully"""
    ids = (1, 2, 3)
    size = 0

    # Zero size will cause infinite loop or error in range function
    try:
        result = list(mirroring_task._get_splited_id(ids, size))
        # If no error, it should return empty or handle gracefully
        assert result == []
    except (ValueError, ZeroDivisionError):
        # This is acceptable behavior for zero size
        pass


@pytest.mark.asyncio
async def test_full_integrity_check_includes_hidden_galleries(
    mirroring_task: MirroringTask,
):
    mirroring_task.mongodb.get_all_info_ids.return_value = [2]
    with patch.object(mirroring_task, "perform_integrity_check") as check:
        await mirroring_task.perform_full_integrity_check()

    check.assert_awaited_once_with((1, 2, 3))


@pytest.mark.asyncio
async def test_perform_full_integrity_check_with_no_ids(mirroring_task: MirroringTask):
    mirroring_task.sqlalchemy.get_all_galleryinfo_ids.return_value = []
    await mirroring_task.perform_full_integrity_check()

    mirroring_task.hitomi_la.get_all_galleryinfo_ids.assert_not_awaited()


@pytest.mark.asyncio
@patch("sunflower.application.tasks.mirroring.sleep")
@patch("sunflower.application.tasks.mirroring.logger")
async def test_start_full_integrity_check_single_iteration(
    mock_logger: MagicMock, mock_sleep: MagicMock, mirroring_task: MirroringTask
):
    # Mock sleep to break the infinite loop after first iteration
    call_count = 0

    async def mock_sleep_func(delay):
        nonlocal call_count
        call_count += 1
        if call_count > 1:
            raise Exception("Break loop")

    mock_sleep.side_effect = mock_sleep_func

    with patch.object(
        mirroring_task, "perform_full_integrity_check", new_callable=AsyncMock
    ) as mock_perform:
        try:
            await mirroring_task.start_full_integrity_check(1.0)
        except Exception as e:
            if str(e) != "Break loop":
                raise

        mock_logger.info.assert_called_with(
            "Starting full integrity check task with full check delay: 1.0"
        )
        assert mock_perform.await_count == 1


@pytest.mark.asyncio
async def test_process_in_jobs_batch_calculation(mirroring_task: MirroringTask):
    """Test batch calculation logic"""
    ids = tuple(range(1, 101))  # 100 items

    async def mock_process(batch):
        pass

    # Test with remote (size 50)
    await mirroring_task._process_in_jobs(ids, mock_process, is_remote=True)
    assert mirroring_task.status.items_processed == 100

    # Test with local (size 25)
    ids = tuple(range(1, 76))  # 75 items
    await mirroring_task._process_in_jobs(ids, mock_process, is_remote=False)
    assert mirroring_task.status.items_processed == 75


@pytest.mark.asyncio
async def test_process_in_jobs_single_item(mirroring_task: MirroringTask):
    """Test processing single item"""
    ids = (42,)
    process_calls = []

    async def mock_process(batch):
        process_calls.append(batch)

    await mirroring_task._process_in_jobs(ids, mock_process, is_remote=True)

    assert mirroring_task.status.items_processed == 1
    assert len(process_calls) == 1
    assert process_calls[0] == (42,)


@pytest.mark.asyncio
async def test_transient_failure_retried_on_next_mirror(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    gallery = replace(sample_galleryinfo, id=2)
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(
        side_effect=[SourceUnavailable(), gallery]
    )
    mirroring_task.sqlalchemy.get_galleryinfo = AsyncMock(return_value=gallery)

    await mirroring_task.perform_integrity_check((2,))
    await mirroring_task.perform_mirroring()
    await mirroring_task.perform_mirroring()

    assert mirroring_task.hitomi_la.get_galleryinfo.await_count == 2
    mirroring_task.sqlalchemy.get_galleryinfo.assert_awaited_once_with(2)
    assert not mirroring_task.deletions.pending_ids


@pytest.mark.asyncio
async def test_transient_failure_breaks_consecutive_absences(
    mirroring_task: MirroringTask,
):
    mirroring_task.hitomi_la.get_all_galleryinfo_ids.return_value = [2, 3]
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(
        side_effect=[None, SourceUnavailable(), None]
    )

    await mirroring_task.perform_mirroring()
    assert mirroring_task.deletions.pending_ids == {1}
    await mirroring_task.perform_mirroring()
    assert not mirroring_task.deletions.pending_ids
    await mirroring_task.perform_mirroring()

    assert mirroring_task.deletions.pending_ids == {1}
    assert not mirroring_task.deletions.deleted_ids
    mirroring_task.mongodb.delete_info.assert_not_called()


@pytest.mark.asyncio
async def test_success_resets_pending_even_when_unlisted(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    gallery = replace(sample_galleryinfo, id=1)
    mirroring_task.sqlalchemy.get_galleryinfo = AsyncMock(return_value=gallery)
    mirroring_task.hitomi_la.get_all_galleryinfo_ids.return_value = [2, 3]
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(
        side_effect=[None, gallery, None]
    )

    await mirroring_task.perform_mirroring()
    await mirroring_task.perform_mirroring()
    assert not mirroring_task.deletions.pending_ids
    await mirroring_task.perform_mirroring()

    assert mirroring_task.deletions.pending_ids == {1}
    assert not mirroring_task.deletions.deleted_ids


@pytest.mark.asyncio
async def test_disabled_integrity_check(mirroring_task: MirroringTask):
    mirroring_task.integrity_check_enabled = False
    mirroring_task.hitomi_la.get_all_galleryinfo_ids.return_value = [2, 3]

    await mirroring_task.perform_mirroring()

    mirroring_task.hitomi_la.get_galleryinfo.assert_not_called()
    assert not mirroring_task.deletions.pending_ids


@pytest.mark.asyncio
async def test_fetch_and_store_info_with_info_conversion(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    """Test that _fetch_and_store_info properly converts Galleryinfo to Info"""
    ids = (1, 2)

    with patch(
        "sunflower.application.tasks.mirroring.GetGalleryinfoUseCase"
    ) as mock_get_usecase:
        with patch(
            "sunflower.application.tasks.mirroring.CreateInfoUseCase"
        ) as mock_create_usecase:
            with patch.object(Info, "from_galleryinfo") as mock_from_galleryinfo:
                mock_info = MagicMock()
                mock_from_galleryinfo.return_value = mock_info

                mock_get_instance = AsyncMock()
                mock_get_instance.execute.return_value = sample_galleryinfo
                mock_get_usecase.return_value = mock_get_instance

                mock_create_instance = AsyncMock()
                mock_create_usecase.return_value = mock_create_instance

                await mirroring_task._fetch_and_store_info(ids)

                # Should convert Galleryinfo to Info for each ID
                assert mock_from_galleryinfo.call_count == 2
                assert mock_create_instance.execute.call_count == 2

                # Verify Info.from_galleryinfo was called with correct arguments
                for call in mock_from_galleryinfo.call_args_list:
                    assert call[0][0] == sample_galleryinfo


@pytest.mark.asyncio
async def test_preprocess_preserves_galleryinfo_except_id(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    """Test that _preprocess only changes the ID and preserves other attributes"""
    original_title = (
        sample_galleryinfo.title
        if hasattr(sample_galleryinfo, "title")
        else "test_title"
    )

    async def mock_execute(id: int) -> Galleryinfo:
        result = sample_galleryinfo
        result.id = 999
        if hasattr(result, "title"):
            result.title = original_title
        return result

    result = await mirroring_task._preprocess(mock_execute, 12345)

    assert result.id == 12345
    if hasattr(result, "title"):
        assert result.title == original_title


@pytest.mark.asyncio
async def test_partial_integrity_check_uses_recent_stored_ids(
    mirroring_task: MirroringTask,
):
    mirroring_task.INTEGRITY_PARTIAL_CHECK_RANGE_SIZE = 2
    with patch.object(mirroring_task, "perform_integrity_check") as check:
        await mirroring_task.perform_partial_integrity_check()

    check.assert_awaited_once_with((2, 3))


def test_mirroring_status_serialization():
    """Test MirroringStatus can be serialized/deserialized"""
    status = MirroringStatus.default()
    status.total_items = 100
    status.is_mirroring_galleryinfo = True
    status.last_checked_at = "2023-10-14 10:30:00"

    # Test that it has serialization capabilities (from Serializer base class)
    assert hasattr(status, "to_dict")

    # Test the actual values
    assert status.total_items == 100
    assert status.is_mirroring_galleryinfo is True
    assert status.last_checked_at == "2023-10-14 10:30:00"


@pytest.mark.asyncio
async def test_perform_mirroring_status_flags_properly_managed(
    mirroring_task: MirroringTask,
):
    mirroring_task.sqlalchemy.get_all_galleryinfo_ids.return_value = [1, 2]
    mirroring_task.mongodb.get_all_info_ids.return_value = [1, 2]
    status = mirroring_task.status
    flags = []

    async def capture_status(*args):
        flags.append(
            (
                status.is_mirroring_galleryinfo,
                status.is_converting_to_info,
                status.is_checking_integrity,
            )
        )

    with (
        patch.object(
            mirroring_task, "_fetch_and_store_galleryinfo", side_effect=capture_status
        ),
        patch.object(
            mirroring_task, "_fetch_and_store_info", side_effect=capture_status
        ),
        patch.object(mirroring_task, "_integrity_check", side_effect=capture_status),
    ):
        await mirroring_task.perform_mirroring()

    assert flags == [(True, False, False), (False, True, False), (False, False, True)]
    assert not status.is_mirroring_galleryinfo
    assert not status.is_converting_to_info
    assert not status.is_checking_integrity


@pytest.mark.asyncio
async def test_aborted_batch_cancels_unprocessed_confirmations(
    mirroring_task: MirroringTask,
):
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(return_value=None)
    await mirroring_task.perform_integrity_check((4,))
    assert mirroring_task.deletions.pending_ids == {4}

    mirroring_task.hitomi_la.get_galleryinfo.side_effect = [
        RuntimeError("aborted"),
        None,
    ]
    with pytest.raises(RuntimeError, match="aborted"):
        await mirroring_task.perform_integrity_check((1, 4))

    assert not mirroring_task.deletions.pending_ids
    mirroring_task.hitomi_la.get_galleryinfo.side_effect = None
    await mirroring_task.perform_integrity_check((4,))
    assert mirroring_task.deletions.pending_ids == {4}
    assert not mirroring_task.deletions.deleted_ids


@pytest.mark.asyncio
async def test_partial_integrity_check_with_zero_range(mirroring_task: MirroringTask):
    mirroring_task.INTEGRITY_PARTIAL_CHECK_RANGE_SIZE = 0

    await mirroring_task.perform_partial_integrity_check()

    mirroring_task.sqlalchemy.get_all_galleryinfo_ids.assert_not_awaited()
    mirroring_task.hitomi_la.get_all_galleryinfo_ids.assert_not_awaited()


@pytest.mark.asyncio
async def test_mixed_new_gallery_batch_retries_only_unavailable_items(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    first = replace(sample_galleryinfo, id=1)
    second = replace(sample_galleryinfo, id=2)
    mirroring_task.sqlalchemy.get_all_galleryinfo_ids.side_effect = [[3], [1, 3]]
    mirroring_task.sqlalchemy.add_galleryinfo = AsyncMock()

    async def read(id: int):
        if id == first.id:
            return first
        raise SourceUnavailable()

    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(side_effect=read)

    await mirroring_task.perform_mirroring()
    mirroring_task.sqlalchemy.add_galleryinfo.assert_awaited_once_with(first)
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(return_value=second)
    await mirroring_task.perform_mirroring()
    mirroring_task.hitomi_la.get_galleryinfo.assert_awaited_once_with(second.id)
    mirroring_task.sqlalchemy.add_galleryinfo.assert_awaited_with(second)
    assert mirroring_task.sqlalchemy.add_galleryinfo.await_count == 2
    assert not mirroring_task.deletions.pending_ids


@pytest.mark.asyncio
async def test_unlisted_gallery_probe_does_not_refresh_metadata(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    mirroring_task.hitomi_la.get_all_galleryinfo_ids.return_value = [2, 3]
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(
        side_effect=[None, replace(sample_galleryinfo, id=2), None]
    )

    await mirroring_task.perform_mirroring()
    assert mirroring_task.deletions.pending_ids == {1}
    await mirroring_task.perform_mirroring()
    assert not mirroring_task.deletions.pending_ids
    await mirroring_task.perform_mirroring()

    assert mirroring_task.deletions.pending_ids == {1}
    mirroring_task.sqlalchemy.get_galleryinfo.assert_not_called()
    mirroring_task.sqlalchemy.update_galleryinfo.assert_not_called()
    mirroring_task.mongodb.update_info.assert_not_called()
    mirroring_task.mongodb.delete_info.assert_not_called()


@pytest.mark.asyncio
async def test_reordered_files_do_not_trigger_metadata_updates(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    first = sample_galleryinfo.files[0]
    second = replace(first, name="002.jpg")
    stored = replace(sample_galleryinfo, files=[first, second])
    remote = replace(stored, files=[second, first])
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(return_value=remote)
    mirroring_task.sqlalchemy.get_galleryinfo = AsyncMock(return_value=stored)

    await mirroring_task._integrity_check((stored.id,))

    mirroring_task.sqlalchemy.update_galleryinfo.assert_not_called()
    mirroring_task.mongodb.update_info.assert_not_called()


@pytest.mark.asyncio
async def test_changed_files_still_refresh_gallery_metadata(
    mirroring_task: MirroringTask, sample_galleryinfo: Galleryinfo
):
    first = sample_galleryinfo.files[0]
    second = replace(first, name="002.jpg")
    stored = replace(sample_galleryinfo, files=[first, second])
    remote = replace(stored, files=[first, replace(second, width=800)])
    mirroring_task.hitomi_la.get_galleryinfo = AsyncMock(return_value=remote)
    mirroring_task.sqlalchemy.get_galleryinfo = AsyncMock(return_value=stored)
    mirroring_task.sqlalchemy.update_galleryinfo = AsyncMock()

    await mirroring_task._integrity_check((stored.id,))

    mirroring_task.sqlalchemy.update_galleryinfo.assert_awaited_once_with(
        stored, remote
    )
    mirroring_task.mongodb.update_info.assert_not_called()
