
import asyncio

import pytest

from src.chains.cancellation import CancellationRunner


@pytest.mark.asyncio
async def test_cancellation_stops_running_tasks():
    runner = CancellationRunner(
        max_concurrency=2,
        processing_delay_seconds=0.5,
    )

    result = await runner.run(
        ["task one", "task two", "task three", "task four"],
        cancel_after_seconds=0.05,
    )

    assert result["cancelled_count"] == 4
    assert result["completed_count"] == 0


@pytest.mark.asyncio
async def test_cancellation_releases_active_slots():
    runner = CancellationRunner(
        max_concurrency=2,
        processing_delay_seconds=0.5,
    )

    result = await runner.run(
        ["one", "two", "three"],
        cancel_after_seconds=0.05,
    )

    assert result["active_count"] == 0
    assert result["cleanup_successful"] is True


@pytest.mark.asyncio
async def test_completed_tasks_are_tracked():
    runner = CancellationRunner(
        max_concurrency=2,
        processing_delay_seconds=0.01,
    )

    result = await runner.run(
        ["one", "two", "three"],
    )

    assert result["completed_count"] == 3
    assert result["cancelled_count"] == 0
    assert result["failed_count"] == 0


@pytest.mark.asyncio
async def test_cancellation_respects_concurrency_limit():
    runner = CancellationRunner(
        max_concurrency=2,
        processing_delay_seconds=0.1,
    )

    result = await runner.run(
        ["one", "two", "three", "four", "five"],
        cancel_after_seconds=0.03,
    )

    assert result["peak_active_count"] <= 2
    assert result["limit_respected"] is True


@pytest.mark.asyncio
async def test_results_preserve_input_order():
    runner = CancellationRunner(
        max_concurrency=3,
        processing_delay_seconds=0.01,
    )

    result = await runner.run(
        ["first", "second", "third"],
    )

    assert len(result["results"]) == 3
    assert result["results"][0]["result"] == "Processed: FIRST"
    assert result["results"][1]["result"] == "Processed: SECOND"
    assert result["results"][2]["result"] == "Processed: THIRD"


@pytest.mark.asyncio
async def test_invalid_input_is_tracked_as_failure():
    runner = CancellationRunner(
        max_concurrency=2,
        processing_delay_seconds=0.01,
    )

    result = await runner.run(
        ["valid", "", "another valid"],
    )

    assert result["completed_count"] == 2
    assert result["failed_count"] == 1


@pytest.mark.asyncio
async def test_empty_input_batch():
    runner = CancellationRunner()

    result = await runner.run([])

    assert result["input_count"] == 0
    assert result["completed_count"] == 0
    assert result["cancelled_count"] == 0
    assert result["cleanup_successful"] is True


def test_invalid_concurrency_is_rejected():
    with pytest.raises(ValueError):
        CancellationRunner(max_concurrency=0)


def test_negative_processing_delay_is_rejected():
    with pytest.raises(ValueError):
        CancellationRunner(processing_delay_seconds=-1)


@pytest.mark.asyncio
async def test_negative_cancellation_delay_is_rejected():
    runner = CancellationRunner()

    with pytest.raises(ValueError):
        await runner.run(["one"], cancel_after_seconds=-1)
