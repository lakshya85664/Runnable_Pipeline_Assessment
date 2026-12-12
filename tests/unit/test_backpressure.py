
import pytest

from src.chains.backpressure import BackpressureRunner


@pytest.mark.asyncio
async def test_backpressure_respects_concurrency_limit():
    runner = BackpressureRunner(
        max_concurrency=3,
        processing_delay_seconds=0.02,
    )

    inputs = [f"request {i}" for i in range(12)]

    result = await runner.run(inputs)

    assert result["completed_count"] == 12
    assert result["peak_active_count"] <= 3
    assert result["limit_respected"] is True


@pytest.mark.asyncio
async def test_backpressure_processes_all_requests():
    runner = BackpressureRunner(max_concurrency=4)

    inputs = [f"request {i}" for i in range(20)]

    result = await runner.run(inputs)

    assert result["completed_count"] == 20
    assert len(result["results"]) == 20


@pytest.mark.asyncio
async def test_backpressure_queues_excess_requests():
    runner = BackpressureRunner(max_concurrency=4)

    inputs = [f"request {i}" for i in range(10)]

    result = await runner.run(inputs)

    assert result["queued_count"] == 6


@pytest.mark.asyncio
async def test_backpressure_tracks_peak_active_count():
    runner = BackpressureRunner(
        max_concurrency=2,
        processing_delay_seconds=0.03,
    )

    result = await runner.run(
        [f"request {i}" for i in range(8)]
    )

    assert result["peak_active_count"] <= 2
    assert result["peak_active_count"] >= 1


@pytest.mark.asyncio
async def test_backpressure_handles_invalid_requests():
    runner = BackpressureRunner(max_concurrency=2)

    result = await runner.run(
        ["valid request", "", "another valid request"],
        return_exceptions=True,
    )

    assert result["completed_count"] == 2
    assert result["failed_count"] == 1
    assert len(result["results"]) == 3


@pytest.mark.asyncio
async def test_backpressure_handles_empty_batch():
    runner = BackpressureRunner(max_concurrency=2)

    result = await runner.run([])

    assert result["input_count"] == 0
    assert result["completed_count"] == 0


def test_invalid_concurrency_is_rejected():
    with pytest.raises(ValueError):
        BackpressureRunner(max_concurrency=0)


def test_negative_processing_delay_is_rejected():
    with pytest.raises(ValueError):
        BackpressureRunner(processing_delay_seconds=-1)


@pytest.mark.asyncio
async def test_all_results_preserve_input_order():
    runner = BackpressureRunner(max_concurrency=3)

    inputs = ["first", "second", "third"]

    result = await runner.run(inputs)

    assert result["results"] == [
        "Processed: FIRST",
        "Processed: SECOND",
        "Processed: THIRD",
    ]
