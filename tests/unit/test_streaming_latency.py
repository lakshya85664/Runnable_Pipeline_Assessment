
import asyncio
import time

import pytest

from src.chains.streaming_latency import StreamingLatencyRunnable
from src.chains.custom_runnable import RunnableValidationError


@pytest.fixture
def runnable():
    return StreamingLatencyRunnable(
        timeout_seconds=10,
        max_concurrency=4,
    )


def test_stream_returns_incremental_chunks(runnable):
    chunks = list(runnable.stream("hello streaming"))

    assert len(chunks) > 1
    assert "".join(chunks) == "Processed: HELLO STREAMING"


def test_stream_emits_chunks_progressively(runnable):
    started = time.perf_counter()
    iterator = runnable.stream("hello streaming")

    first_chunk = next(iterator)
    first_chunk_time = time.perf_counter() - started

    second_chunk = next(iterator)
    second_chunk_time = time.perf_counter() - started

    assert first_chunk
    assert second_chunk
    assert second_chunk_time > first_chunk_time
    assert second_chunk_time >= runnable.CHUNK_DELAY_SECONDS


def test_stream_respects_chunk_size(runnable):
    chunks = list(runnable.stream("streaming test"))

    assert all(
        len(chunk) <= runnable.CHUNK_SIZE
        for chunk in chunks
    )


def test_stream_rejects_empty_input(runnable):
    with pytest.raises(RunnableValidationError):
        list(runnable.stream(""))


def test_stream_rejects_invalid_input(runnable):
    with pytest.raises(RunnableValidationError):
        list(runnable.stream(123))


@pytest.mark.asyncio
async def test_astream_returns_incremental_chunks(runnable):
    chunks = []

    async for chunk in runnable.astream("async streaming"):
        chunks.append(chunk)

    assert len(chunks) > 1
    assert "".join(chunks) == "Processed: ASYNC STREAMING"


@pytest.mark.asyncio
async def test_astream_emits_chunks_progressively(runnable):
    started = time.perf_counter()
    iterator = runnable.astream("async streaming")

    first_chunk = await iterator.__anext__()
    first_chunk_time = time.perf_counter() - started

    second_chunk = await iterator.__anext__()
    second_chunk_time = time.perf_counter() - started

    assert first_chunk
    assert second_chunk
    assert second_chunk_time > first_chunk_time
    assert second_chunk_time >= runnable.CHUNK_DELAY_SECONDS


@pytest.mark.asyncio
async def test_astream_rejects_empty_input(runnable):
    with pytest.raises(RunnableValidationError):
        async for _ in runnable.astream(""):
            pass


def test_sync_stream_and_async_stream_match(runnable):
    sync_result = "".join(runnable.stream("compare streams"))

    async def get_async_result():
        chunks = []

        async for chunk in runnable.astream("compare streams"):
            chunks.append(chunk)

        return "".join(chunks)

    async_result = asyncio.run(get_async_result())

    assert sync_result == async_result


def test_stream_timeout_is_enforced():
    slow_runnable = StreamingLatencyRunnable(
        timeout_seconds=0.01,
    )

    with pytest.raises(Exception, match="exceeded timeout"):
        list(slow_runnable.stream("timeout demonstration"))
