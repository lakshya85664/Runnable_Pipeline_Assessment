
import asyncio

import pytest
from langchain_core.runnables import Runnable

from src.chains.custom_runnable import (
    PipelineRunnable,
    RunnableValidationError,
)


@pytest.fixture
def runnable():
    return PipelineRunnable()


def test_custom_runnable_is_langchain_runnable(runnable):
    assert isinstance(runnable, Runnable)


def test_invoke_success(runnable):
    result = runnable.invoke("hello world")
    assert result == "Processed: HELLO WORLD"


def test_invoke_normalizes_whitespace(runnable):
    result = runnable.invoke("  hello   world  ")
    assert result == "Processed: HELLO WORLD"


def test_invoke_rejects_empty_input(runnable):
    with pytest.raises(RunnableValidationError):
        runnable.invoke("   ")


def test_invoke_rejects_non_string_input(runnable):
    with pytest.raises(RunnableValidationError):
        runnable.invoke(123)


def test_invoke_rejects_input_over_character_limit(runnable):
    with pytest.raises(RunnableValidationError):
        runnable.invoke("x" * 2001)


def test_batch_processes_multiple_inputs(runnable):
    results = runnable.batch(["alpha", "beta", "gamma"])

    assert results == [
        "Processed: ALPHA",
        "Processed: BETA",
        "Processed: GAMMA",
    ]


def test_batch_preserves_input_order(runnable):
    inputs = ["third", "first", "second"]
    results = runnable.batch(inputs)

    assert results == [
        "Processed: THIRD",
        "Processed: FIRST",
        "Processed: SECOND",
    ]


def test_batch_returns_exceptions_when_requested(runnable):
    results = runnable.batch(
        ["valid", "   ", "also valid"],
        return_exceptions=True,
    )

    assert results[0] == "Processed: VALID"
    assert isinstance(results[1], RunnableValidationError)
    assert results[2] == "Processed: ALSO VALID"


def test_batch_rejects_invalid_concurrency(runnable):
    with pytest.raises(ValueError):
        runnable.batch(
            ["hello"],
            config={"max_concurrency": 0},
        )


def test_batch_empty_list(runnable):
    assert runnable.batch([]) == []


def test_stream_returns_incremental_chunks(runnable):
    chunks = list(runnable.stream("hello world"))

    assert "".join(chunks) == "Processed: HELLO WORLD"
    assert len(chunks) > 1


def test_stream_chunks_respect_chunk_size(runnable):
    chunks = list(runnable.stream("hello world"))

    assert all(
        len(chunk) <= runnable.STREAM_CHUNK_SIZE
        for chunk in chunks
    )


@pytest.mark.asyncio
async def test_ainvoke_success(runnable):
    result = await runnable.ainvoke("hello async")
    assert result == "Processed: HELLO ASYNC"


@pytest.mark.asyncio
async def test_ainvoke_rejects_invalid_input(runnable):
    with pytest.raises(RunnableValidationError):
        await runnable.ainvoke("")


@pytest.mark.asyncio
async def test_abatch_processes_multiple_inputs(runnable):
    results = await runnable.abatch(
        ["one", "two", "three"]
    )

    assert results == [
        "Processed: ONE",
        "Processed: TWO",
        "Processed: THREE",
    ]


@pytest.mark.asyncio
async def test_abatch_returns_exceptions_when_requested(runnable):
    results = await runnable.abatch(
        ["valid", "", "another"],
        return_exceptions=True,
    )

    assert results[0] == "Processed: VALID"
    assert isinstance(results[1], RunnableValidationError)
    assert results[2] == "Processed: ANOTHER"


@pytest.mark.asyncio
async def test_abatch_empty_list(runnable):
    assert await runnable.abatch([]) == []


@pytest.mark.asyncio
async def test_astream_returns_incremental_chunks(runnable):
    chunks = []

    async for chunk in runnable.astream("hello async"):
        chunks.append(chunk)

    assert "".join(chunks) == "Processed: HELLO ASYNC"
    assert len(chunks) > 1


def test_token_estimation(runnable):
    assert runnable.estimate_tokens("12345678") == 2


def test_constructor_rejects_invalid_timeout():
    with pytest.raises(ValueError):
        PipelineRunnable(timeout_seconds=0)


def test_constructor_rejects_invalid_concurrency():
    with pytest.raises(ValueError):
        PipelineRunnable(max_concurrency=0)
