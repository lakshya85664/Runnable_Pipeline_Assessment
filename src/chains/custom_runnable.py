
from __future__ import annotations

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Iterator, AsyncIterator, Any

from langchain_core.runnables import Runnable, RunnableConfig


class RunnableValidationError(ValueError):
    """Raised when input or output validation fails."""


class RunnableExecutionError(RuntimeError):
    """Raised when the runnable exceeds an execution limit."""


class PipelineRunnable(Runnable[str, str]):
    """
    Custom LangChain Runnable implementing:
    invoke, batch, stream, ainvoke, abatch, and astream.
    """

    MAX_STEPS = 5
    MAX_INPUT_CHARS = 2000
    MAX_INPUT_TOKENS = 500
    MAX_OUTPUT_CHARS = 4000
    DEFAULT_TIMEOUT_SECONDS = 10
    DEFAULT_MAX_CONCURRENCY = 8
    STREAM_CHUNK_SIZE = 8

    def __init__(
        self,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        processing_delay_seconds: float = 0.0,
    ) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be greater than zero.")

        if max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1.")

        if processing_delay_seconds < 0:
            raise ValueError("processing_delay_seconds cannot be negative.")

        self.timeout_seconds = timeout_seconds
        self.max_concurrency = max_concurrency
        self.processing_delay_seconds = processing_delay_seconds

    @staticmethod
    def estimate_tokens(text: str) -> int:
        """Estimate tokens using approximately four characters per token."""
        return (len(text) + 3) // 4

    def validate_input(self, value: Any) -> str:
        if not isinstance(value, str):
            raise RunnableValidationError("Input must be a string.")

        if not value.strip():
            raise RunnableValidationError("Input cannot be empty.")

        if len(value) > self.MAX_INPUT_CHARS:
            raise RunnableValidationError(
                f"Input exceeds {self.MAX_INPUT_CHARS} characters."
            )

        estimated_tokens = self.estimate_tokens(value)

        if estimated_tokens > self.MAX_INPUT_TOKENS:
            raise RunnableValidationError(
                f"Input exceeds the {self.MAX_INPUT_TOKENS}-token budget."
            )

        return value.strip()

    def process(self, value: str) -> str:
        """Execute the deterministic processing pipeline."""
        started_at = time.monotonic()
        # Simulate a small amount of independent per-item workload.
        if self.processing_delay_seconds:
            time.sleep(self.processing_delay_seconds)

        # Step 1: Validate the input.
        validated = self.validate_input(value)

        # Step 2: Normalize the input.
        normalized = " ".join(validated.split())

        # Step 3: Transform the text.
        transformed = normalized.upper()

        # Step 4: Build the response.
        result = f"Processed: {transformed}"

        # Step 5: Validate the output.
        if not result or len(result) > self.MAX_OUTPUT_CHARS:
            raise RunnableValidationError("Generated output is invalid.")

        elapsed = time.monotonic() - started_at

        if elapsed > self.timeout_seconds:
            raise RunnableExecutionError(
                f"Execution exceeded {self.timeout_seconds} seconds."
            )

        return result

    def invoke(
        self,
        input: str,
        config: RunnableConfig | None = None,
        **kwargs: Any,
    ) -> str:
        """Run one input synchronously."""
        return self.process(input)

    def batch(
        self,
        inputs: list[str],
        config: RunnableConfig | list[RunnableConfig] | None = None,
        *,
        return_exceptions: bool = False,
        **kwargs: Any,
    ) -> list[str | Exception]:
        """Process multiple inputs with bounded thread concurrency."""
        if not isinstance(inputs, list):
            raise TypeError("batch inputs must be a list.")

        if not inputs:
            return []

        max_concurrency = self.max_concurrency

        if isinstance(config, dict):
            max_concurrency = config.get(
                "max_concurrency", self.max_concurrency
            )

        if not isinstance(max_concurrency, int) or max_concurrency < 1:
            raise ValueError("max_concurrency must be a positive integer.")

        def execute(value: str) -> str | Exception:
            try:
                return self.invoke(value, config=config, **kwargs)
            except Exception as exc:
                if return_exceptions:
                    return exc
                raise

        with ThreadPoolExecutor(max_workers=max_concurrency) as executor:
            results = list(executor.map(execute, inputs))

        return results

    def stream(
        self,
        input: str,
        config: RunnableConfig | None = None,
        **kwargs: Any,
    ) -> Iterator[str]:
        """Yield the processed response in incremental chunks."""
        result = self.invoke(input, config=config, **kwargs)

        for start in range(0, len(result), self.STREAM_CHUNK_SIZE):
            yield result[start : start + self.STREAM_CHUNK_SIZE]

    async def ainvoke(
        self,
        input: str,
        config: RunnableConfig | None = None,
        **kwargs: Any,
    ) -> str:
        """Run one input asynchronously."""
        return await asyncio.to_thread(
            self.invoke, input, config, **kwargs
        )

    async def abatch(
        self,
        inputs: list[str],
        config: RunnableConfig | list[RunnableConfig] | None = None,
        *,
        return_exceptions: bool = False,
        **kwargs: Any,
    ) -> list[str | Exception]:
        """Process multiple inputs asynchronously with a concurrency limit."""
        if not isinstance(inputs, list):
            raise TypeError("abatch inputs must be a list.")

        if not inputs:
            return []

        max_concurrency = self.max_concurrency

        if isinstance(config, dict):
            max_concurrency = config.get(
                "max_concurrency", self.max_concurrency
            )

        if not isinstance(max_concurrency, int) or max_concurrency < 1:
            raise ValueError("max_concurrency must be a positive integer.")

        semaphore = asyncio.Semaphore(max_concurrency)

        async def execute(value: str) -> str | Exception:
            async with semaphore:
                try:
                    return await self.ainvoke(
                        value, config=config, **kwargs
                    )
                except Exception as exc:
                    if return_exceptions:
                        return exc
                    raise

        return await asyncio.gather(
            *(execute(value) for value in inputs)
        )

    async def astream(
        self,
        input: str,
        config: RunnableConfig | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[str]:
        """Yield response chunks asynchronously."""
        result = await self.ainvoke(input, config=config, **kwargs)

        for start in range(0, len(result), self.STREAM_CHUNK_SIZE):
            yield result[start : start + self.STREAM_CHUNK_SIZE]
            await asyncio.sleep(0)
