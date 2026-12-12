
import asyncio
import time
from typing import Any

from src.chains.custom_runnable import (
    PipelineRunnable,
    RunnableValidationError,
)


class BackpressureRunner:
    """Control concurrent execution and queue excess work."""

    def __init__(
        self,
        max_concurrency: int = 4,
        processing_delay_seconds: float = 0.05,
        timeout_seconds: float = 10,
    ) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be positive.")

        if processing_delay_seconds < 0:
            raise ValueError("Processing delay cannot be negative.")

        self.max_concurrency = max_concurrency
        self.processing_delay_seconds = processing_delay_seconds
        self.timeout_seconds = timeout_seconds

        self.runnable = PipelineRunnable(
            max_concurrency=max_concurrency,
            timeout_seconds=timeout_seconds,
        )

        self.semaphore = asyncio.Semaphore(max_concurrency)
        self.active_count = 0
        self.peak_active_count = 0
        self.completed_count = 0
        self.queued_count = 0
        self.failed_count = 0

    async def process_one(self, value: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise RunnableValidationError(
                "Backpressure input must be a non-empty string."
            )

        async with self.semaphore:
            self.active_count += 1
            self.peak_active_count = max(
                self.peak_active_count,
                self.active_count,
            )

            try:
                await asyncio.sleep(self.processing_delay_seconds)
                result = await self.runnable.ainvoke(value)
                self.completed_count += 1
                return result
            finally:
                self.active_count -= 1

    async def run(
        self,
        inputs: list[str],
        return_exceptions: bool = False,
    ) -> dict[str, Any]:
        if not isinstance(inputs, list):
            raise TypeError("inputs must be a list.")

        self.active_count = 0
        self.peak_active_count = 0
        self.completed_count = 0
        self.failed_count = 0
        self.queued_count = 0

        started = time.perf_counter()
        self.queued_count = max(0, len(inputs) - self.max_concurrency)

        async def safe_process(value: str):
            try:
                return await asyncio.wait_for(
                    self.process_one(value),
                    timeout=self.timeout_seconds,
                )
            except Exception as exc:
                self.failed_count += 1

                if return_exceptions:
                    return exc

                raise

        results = await asyncio.gather(
            *(safe_process(value) for value in inputs),
            return_exceptions=return_exceptions,
        )

        elapsed = time.perf_counter() - started

        return {
            "input_count": len(inputs),
            "completed_count": self.completed_count,
            "failed_count": self.failed_count,
            "peak_active_count": self.peak_active_count,
            "max_concurrency": self.max_concurrency,
            "queued_count": self.queued_count,
            "elapsed_seconds": round(elapsed, 4),
            "results": results,
            "limit_respected": self.peak_active_count <= self.max_concurrency,
        }
