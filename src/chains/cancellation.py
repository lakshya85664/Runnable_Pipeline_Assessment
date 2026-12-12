
import asyncio
import time
from typing import Any

from src.chains.custom_runnable import (
    PipelineRunnable,
    RunnableValidationError,
)


class CancellationRunner:
    """Run asynchronous pipeline tasks with safe cancellation."""

    def __init__(
        self,
        max_concurrency: int = 4,
        processing_delay_seconds: float = 0.1,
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
        self.cancelled_count = 0
        self.failed_count = 0

    async def process_one(self, value: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise RunnableValidationError(
                "Cancellation input must be a non-empty string."
            )

        async with self.semaphore:
            self.active_count += 1
            self.peak_active_count = max(
                self.peak_active_count,
                self.active_count,
            )

            try:
                await asyncio.sleep(self.processing_delay_seconds)
                return await self.runnable.ainvoke(value)

            finally:
                self.active_count -= 1

    async def run_one_safely(self, value: str) -> str:
        try:
            result = await asyncio.wait_for(
                self.process_one(value),
                timeout=self.timeout_seconds,
            )
            self.completed_count += 1
            return result

        except asyncio.CancelledError:
            self.cancelled_count += 1
            raise

        except Exception:
            self.failed_count += 1
            raise

    async def run(
        self,
        inputs: list[str],
        cancel_after_seconds: float | None = None,
    ) -> dict[str, Any]:
        if not isinstance(inputs, list):
            raise TypeError("inputs must be a list.")

        if cancel_after_seconds is not None and cancel_after_seconds < 0:
            raise ValueError("Cancellation delay cannot be negative.")

        self.active_count = 0
        self.peak_active_count = 0
        self.completed_count = 0
        self.cancelled_count = 0
        self.failed_count = 0

        started = time.perf_counter()

        tasks = [
            asyncio.create_task(self.run_one_safely(value))
            for value in inputs
        ]

        if cancel_after_seconds is not None:
            await asyncio.sleep(cancel_after_seconds)

            for task in tasks:
                if not task.done():
                    task.cancel()

        results = await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

        elapsed = time.perf_counter() - started

        normalized_results = []
        for result in results:
            if isinstance(result, asyncio.CancelledError):
                normalized_results.append({"status": "cancelled"})
            elif isinstance(result, Exception):
                normalized_results.append({
                    "status": "failed",
                    "error": str(result),
                })
            else:
                normalized_results.append({
                    "status": "completed",
                    "result": result,
                })

        return {
            "input_count": len(inputs),
            "completed_count": self.completed_count,
            "cancelled_count": self.cancelled_count,
            "failed_count": self.failed_count,
            "active_count": self.active_count,
            "peak_active_count": self.peak_active_count,
            "max_concurrency": self.max_concurrency,
            "elapsed_seconds": round(elapsed, 4),
            "results": normalized_results,
            "cleanup_successful": self.active_count == 0,
            "limit_respected": (
                self.peak_active_count <= self.max_concurrency
            ),
        }
