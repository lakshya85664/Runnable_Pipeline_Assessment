
import time
from typing import Any

from langchain_core.runnables import RunnableConfig

from src.chains.custom_runnable import PipelineRunnable


class BatchThroughputRunner:
    """Benchmark sequential invoke against concurrent batch execution."""

    def __init__(
        self,
        max_concurrency: int = 8,
        timeout_seconds: float = 10,
    ) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be positive.")

        self.max_concurrency = max_concurrency
        self.runnable = PipelineRunnable(
            timeout_seconds=timeout_seconds,
            max_concurrency=max_concurrency,
            processing_delay_seconds=0.02,
        )

    def sequential_run(self, inputs: list[str]) -> dict[str, Any]:
        started = time.perf_counter()

        results = [
            self.runnable.invoke(value)
            for value in inputs
        ]

        elapsed = time.perf_counter() - started

        return {
            "method": "sequential_invoke",
            "count": len(inputs),
            "results": results,
            "elapsed_seconds": round(elapsed, 6),
            "throughput_per_second": (
                round(len(inputs) / elapsed, 2)
                if elapsed > 0 else 0
            ),
        }

    def batch_run(self, inputs: list[str]) -> dict[str, Any]:
        started = time.perf_counter()

        results = self.runnable.batch(
            inputs,
            config=RunnableConfig(
                max_concurrency=self.max_concurrency
            ),
        )

        elapsed = time.perf_counter() - started

        return {
            "method": "concurrent_batch",
            "count": len(inputs),
            "results": results,
            "elapsed_seconds": round(elapsed, 6),
            "throughput_per_second": (
                round(len(inputs) / elapsed, 2)
                if elapsed > 0 else 0
            ),
            "max_concurrency": self.max_concurrency,
        }

    def benchmark(self, inputs: list[str]) -> dict[str, Any]:
        if not isinstance(inputs, list):
            raise TypeError("inputs must be a list.")

        if len(inputs) != 50:
            raise ValueError("Benchmark requires exactly 50 inputs.")

        if not all(isinstance(value, str) for value in inputs):
            raise TypeError("All benchmark inputs must be strings.")

        sequential = self.sequential_run(inputs)
        batched = self.batch_run(inputs)

        if sequential["results"] != batched["results"]:
            raise RuntimeError(
                "Sequential and batch results do not match."
            )

        speedup = (
            sequential["elapsed_seconds"]
            / batched["elapsed_seconds"]
            if batched["elapsed_seconds"] > 0 else 0
        )

        return {
            "task": "Task 2 - Batch Throughput",
            "status": "passed",
            "input_count": len(inputs),
            "max_concurrency": self.max_concurrency,
            "sequential": sequential,
            "batch": batched,
            "speedup": round(speedup, 2),
            "results_identical": True,
        }
