
import asyncio
import time
from typing import Any, AsyncIterator, Iterator

from langchain_core.runnables import RunnableConfig

from src.chains.custom_runnable import (
    PipelineRunnable,
    RunnableExecutionError,
)


class StreamingLatencyRunnable(PipelineRunnable):
    """Runnable that emits response chunks progressively."""

    CHUNK_SIZE = 6
    CHUNK_DELAY_SECONDS = 0.03

    def _build_response(self, value: str) -> str:
        validated = self.validate_input(value)
        normalized = " ".join(validated.split())
        result = f"Processed: {normalized.upper()}"

        if not result or len(result) > self.MAX_OUTPUT_CHARS:
            raise ValueError("Invalid streaming output.")

        return result

    def stream(
        self,
        input: str,
        config: RunnableConfig | None = None,
        **kwargs: Any,
    ) -> Iterator[str]:
        started = time.perf_counter()
        response = self._build_response(input)

        for position in range(0, len(response), self.CHUNK_SIZE):
            if time.perf_counter() - started > self.timeout_seconds:
                raise RunnableExecutionError(
                    "Streaming execution exceeded timeout."
                )

            if position > 0:
                time.sleep(self.CHUNK_DELAY_SECONDS)

            chunk = response[position:position + self.CHUNK_SIZE]
            yield chunk

    async def astream(
        self,
        input: str,
        config: RunnableConfig | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[str]:
        started = time.perf_counter()
        response = self._build_response(input)

        for position in range(0, len(response), self.CHUNK_SIZE):
            if time.perf_counter() - started > self.timeout_seconds:
                raise RunnableExecutionError(
                    "Async streaming execution exceeded timeout."
                )

            if position > 0:
                await asyncio.sleep(self.CHUNK_DELAY_SECONDS)

            chunk = response[position:position + self.CHUNK_SIZE]
            yield chunk
