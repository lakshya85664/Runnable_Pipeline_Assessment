
import asyncio
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.chains.streaming_latency import StreamingLatencyRunnable


def measure_sync_stream(runnable, question):
    started = time.perf_counter()
    first_chunk_ms = None
    chunks = []

    for chunk in runnable.stream(question):
        if first_chunk_ms is None:
            first_chunk_ms = round(
                (time.perf_counter() - started) * 1000, 3
            )

        chunks.append(chunk)

    total_ms = round(
        (time.perf_counter() - started) * 1000, 3
    )

    return {
        "response": "".join(chunks),
        "chunks": len(chunks),
        "time_to_first_chunk_ms": first_chunk_ms,
        "total_stream_time_ms": total_ms,
    }


async def measure_async_stream(runnable, question):
    started = time.perf_counter()
    first_chunk_ms = None
    chunks = []

    async for chunk in runnable.astream(question):
        if first_chunk_ms is None:
            first_chunk_ms = round(
                (time.perf_counter() - started) * 1000, 3
            )

        chunks.append(chunk)

    total_ms = round(
        (time.perf_counter() - started) * 1000, 3
    )

    return {
        "response": "".join(chunks),
        "chunks": len(chunks),
        "time_to_first_chunk_ms": first_chunk_ms,
        "total_stream_time_ms": total_ms,
    }


async def main():
    print("=" * 65)
    print("TASK 3 — STREAMING LATENCY")
    print("=" * 65)

    runnable = StreamingLatencyRunnable(
        timeout_seconds=10,
        max_concurrency=8,
    )

    question = (
        "Explain why streaming improves perceived response latency."
    )

    sync_result = measure_sync_stream(runnable, question)
    async_result = await measure_async_stream(runnable, question)

    print("\nSYNCHRONOUS STREAM")
    print(f"Response: {sync_result['response']}")
    print(f"Chunks: {sync_result['chunks']}")
    print(
        "Time to first chunk: "
        f"{sync_result['time_to_first_chunk_ms']} ms"
    )
    print(
        "Total stream time: "
        f"{sync_result['total_stream_time_ms']} ms"
    )

    print("\nASYNCHRONOUS STREAM")
    print(f"Response: {async_result['response']}")
    print(f"Chunks: {async_result['chunks']}")
    print(
        "Time to first chunk: "
        f"{async_result['time_to_first_chunk_ms']} ms"
    )
    print(
        "Total stream time: "
        f"{async_result['total_stream_time_ms']} ms"
    )

    if sync_result["response"] != async_result["response"]:
        raise RuntimeError("Sync and async outputs do not match.")

    result = {
        "task": "Task 3 - Streaming Latency",
        "status": "passed",
        "measurement_type": "simulated incremental streaming",
        "chunk_size": runnable.CHUNK_SIZE,
        "chunk_delay_seconds": runnable.CHUNK_DELAY_SECONDS,
        "sync": sync_result,
        "async": async_result,
        "outputs_identical": True,
        "max_steps": runnable.MAX_STEPS,
        "max_input_tokens": runnable.MAX_INPUT_TOKENS,
        "timeout_seconds": runnable.timeout_seconds,
    }

    trace_path = ROOT / "traces" / "task3_streaming_latency.json"
    output_path = (
        ROOT / "evidence" / "outputs"
        / "task3_streaming_latency_output.json"
    )

    trace_path.write_text(
        json.dumps(result, indent=2),
        encoding="utf-8",
    )

    output_path.write_text(
        json.dumps(result, indent=2),
        encoding="utf-8",
    )

    print("\nTASK 3 COMPLETED")
    print(f"Trace: {trace_path}")
    print(f"Output: {output_path}")


if __name__ == "__main__":
    asyncio.run(main())
