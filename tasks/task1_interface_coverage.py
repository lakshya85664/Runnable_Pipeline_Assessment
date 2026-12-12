
import asyncio
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.chains.custom_runnable import PipelineRunnable


def main():
    runnable = PipelineRunnable(max_concurrency=8)

    print("=" * 65)
    print("TASK 1 — CUSTOM RUNNABLE INTERFACE COVERAGE")
    print("=" * 65)

    # 1. invoke
    result_invoke = runnable.invoke("invoke demonstration")
    print("\n1. INVOKE")
    print(result_invoke)

    # 2. batch
    result_batch = runnable.batch(
        ["batch alpha", "batch beta", "batch gamma"]
    )
    print("\n2. BATCH")
    print(json.dumps(result_batch, indent=2))

    # 3. stream
    result_stream = list(runnable.stream("stream demonstration"))
    print("\n3. STREAM")
    print("".join(result_stream))
    print(f"Chunks: {len(result_stream)}")

    async def run_async_methods():
        # 4. ainvoke
        result_ainvoke = await runnable.ainvoke(
            "async invoke demonstration"
        )
        print("\n4. AINVOKE")
        print(result_ainvoke)

        # 5. abatch
        result_abatch = await runnable.abatch(
            ["async alpha", "async beta", "async gamma"]
        )
        print("\n5. ABATCH")
        print(json.dumps(result_abatch, indent=2))

        # 6. astream
        chunks = []
        async for chunk in runnable.astream(
            "async stream demonstration"
        ):
            chunks.append(chunk)

        print("\n6. ASTREAM")
        print("".join(chunks))
        print(f"Chunks: {len(chunks)}")

        return {
            "ainvoke": result_ainvoke,
            "abatch": result_abatch,
            "astream": "".join(chunks),
            "astream_chunks": len(chunks),
        }

    started = time.perf_counter()

    async_results = asyncio.run(run_async_methods())

    elapsed_ms = round(
        (time.perf_counter() - started) * 1000, 2
    )

    results = {
        "task": "Task 1 - Interface Coverage",
        "status": "passed",
        "methods_verified": [
            "invoke",
            "batch",
            "stream",
            "ainvoke",
            "abatch",
            "astream",
        ],
        "sync_invoke": result_invoke,
        "sync_batch": result_batch,
        "sync_stream": "".join(result_stream),
        "sync_stream_chunks": len(result_stream),
        "async_results": async_results,
        "async_execution_time_ms": elapsed_ms,
        "max_concurrency": runnable.max_concurrency,
        "max_steps": runnable.MAX_STEPS,
        "max_input_chars": runnable.MAX_INPUT_CHARS,
        "max_input_tokens": runnable.MAX_INPUT_TOKENS,
    }

    trace_path = ROOT / "traces" / "task1_interface_coverage.json"
    output_path = (
        ROOT / "evidence" / "outputs"
        / "task1_interface_coverage_output.json"
    )

    trace_path.write_text(
        json.dumps(results, indent=2),
        encoding="utf-8",
    )

    output_path.write_text(
        json.dumps(results, indent=2),
        encoding="utf-8",
    )

    print("\n" + "=" * 65)
    print("TASK 1 EXECUTION COMPLETED")
    print("=" * 65)
    print(f"Async execution time: {elapsed_ms} ms")
    print(f"Trace saved: {trace_path}")
    print(f"Output saved: {output_path}")


if __name__ == "__main__":
    main()
