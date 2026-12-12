
import asyncio
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.chains.backpressure import BackpressureRunner


async def main():
    print("=" * 65)
    print("TASK 4 — BACKPRESSURE")
    print("=" * 65)

    inputs = [
        f"backpressure request {i + 1}"
        for i in range(50)
    ]

    runner = BackpressureRunner(
        max_concurrency=4,
        processing_delay_seconds=0.05,
    )

    result = await runner.run(inputs)

    print(f"\nTotal inputs: {result['input_count']}")
    print(f"Completed: {result['completed_count']}")
    print(f"Failed: {result['failed_count']}")
    print(f"Maximum concurrency: {result['max_concurrency']}")
    print(f"Peak active operations: {result['peak_active_count']}")
    print(f"Queued requests: {result['queued_count']}")
    print(f"Elapsed seconds: {result['elapsed_seconds']}")
    print(f"Concurrency limit respected: {result['limit_respected']}")

    if not result["limit_respected"]:
        raise RuntimeError("Concurrency limit was exceeded.")

    result["task"] = "Task 4 - Backpressure"
    result["status"] = "passed"

    # Store summaries rather than duplicating every result.
    result["results"] = [
        value if isinstance(value, str)
        else {"error": str(value)}
        for value in result["results"]
    ]

    trace_path = ROOT / "traces" / "task4_backpressure.json"
    output_path = (
        ROOT / "evidence" / "outputs"
        / "task4_backpressure_output.json"
    )

    trace_path.write_text(
        json.dumps(result, indent=2),
        encoding="utf-8",
    )

    output_path.write_text(
        json.dumps(result, indent=2),
        encoding="utf-8",
    )

    print("\nTASK 4 COMPLETED")
    print(f"Trace: {trace_path}")
    print(f"Output: {output_path}")


if __name__ == "__main__":
    asyncio.run(main())
