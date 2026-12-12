import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src.chains.cancellation import CancellationRunner


async def main():
    print("=" * 65)
    print("TASK 5 — CANCELLATION")
    print("=" * 65)

    inputs = [f"cancellation request {i:02d}" for i in range(1, 21)]

    runner = CancellationRunner(
        max_concurrency=4,
        processing_delay_seconds=0.2,
        timeout_seconds=10,
    )

    result = await runner.run(
        inputs,
        cancel_after_seconds=0.05,
    )

    print(f"\nTotal inputs: {result['input_count']}")
    print(f"Completed: {result['completed_count']}")
    print(f"Cancelled: {result['cancelled_count']}")
    print(f"Failed: {result['failed_count']}")
    print(f"Maximum concurrency: {result['max_concurrency']}")
    print(f"Peak active operations: {result['peak_active_count']}")
    print(f"Remaining active operations: {result['active_count']}")
    print(f"Elapsed seconds: {result['elapsed_seconds']}")
    print(f"Cleanup successful: {result['cleanup_successful']}")
    print(f"Concurrency limit respected: {result['limit_respected']}")

    passed = (
        result["cancelled_count"] > 0
        and result["active_count"] == 0
        and result["cleanup_successful"]
        and result["limit_respected"]
    )

    output = {
        "task": "Task 5 - Cancellation",
        "status": "passed" if passed else "failed",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "configuration": {
            "input_count": len(inputs),
            "max_concurrency": runner.max_concurrency,
            "processing_delay_seconds": runner.processing_delay_seconds,
            "cancel_after_seconds": 0.05,
        },
        "metrics": {
            key: value
            for key, value in result.items()
            if key != "results"
        },
        "results": result["results"],
    }

    trace = {
        "event": "cancellation_pipeline_execution",
        "timestamp": output["timestamp"],
        "input_count": result["input_count"],
        "completed_count": result["completed_count"],
        "cancelled_count": result["cancelled_count"],
        "failed_count": result["failed_count"],
        "peak_active_count": result["peak_active_count"],
        "max_concurrency": result["max_concurrency"],
        "cleanup_successful": result["cleanup_successful"],
        "limit_respected": result["limit_respected"],
        "status": output["status"],
    }

    root = Path(__file__).resolve().parent.parent

    trace_path = root / "traces" / "task5_cancellation.json"
    output_path = (
        root / "evidence" / "outputs" / "task5_cancellation_output.json"
    )

    trace_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    trace_path.write_text(
        json.dumps(trace, indent=4),
        encoding="utf-8",
    )

    output_path.write_text(
        json.dumps(output, indent=4),
        encoding="utf-8",
    )

    print("\n" + ("TASK 5 COMPLETED" if passed else "TASK 5 FAILED"))
    print(f"Trace: {trace_path}")
    print(f"Output: {output_path}")

    if not passed:
        raise RuntimeError("Task 5 cancellation checks failed.")


if __name__ == "__main__":
    asyncio.run(main())
