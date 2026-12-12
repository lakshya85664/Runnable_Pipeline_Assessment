
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.chains.batch_throughput import BatchThroughputRunner


def main():
    print("=" * 65)
    print("TASK 2 — BATCH THROUGHPUT BENCHMARK")
    print("=" * 65)

    inputs = [
        f"Runnable pipeline benchmark question number {i + 1}"
        for i in range(50)
    ]

    runner = BatchThroughputRunner(max_concurrency=8)

    result = runner.benchmark(inputs)

    print("\nSEQUENTIAL INVOKE")
    print(f"Count: {result['sequential']['count']}")
    print(
        f"Time: {result['sequential']['elapsed_seconds']} seconds"
    )
    print(
        f"Throughput: "
        f"{result['sequential']['throughput_per_second']} items/sec"
    )

    print("\nCONCURRENT BATCH")
    print(f"Count: {result['batch']['count']}")
    print(f"Max concurrency: {result['max_concurrency']}")
    print(f"Time: {result['batch']['elapsed_seconds']} seconds")
    print(
        f"Throughput: "
        f"{result['batch']['throughput_per_second']} items/sec"
    )

    print(f"\nSpeedup: {result['speedup']}x")
    print(f"Results identical: {result['results_identical']}")

    trace_path = ROOT / "traces" / "task2_batch_throughput.json"
    output_path = (
        ROOT / "evidence" / "outputs"
        / "task2_batch_throughput_output.json"
    )

    trace_path.write_text(
        json.dumps(result, indent=2),
        encoding="utf-8",
    )

    output_path.write_text(
        json.dumps(result, indent=2),
        encoding="utf-8",
    )

    print("\nTASK 2 COMPLETED")
    print(f"Trace: {trace_path}")
    print(f"Output: {output_path}")


if __name__ == "__main__":
    main()
