
import pytest

from src.chains.batch_throughput import BatchThroughputRunner


@pytest.fixture
def runner():
    return BatchThroughputRunner(max_concurrency=4)


def test_sequential_run_processes_inputs(runner):
    inputs = ["alpha", "beta", "gamma"]

    result = runner.sequential_run(inputs)

    assert result["count"] == 3
    assert result["results"] == [
        "Processed: ALPHA",
        "Processed: BETA",
        "Processed: GAMMA",
    ]


def test_batch_run_processes_inputs(runner):
    inputs = ["alpha", "beta", "gamma"]

    result = runner.batch_run(inputs)

    assert result["count"] == 3
    assert result["max_concurrency"] == 4
    assert len(result["results"]) == 3


def test_benchmark_requires_exactly_50_inputs(runner):
    with pytest.raises(ValueError):
        runner.benchmark(["one", "two"])


def test_benchmark_rejects_non_string_inputs(runner):
    with pytest.raises(TypeError):
        runner.benchmark(
            ["valid"] * 49 + [123]
        )


def test_benchmark_results_are_identical(runner):
    inputs = [f"question {i}" for i in range(50)]

    result = runner.benchmark(inputs)

    assert result["status"] == "passed"
    assert result["results_identical"] is True
    assert result["sequential"]["count"] == 50
    assert result["batch"]["count"] == 50


def test_benchmark_reports_throughput(runner):
    inputs = [f"question {i}" for i in range(50)]

    result = runner.benchmark(inputs)

    assert result["sequential"]["throughput_per_second"] > 0
    assert result["batch"]["throughput_per_second"] > 0
    assert result["speedup"] >= 0


def test_invalid_concurrency_is_rejected():
    with pytest.raises(ValueError):
        BatchThroughputRunner(max_concurrency=0)
