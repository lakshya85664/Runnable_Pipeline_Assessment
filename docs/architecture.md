# Runnable Pipeline Assessment — System Architecture

## 1. Architecture Overview

The Runnable Pipeline Assessment is organized into modular execution components. Each component demonstrates a specific capability of a reliable runnable pipeline.

The architecture separates:

- Core runnable implementation
- Task-specific execution logic
- Automated testing
- Execution evidence
- Monitoring and reporting

The system uses Python, LangChain Core Runnable interfaces, asyncio, and semaphore-based concurrency management.

## 2. High-Level Architecture

```text
                  USER / TASK INPUT
                         |
                         v
                TASK EXECUTION SCRIPTS
                         |
          +--------------+--------------+
          |              |              |
          v              v              v
    Interface        Batch          Streaming
    Coverage        Throughput       Latency
          |              |              |
          +--------------+--------------+
                         |
                         v
                 CORE RUNNABLE
                PipelineRunnable
                         |
          +--------------+--------------+
          |              |              |
          v              v              v
     Backpressure   Cancellation    Validation
          |              |              |
          +--------------+--------------+
                         |
                         v
                 EXECUTION RESULTS
                         |
          +--------------+--------------+
          |              |              |
          v              v              v
        Logs           Traces          Outputs
          |              |              |
          +--------------+--------------+
                         |
                         v
                STREAMLIT DASHBOARD
```

## 3. Core Components

### 3.1 PipelineRunnable

File: `src/chains/custom_runnable.py`

The custom Runnable is the central execution component.

It implements:

- `invoke()` — synchronous single-input execution.
- `batch()` — synchronous batch execution.
- `stream()` — synchronous streaming.
- `ainvoke()` — asynchronous single-input execution.
- `abatch()` — asynchronous batch execution.
- `astream()` — asynchronous streaming.

It also provides input validation, output constraints, concurrency controls, and timeout checks.

### 3.2 Batch Throughput Runner

File: `src/chains/batch_throughput.py`

This component compares sequential execution with concurrent batch execution.

It measures:

- Total execution time
- Items processed per second
- Concurrent execution speedup
- Output consistency

The benchmark uses simulated local processing delays to demonstrate the impact of concurrency.

### 3.3 Streaming Latency Runner

File: `src/chains/streaming_latency.py`

This component demonstrates progressive output delivery.

It measures:

- Time to first chunk
- Total streaming duration
- Number of chunks
- Synchronous and asynchronous output consistency

The implementation uses simulated chunk delays rather than live model-generation latency.

### 3.4 Backpressure Runner

File: `src/chains/backpressure.py`

This component controls the number of concurrent operations using `asyncio.Semaphore`.

Its responsibilities include:

- Limiting active operations
- Scheduling excess submitted requests
- Tracking peak active operations
- Counting completed and failed requests
- Preserving result ordering

The concurrency limit prevents uncontrolled simultaneous execution.

### 3.5 Cancellation Runner

File: `src/chains/cancellation.py`

This component demonstrates safe cancellation of asynchronous tasks.

Its responsibilities include:

- Creating asynchronous tasks
- Cancelling pending tasks
- Tracking completed, failed, and cancelled operations
- Releasing active execution slots
- Ensuring cleanup through `finally` blocks
- Returning structured execution results

## 4. Execution Flow

1. A task script prepares input data.
2. The relevant execution component receives the input.
3. Input validation checks whether the request is acceptable.
4. The runnable executes synchronously or asynchronously.
5. Concurrency controls regulate simultaneous operations where applicable.
6. Streaming components progressively return output chunks.
7. Cancellation logic stops pending work when requested.
8. Execution results are collected.
9. Metrics and evidence are saved in JSON and text files.

## 5. Concurrency and Backpressure

The backpressure implementation uses an asynchronous semaphore.

Conceptually:

```python
async with semaphore:
    result = await execute_operation()
```

Only the configured number of operations can enter the protected execution section simultaneously.

Excess tasks wait for an available slot.

This provides controlled concurrency and helps protect downstream resources from excessive parallel work.

## 6. Cancellation and Resource Cleanup

Cancellation is handled using Python's asynchronous task cancellation mechanism.

The runner creates tasks with `asyncio.create_task()` and uses `task.cancel()` to request cancellation.

The processing function uses a `finally` block to decrement its active-operation counter.

This ensures the local active-operation count is restored even when a task is cancelled during execution.

## 7. Error Handling and Validation

The project includes:

- Non-empty input validation
- Type validation
- Concurrency configuration validation
- Processing delay validation
- Timeout handling
- Failed-operation tracking
- Structured exception reporting

The quarantine directory is reserved for failed or rejected outputs.

## 8. Evidence Architecture

The project maintains three primary evidence categories.

### Logs

Location: `evidence/logs/`

Text logs capture the output of individual task execution scripts.

### Outputs

Location: `evidence/outputs/`

Structured JSON files record task results and execution metrics.

### Traces

Location: `traces/`

JSON trace files record execution events and important pipeline measurements.

These artifacts support debugging, verification, and assessment reporting.

## 9. Automated Testing

Location: `tests/unit/`

The automated tests cover:

- Runnable interface behavior
- Batch processing
- Streaming behavior
- Concurrency limits
- Backpressure
- Invalid input handling
- Cancellation
- Resource cleanup
- Result ordering

The completed project test suite contains 58 passing tests.

## 10. Monitoring Dashboard

Location: `dashboard/app.py`

The Streamlit dashboard provides a visual interface for inspecting:

- Assessment task completion
- Test results
- Execution metrics
- Evidence records
- Pipeline behavior

The dashboard is a monitoring and reporting layer; it does not replace the underlying execution modules or automated tests.

## 11. Security and Operational Considerations

- Environment variables are used for local secrets where required.
- API keys must not be committed to version control.
- `.env` is excluded through `.gitignore`.
- Concurrency is explicitly bounded.
- Execution timeouts are configured.
- Failed requests are tracked separately from successful requests.
- Cancellation cleanup is verified through tests.

The current benchmark tasks use local simulated processing. Their throughput and latency measurements are not production API performance guarantees.

## 12. Architecture Summary

The architecture demonstrates a modular approach to runnable pipeline engineering.

The core Runnable provides consistent execution interfaces, while specialized components address throughput, streaming, backpressure, and cancellation.

Automated tests and structured evidence provide verification, and the Streamlit dashboard provides an additional monitoring interface.
