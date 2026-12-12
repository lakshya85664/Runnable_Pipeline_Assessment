# Runnable Pipeline Assessment

## 1. Project Overview

The Runnable Pipeline Assessment demonstrates how to implement, execute, monitor, and control asynchronous and synchronous runnable pipelines using Python and LangChain's Runnable interface.

The project focuses on five engineering capabilities:

1. Interface Coverage
2. Batch Throughput
3. Streaming Latency
4. Backpressure
5. Cancellation

The implementation includes automated tests, execution logs, JSON traces, structured evidence outputs, and a Streamlit monitoring dashboard.

## 2. Technology Stack

- Python 3.13.9
- LangChain 1.6.0
- LangChain Core 1.9.4
- LangChain Google GenAI 4.6.0
- pytest 9.2.0
- pytest-asyncio 1.5.0
- Streamlit 1.68.0
- asyncio
- JSON-based execution evidence

## 3. Project Structure

```text
Runnable_Pipeline_Assessment/
│
├── dashboard/
│   └── app.py
│
├── docs/
│   └── architecture.md
│
├── evidence/
│   ├── logs/
│   └── outputs/
│
├── prompts/
├── quarantine/
├── reports/
│   └── evidence_report.md
│
├── src/
│   └── chains/
│       ├── custom_runnable.py
│       ├── batch_throughput.py
│       ├── streaming_latency.py
│       ├── backpressure.py
│       └── cancellation.py
│
├── tasks/
│   ├── task1_interface_coverage.py
│   ├── task2_batch_throughput.py
│   ├── task3_streaming_latency.py
│   ├── task4_backpressure.py
│   └── task5_cancellation.py
│
├── tests/
│   └── unit/
│       ├── test_custom_runnable.py
│       ├── test_batch_throughput.py
│       ├── test_streaming_latency.py
│       ├── test_backpressure.py
│       └── test_cancellation.py
│
├── traces/
├── .env.example
├── .gitignore
├── pytest.ini
└── requirements.txt
```

## 4. Installation

Activate the virtual environment:

```cmd
.venv\Scripts\activate
```

Install dependencies:

```cmd
pip install -r requirements.txt
```

Verify dependencies:

```cmd
pip check
```

## 5. Running the Assessment Tasks

Run individual tasks from the project root:

```cmd
python tasks\task1_interface_coverage.py
python tasks\task2_batch_throughput.py
python tasks\task3_streaming_latency.py
python tasks\task4_backpressure.py
python tasks\task5_cancellation.py
```

## 6. Running Automated Tests

Run the complete test suite:

```cmd
python -m pytest -v
```

Run a concise test summary:

```cmd
python -m pytest -q
```

The completed assessment produced 58 passing tests.

## 7. Streamlit Dashboard

Launch the project dashboard:

```cmd
streamlit run dashboard\app.py
```

The dashboard is intended to provide an overview of assessment results, execution evidence, task metrics, and pipeline behavior.

## 8. Evidence and Monitoring

The project stores execution evidence in:

- `evidence/logs/` — task execution logs.
- `evidence/outputs/` — structured JSON output records.
- `traces/` — JSON execution traces.
- `quarantine/` — reserved for failed or rejected pipeline outputs.

These artifacts help inspect execution behavior and support debugging and verification.

## 9. Engineering Safeguards

The implementation demonstrates several execution safeguards:

- Input validation
- Bounded concurrency
- Timeout checks
- Asynchronous execution
- Progressive streaming
- Backpressure through semaphore-based concurrency control
- Cancellation handling
- Cleanup of active execution slots
- Structured execution records

The benchmark and latency tasks use simulated local processing workloads. Their measurements should not be interpreted as production Gemini API throughput or model-generated token latency.

## 10. Learning Reflection

This assessment strengthened my understanding of runnable pipeline engineering and the execution patterns needed for reliable AI applications.

The Interface Coverage task helped me understand how a custom Runnable can support multiple execution interfaces, including synchronous invocation, batch processing, streaming, and asynchronous operations. I learned that consistent behavior across these interfaces is important when designing reusable pipeline components.

The Batch Throughput task demonstrated how concurrent execution can improve throughput when individual operations have independent processing time. I also learned that concurrency overhead can outweigh its benefits for very small workloads, so benchmarking must use realistic workload assumptions.

The Streaming Latency task helped me understand the importance of progressive output delivery and time to first token. Instead of waiting for a complete response, consumers can begin receiving partial results while processing continues.

The Backpressure task demonstrated how semaphore-based concurrency limits prevent an application from starting too many operations simultaneously. It also helped me understand how to track active operations and account for excess submitted work.

Finally, the Cancellation task demonstrated how asynchronous tasks can be cancelled and how cleanup must be guaranteed using `finally` blocks. I learned that cancellation is not only about stopping execution; it also requires accurate state tracking and safe resource cleanup.

Overall, this project improved my practical understanding of concurrency, asynchronous programming, streaming, cancellation, testing, and execution observability in AI pipeline systems.


