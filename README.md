# TaskRelay — Durable Job Queue

[![Tests](https://github.com/niketansorte2005-sketch/taskrelay-durable-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/niketansorte2005-sketch/taskrelay-durable-job-queue/actions/workflows/ci.yml)

[Verified GitHub Actions run](https://github.com/niketansorte2005-sketch/taskrelay-durable-job-queue/actions/runs/52763948552) · Workflow runs the repository's documented tests and demo.

**A lightweight, local job-processing system with SQLite durability, retry scheduling, crash recovery and lease fencing.**

TaskRelay demonstrates the mechanics behind background processing systems without requiring a broker, web service or external dependencies. It runs on Python's standard library and can be inspected entirely from a terminal.

> Portfolio project developed from scratch with AI-assisted coding and review. All reported verification is from the actual host tests. No production deployment, load-test benchmark, or external service integration is claimed.

## What problem does it solve?

When a process crashes halfway through a task, an in-memory queue loses its work. TaskRelay stores job specifications and state transitions on disk, lets independent workers claim ready tasks atomically, and makes unfinished work available again after an expired lease. The operator can recover jobs, inspect results and investigate failures using an audit history.

## Features

- SQLite persistence in WAL mode; independent clients reopen the same file.
- Atomic transactional claim with priority, delay, and bounded worker attempts.
- Unique idempotency keys deduplicate submissions; conflicting specifications are refused.
- Time-limited leases, explicit heartbeat renewal, stale-worker fencing and automatic expiry recovery.
- Capped exponential backoff, immediate permanent-failure handling and dead-letter state.
- Safe explicit handler registry: input is data, never shell, executable text, or dynamic imports.
- Job history and statistics, JSON command-line interface and deterministic demo.
- Unit and process integration tests, including concurrent claims and concurrent submissions.

## Installation

Requires Python **3.10+** (tested with Python 3.12.16). Runtime dependencies: none.

```bash
git clone https://github.com/niketansorte2005-sketch/taskrelay-durable-job-queue.git
cd taskrelay-durable-job-queue
python -m taskrelay --help
```

You may optionally install it in a virtual environment to expose the `taskrelay` command:

```bash
python -m venv .venv
# Activate .venv using your platform's shell convention.
python -m pip install .
taskrelay --help
```

The package build needs setuptools; running from the checkout needs no package installation.

## Quick start

Run these commands from the project root. Quoting is for Bash; on Windows PowerShell, use single-quoted JSON as shown, or invoke the application through a Python script.

```bash
python -m taskrelay --db demo.sqlite3 init
python -m taskrelay --db demo.sqlite3 handlers
python -m taskrelay --db demo.sqlite3 enqueue text.summary \
  --payload '{"text":"durable jobs survive interruptions"}' --key article-01
python -m taskrelay --db demo.sqlite3 enqueue numbers.aggregate \
  --payload '{"values":[2,4,6,8]}' --priority 10
python -m taskrelay --db demo.sqlite3 work
python -m taskrelay --db demo.sqlite3 list --status succeeded
python -m taskrelay --db demo.sqlite3 stats
```

The summary job returns four words, 34 characters and one line. The numeric job returns count, min, max, sum and mean. All operations print JSON; IDs are generated per submission. Use `show <id>` and `events <id>` to inspect one job. Repeating the same `--key` and equivalent specification returns the original job; it does not run twice.

### Failure and recovery demo

```bash
python -m examples.demo
```

The demo creates a temporary SQLite database, submits synthetic work, suppresses a duplicate, retries a temporary failure, and simulates a worker disappearing after it claims a job. It advances an injected test clock, recovers the lease, and checks the final result:

```json
{
  "crash_recovery_attempts": 2,
  "duplicate_suppressed": true,
  "queue": {"dead": 0, "expired": 0, "queued": 0, "ready": 0,
            "running": 0, "succeeded": 3, "total": 3},
  "retry_attempts": 2,
  "text_result": {"characters": 34, "lines": 1, "words": 4}
}
```

### Run two workers

Use two terminal sessions against the same database on one machine:

```bash
python -m taskrelay --db demo.sqlite3 work --watch --worker-id worker-a --poll 0.1
python -m taskrelay --db demo.sqlite3 work --watch --worker-id worker-b --poll 0.1
```

Add jobs from a third terminal. Stop watch workers with Ctrl+C. The ordinary `work` command drains only currently ready jobs; delayed retries require another invocation or a watching worker. Every process leaves its claimed job recoverable if interrupted.

## Recorded demo results

![Three successful jobs, duplicate suppression and retry/recovery outcomes](docs/demo/demo-summary.png)

*Summary visualization generated from the original demo's actual JSON output. Both the temporary failure and simulated worker crash recovered on attempt two; the queue completed three jobs and suppressed a duplicate.*

[Download the recorded JSON result](docs/demo/demo.json). Reproduce using `python -m examples.demo`. Crash recovery is simulated with an injected clock; this is not a physical power-loss or multi-host benchmark.

## Architecture

```mermaid
flowchart LR
  C["CLI / Python API"] --> Q["Queue: transactional storage"]
  Q <--> D[("SQLite: jobs + events")]
  W["Worker A / Worker B"] -->|atomic claim, lease token| Q
  W --> R["Explicit handler registry"]
  R -->|result or exception| W
  W -->|complete, retry, heartbeat| Q
  C -->|stats, list, events| Q
```

| Module | Responsibility |
|---|---|
| `taskrelay/queue.py` | Database schema, transactional claims, fenced state changes, idempotency, recovery, audit |
| `taskrelay/handlers.py` | Registry and four built-in safe handlers |
| `taskrelay/worker.py` | Safe dispatch, job context, retry/dead outcomes, drain loop |
| `taskrelay/cli.py` | Operator-friendly command parser and JSON output |
| `examples/demo.py` | Reproducible synthetic recovery workflow |
| `tests/` | Storage, concurrency, worker and real CLI integration tests |

See [design notes](docs/DESIGN.md) for transaction boundaries, states and failure semantics.

## Built-in handlers

| Handler | Example payload | Result |
|---|---|---|
| `text.summary` | `{"text":"hello world"}` | Character, word and line counts |
| `text.sha256` | `{"text":"hello"}` | SHA-256 of UTF-8 bytes |
| `numbers.aggregate` | `{"values":[1,2,3]}` | Count, extrema, sum, mean |
| `demo.retry` | `{"fail_until":1}` | Simulated retryable failure then success |

A developer can register trusted Python functions in-process with `Registry.register`; the CLI deliberately does not dynamically import or run user-supplied functions. Long-running trusted handlers may call `context.heartbeat()` periodically. The demo handlers return synthetic or pure computations only.

## Testing

```bash
python -m unittest discover -s tests -v
python -m examples.demo
```

**Actual host result:** 16/16 tests passed on Python 3.12.16; deterministic demo succeeded with three completed jobs and one attempt recovered from a simulated crash. The concurrency test processed 48 jobs across six worker threads with no duplicate claims and every job completed on its first attempt. A second test submitted the same idempotency key across eight threads and observed one row. CLI integration invokes the actual module in independent Python subprocesses using a temporary database.

See [verification record](docs/VERIFICATION.md). Generated SQLite databases, logs and build outputs are not in this repository.

## Practical applications

- Background ETL and offline reports on a single workstation.
- Local source-data checksums, metrics aggregation and file-processing orchestration (with trusted custom handlers).
- Simulating worker crash and retry behavior when learning distributed systems.
- Prototyping reproducible queued tasks before adopting a managed broker.

## Limits and next steps

This is a **single-machine learning and development queue**, not a distributed production broker. SQLite serializes writes and is not suited to a shared network filesystem. Leases provide at-least-once processing, not exactly-once effects: if a worker commits an external side effect then crashes before recording completion, that effect may be retried. Use idempotent handlers and durable side-effect protocols. No network exposure, authentication, automatic memory/time limits, arbitrary code execution, or automatic heartbeats are provided; trusted custom handlers must handle resources and renew leases. Wall-clock jumps can affect expiry. Database cleanup and backup policy are currently manual. Payload and result size are capped at 256 KiB JSON.

Future work: lifecycle retention and archival, jitter and metrics export, cancellation and rate limiting, multi-process stress tests, resource limits for trusted handlers, and optional broker adapters.

## License

MIT. See [LICENSE](LICENSE).
