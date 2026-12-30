# Verification record

Environment: Python 3.12.16, Linux, SQLite via Python standard library. All tests used temporary synthetic databases. Commands run:

```text
PYTHONDONTWRITEBYTECODE=1 python -m unittest discover -s tests -v
Ran 16 tests in 1.689s
OK

PYTHONDONTWRITEBYTECODE=1 python -m examples.demo
duplicate_suppressed: true
retry_attempts: 2
crash_recovery_attempts: 2
queue: 3 succeeded, 0 queued, 0 running, 0 dead, 0 expired
```

Coverage includes persistence across connections, priorities and delayed jobs, backoff and maximum attempts, final expired-lease handling, stale token failures, heartbeat extension, payload validation, permanent errors, concurrent claims (48 jobs / six threads), concurrent idempotent submissions (eight threads), worker retry and recovery, and CLI initialization/enqueue/work/show/stats/events through new subprocesses.

This is functional verification, not a load benchmark. Multi-host deployment and physical crash/power-loss durability were not tested; expiry is simulated using an injected clock. Number of tests and demo output are actual observed results.
