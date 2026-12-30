# Design notes

## Data and consistency model

The queue stores an immutable kind, canonical JSON payload, scheduling parameters, attempt counter and mutable status in `jobs`. A unique index on `idempotency_key` arbitrates duplicate submissions. The event table is append-only through the application API, with a sequence number for ordering job history and foreign key to the job. Event details contain the worker ID or bounded diagnostic string, not credentials.

Each operation opens an independent SQLite connection with a ten-second busy timeout and foreign keys. Initialization enables WAL mode and marks schema version 1. Write paths use `BEGIN IMMEDIATE`, so two writers cannot select and claim the same row simultaneously. Jobs and event records commit in the same transaction. Handler execution and JSON result computation are outside those transactions, keeping the write lock short.

Claiming recovers expired leases, then selects the first ready queued job by priority descending, creation time and stable ID. It increments the attempt count, assigns an unpredictable lease token and records the expiry. Claim/recovery updates and corresponding events commit atomically. New claims cannot see an uncommitted transition.

## State transitions

```mermaid
stateDiagram-v2
  [*] --> queued: enqueue
  queued --> running: claim / attempts++
  running --> running: heartbeat / extend
  running --> succeeded: fenced completion
  running --> queued: retryable failure / expiry, attempts remain
  running --> dead: permanent failure / attempts exhausted
  succeeded --> [*]
  dead --> [*]
```

The state table uses a CHECK constraint requiring token, worker and deadline only for running jobs. Every heartbeat, success and failure operation validates the token, status and deadline inside a write transaction. Once the deadline has passed, even an old worker that was not yet replaced cannot complete the job. Recovery clears the prior token and schedules a new attempt (or moves the job to dead).

## Scheduling rules

- Job delay specifies earliest availability, not deadline.
- A retry delay is `min(max_backoff_seconds, backoff_seconds * 2**(attempt - 1))`.
- An expired lease consumes that attempt; retries honor the same delay.
- Non-retryable failures go directly to dead state.
- Heartbeats extend but never shorten the lease.
- An idempotency key binds kind, canonical payload, priority and retry policy. Repeated submissions return the existing job regardless of delay; the first submission determines initial availability. The queue retains keys as long as their records remain in the database.
- Statistics distinguish queued jobs from immediately ready jobs, and running jobs from expired leases awaiting recovery. The read view does not mutate state.

## Failure boundaries

A process may die after triggering an external effect but before committing success. Lease fencing prevents stale database completions; it cannot undo external effects or stop the handler itself. Consequently the queue promises **at-least-once attempts** and durable queue transitions, not exactly-once side effects. Pure built-ins are safe to rerun. Do not use submitted JSON as code. Trusted custom handlers need idempotency and resource/time bounds.

A database file is local sensitive state if payloads include sensitive data; use synthetic inputs for this project and keep generated database files out of version control. The CLI deliberately redacts lease tokens. There is no API server or authorization layer.
