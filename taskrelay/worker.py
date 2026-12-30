"""Worker lifecycle, safe handler dispatch and lease-aware state transitions."""
from __future__ import annotations
from dataclasses import dataclass
import time
from .handlers import Context, PermanentError, Registry
from .queue import LeaseLost, Queue

@dataclass(frozen=True)
class Outcome:
    job_id: str
    status: str
    attempts: int

class Worker:
    def __init__(self, queue: Queue, registry: Registry, *, worker_id: str, lease_seconds: float = 30):
        self.queue = queue
        self.registry = registry
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds

    def step(self) -> Outcome | None:
        job = self.queue.claim(self.worker_id, lease_seconds=self.lease_seconds)
        if job is None:
            return None
        token = job.lease_token
        assert token is not None
        def heartbeat():
            self.queue.heartbeat(job.id, token, lease_seconds=self.lease_seconds)
        context = Context(job.id, job.attempts, heartbeat)
        try:
            result = self.registry.execute(job.kind, job.payload, context)
            finished = self.queue.complete(job.id, token, result)
        except LeaseLost:
            return Outcome(job.id, "lease_lost", job.attempts)
        except Exception as exc:
            try:
                finished = self.queue.fail(job.id, token, f"{type(exc).__name__}: {exc}",
                                           retryable=not isinstance(exc, PermanentError))
            except LeaseLost:
                return Outcome(job.id, "lease_lost", job.attempts)
        return Outcome(finished.id, finished.status, finished.attempts)

    def drain(self, max_jobs: int = 1000) -> list[Outcome]:
        if type(max_jobs) is not int or not 1 <= max_jobs <= 10000:
            raise ValueError("max_jobs must be 1-10000")
        results = []
        for _ in range(max_jobs):
            outcome = self.step()
            if outcome is None:
                break
            results.append(outcome)
        return results
