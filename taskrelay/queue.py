"""Transactional SQLite job storage and lease fencing."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import json
import math
from pathlib import Path
import re
import sqlite3
import time
from typing import Any, Callable, Iterator
import uuid

MAX_JSON_BYTES = 256 * 1024
STATES = ("queued", "running", "succeeded", "dead")
SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
 id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL,
 idempotency_key TEXT UNIQUE, status TEXT NOT NULL CHECK(status IN ('queued','running','succeeded','dead')),
 priority INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
 backoff_seconds REAL NOT NULL, max_backoff_seconds REAL NOT NULL,
 created_at REAL NOT NULL, updated_at REAL NOT NULL, available_at REAL NOT NULL,
 lease_token TEXT, lease_until REAL, worker_id TEXT,
 result TEXT, last_error TEXT,
 CHECK ((status='running' AND lease_token IS NOT NULL AND lease_until IS NOT NULL AND worker_id IS NOT NULL)
    OR (status<>'running' AND lease_token IS NULL AND lease_until IS NULL AND worker_id IS NULL))
);
CREATE INDEX IF NOT EXISTS ix_jobs_ready ON jobs(status, available_at, priority DESC, created_at);
CREATE INDEX IF NOT EXISTS ix_jobs_leases ON jobs(status, lease_until);
CREATE TABLE IF NOT EXISTS events (
 seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES jobs(id),
 timestamp REAL NOT NULL, action TEXT NOT NULL, attempt INTEGER NOT NULL, detail TEXT
);
CREATE INDEX IF NOT EXISTS ix_events_job ON events(job_id, seq);
"""

class LeaseLost(RuntimeError):
    """A stale process attempted to mutate a job after its lease expired or transferred."""

class IdempotencyConflict(ValueError):
    """An idempotency key was submitted with a different immutable job specification."""

def _json(value: Any) -> str:
    try:
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("value must be finite JSON") from exc
    if len(encoded.encode("utf-8")) > MAX_JSON_BYTES:
        raise ValueError("JSON exceeds 256 KiB limit")
    return encoded

def _seconds(value: float, name: str, minimum: float = 0.0) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < minimum:
        raise ValueError(f"{name} must be a finite number >= {minimum}")
    return float(value)

def _identifier(value: str, name: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 128:
        raise ValueError(f"{name} must be 1-128 characters")
    return value

@dataclass(frozen=True)
class Job:
    id: str
    kind: str
    payload: dict
    idempotency_key: str | None
    status: str
    priority: int
    attempts: int
    max_attempts: int
    backoff_seconds: float
    max_backoff_seconds: float
    created_at: float
    updated_at: float
    available_at: float
    lease_token: str | None
    lease_until: float | None
    worker_id: str | None
    result: Any
    last_error: str | None

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Job:
        values = dict(row)
        values["payload"] = json.loads(values["payload"])
        values["result"] = json.loads(values["result"]) if values["result"] is not None else None
        return cls(**values)

class Queue:
    """Create one connection per operation; all state changes use BEGIN IMMEDIATE."""

    def __init__(self, path: str | Path, *, clock: Callable[[], float] = time.time):
        if str(path) == ":memory:":
            raise ValueError("a file-backed SQLite database is required")
        self.path = str(path)
        self.clock = clock
        with self._connection() as db:
            db.execute("PRAGMA journal_mode=WAL")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, 1):
                raise ValueError(f"unsupported database schema version: {version}")
            db.executescript(SCHEMA)
            db.execute("PRAGMA user_version=1")

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        try:
            yield db
        finally:
            db.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with self._connection() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    @staticmethod
    def _read(db: sqlite3.Connection, job_id: str) -> Job:
        row = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(f"unknown job: {job_id}")
        return Job.from_row(row)

    @staticmethod
    def _event(db, job_id, now, action, attempt, detail=None):
        db.execute("INSERT INTO events(job_id,timestamp,action,attempt,detail) VALUES(?,?,?,?,?)",
                   (job_id, now, action, attempt, detail))

    def enqueue(self, kind: str, payload: dict, *, idempotency_key: str | None = None,
                priority: int = 0, max_attempts: int = 3, delay_seconds: float = 0,
                backoff_seconds: float = 1, max_backoff_seconds: float = 60) -> Job:
        if not isinstance(kind, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", kind):
            raise ValueError("kind must use 1-64 letters, digits, dots, hyphens or underscores")
        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object")
        body = _json(payload)
        if idempotency_key is not None:
            _identifier(idempotency_key, "idempotency key")
        if type(priority) is not int or not -100 <= priority <= 100:
            raise ValueError("priority must be an integer between -100 and 100")
        if type(max_attempts) is not int or not 1 <= max_attempts <= 20:
            raise ValueError("max_attempts must be an integer between 1 and 20")
        delay = _seconds(delay_seconds, "delay_seconds")
        backoff = _seconds(backoff_seconds, "backoff_seconds")
        cap = _seconds(max_backoff_seconds, "max_backoff_seconds", backoff)
        with self._transaction() as db:
            now = self.clock()
            if idempotency_key is not None:
                old = db.execute("SELECT * FROM jobs WHERE idempotency_key=?", (idempotency_key,)).fetchone()
                if old is not None:
                    immutable = (old["kind"], old["payload"], old["priority"], old["max_attempts"],
                                 old["backoff_seconds"], old["max_backoff_seconds"])
                    if immutable != (kind, body, priority, max_attempts, backoff, cap):
                        raise IdempotencyConflict("key already exists with different job specification")
                    return Job.from_row(old)
            job_id = uuid.uuid4().hex
            db.execute("""INSERT INTO jobs(id,kind,payload,idempotency_key,status,priority,
                         max_attempts,backoff_seconds,max_backoff_seconds,created_at,updated_at,available_at)
                         VALUES(?,?,?,?,'queued',?,?,?,?,?,?,?)""",
                       (job_id, kind, body, idempotency_key, priority, max_attempts,
                        backoff, cap, now, now, now + delay))
            self._event(db, job_id, now, "enqueued", 0)
            return self._read(db, job_id)

    @staticmethod
    def _backoff(job: Job) -> float:
        return min(job.max_backoff_seconds, job.backoff_seconds * 2 ** (job.attempts - 1))

    def _fail(self, db, job: Job, now: float, error: str, retryable: bool, action: str) -> Job:
        terminal = not retryable or job.attempts >= job.max_attempts
        state = "dead" if terminal else "queued"
        available = now if terminal else now + self._backoff(job)
        error = str(error)[:2000]
        db.execute("""UPDATE jobs SET status=?, available_at=?, updated_at=?, last_error=?,
                     lease_token=NULL, lease_until=NULL, worker_id=NULL WHERE id=?""",
                   (state, available, now, error, job.id))
        self._event(db, job.id, now, action, job.attempts, error)
        self._event(db, job.id, now, "dead" if terminal else "retry_scheduled", job.attempts,
                    str(available))
        return self._read(db, job.id)

    def _recover(self, db, now: float) -> int:
        expired = db.execute("SELECT * FROM jobs WHERE status='running' AND lease_until<=?", (now,)).fetchall()
        for row in expired:
            self._fail(db, Job.from_row(row), now, "worker lease expired", True, "lease_expired")
        return len(expired)

    def recover_expired(self) -> int:
        with self._transaction() as db:
            return self._recover(db, self.clock())

    def claim(self, worker_id: str, *, lease_seconds: float = 30) -> Job | None:
        _identifier(worker_id, "worker_id")
        period = _seconds(lease_seconds, "lease_seconds", 0.001)
        with self._transaction() as db:
            now = self.clock()
            self._recover(db, now)
            chosen = db.execute("""SELECT id FROM jobs WHERE status='queued' AND available_at<=?
                                 ORDER BY priority DESC, created_at, id LIMIT 1""", (now,)).fetchone()
            if chosen is None:
                return None
            token = uuid.uuid4().hex
            db.execute("""UPDATE jobs SET status='running', attempts=attempts+1, updated_at=?,
                         lease_token=?, lease_until=?, worker_id=? WHERE id=?""",
                       (now, token, now + period, worker_id, chosen["id"]))
            job = self._read(db, chosen["id"])
            self._event(db, job.id, now, "claimed", job.attempts, worker_id)
            return job

    def _leased(self, db, job_id: str, token: str, now: float) -> Job:
        job = self._read(db, job_id)
        if job.status != "running" or job.lease_token != token or job.lease_until is None or job.lease_until <= now:
            raise LeaseLost(f"lease lost for job {job_id}")
        return job

    def heartbeat(self, job_id: str, token: str, *, lease_seconds: float = 30) -> Job:
        period = _seconds(lease_seconds, "lease_seconds", 0.001)
        with self._transaction() as db:
            now = self.clock()
            job = self._leased(db, job_id, token, now)
            until = max(job.lease_until, now + period)
            db.execute("UPDATE jobs SET lease_until=?,updated_at=? WHERE id=?", (until, now, job_id))
            self._event(db, job_id, now, "heartbeat", job.attempts)
            return self._read(db, job_id)

    def complete(self, job_id: str, token: str, result: Any) -> Job:
        encoded = _json(result)
        with self._transaction() as db:
            now = self.clock()
            job = self._leased(db, job_id, token, now)
            db.execute("""UPDATE jobs SET status='succeeded', result=?, updated_at=?, last_error=NULL,
                         lease_token=NULL,lease_until=NULL,worker_id=NULL WHERE id=?""",
                       (encoded, now, job_id))
            self._event(db, job_id, now, "succeeded", job.attempts)
            return self._read(db, job_id)

    def fail(self, job_id: str, token: str, error: str, *, retryable: bool = True) -> Job:
        with self._transaction() as db:
            now = self.clock()
            job = self._leased(db, job_id, token, now)
            return self._fail(db, job, now, error, retryable, "handler_failed")

    def get(self, job_id: str) -> Job:
        with self._connection() as db:
            return self._read(db, job_id)

    def list(self, *, status: str | None = None, limit: int = 50) -> list[Job]:
        if status is not None and status not in STATES:
            raise ValueError("unknown status")
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("limit must be 1-1000")
        with self._connection() as db:
            rows = db.execute("""SELECT * FROM jobs WHERE (? IS NULL OR status=?)
                              ORDER BY created_at DESC,id DESC LIMIT ?""", (status, status, limit))
            return [Job.from_row(row) for row in rows]

    def events(self, job_id: str) -> list[dict]:
        with self._connection() as db:
            self._read(db, job_id)
            return [dict(row) for row in db.execute("SELECT * FROM events WHERE job_id=? ORDER BY seq", (job_id,))]

    def stats(self) -> dict:
        with self._connection() as db:
            now = self.clock()
            row = db.execute("""SELECT COUNT(*) total,
                SUM(status='queued') queued, SUM(status='running') running,
                SUM(status='succeeded') succeeded, SUM(status='dead') dead,
                SUM(status='queued' AND available_at<=?) ready,
                SUM(status='running' AND lease_until<=?) expired
                FROM jobs""", (now, now)).fetchone()
            return {key: (row[key] or 0) for key in row.keys()}
