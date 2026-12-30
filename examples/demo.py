"""Deterministic end-to-end demo using a temporary database and synthetic jobs."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json

from taskrelay import Queue
from taskrelay.handlers import default_registry
from taskrelay.worker import Worker

def run():
    now = 1000.0
    with TemporaryDirectory() as folder:
        queue = Queue(Path(folder) / "demo.sqlite3", clock=lambda: now)
        text = queue.enqueue("text.summary", {"text": "durable jobs survive interruptions"}, idempotency_key="demo/text")
        duplicate = queue.enqueue("text.summary", {"text": "durable jobs survive interruptions"}, idempotency_key="demo/text")
        assert text.id == duplicate.id
        retry = queue.enqueue("demo.retry", {"fail_until": 1}, backoff_seconds=2)
        lost = queue.enqueue("text.sha256", {"text": "fixture"}, priority=20, backoff_seconds=0)
        assert queue.claim("simulated-crash", lease_seconds=1).id == lost.id
        worker = Worker(queue, default_registry(), worker_id="demo")
        worker.drain()
        now += 2
        worker.drain()
        report = {
            "duplicate_suppressed": text.id == duplicate.id,
            "retry_attempts": queue.get(retry.id).attempts,
            "crash_recovery_attempts": queue.get(lost.id).attempts,
            "text_result": queue.get(text.id).result,
            "queue": queue.stats(),
        }
        assert report["queue"]["succeeded"] == 3
        assert report["retry_attempts"] == 2
        assert report["crash_recovery_attempts"] == 2
        print(json.dumps(report, indent=2, sort_keys=True))

if __name__ == "__main__":
    run()
