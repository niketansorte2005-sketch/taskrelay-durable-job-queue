from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import json

from taskrelay import Queue
from taskrelay.handlers import default_registry, Registry
from taskrelay.worker import Worker

class WorkerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "worker.sqlite3"
        self.now = 100.0
        self.queue = Queue(self.path, clock=lambda: self.now)
        self.worker = Worker(self.queue, default_registry(), worker_id="worker")

    def test_demo_retry_and_handlers(self):
        retry = self.queue.enqueue("demo.retry", {"fail_until": 2}, backoff_seconds=1, max_attempts=3)
        agg = self.queue.enqueue("numbers.aggregate", {"values": [1, 2, 3]})
        self.worker.drain()
        self.assertEqual(2.0, self.queue.get(agg.id).result["mean"])
        self.assertEqual("queued", self.queue.get(retry.id).status)
        self.now += 1
        self.worker.drain()
        self.now += 2
        self.worker.drain()
        self.assertEqual({"recovered": True, "attempt": 3}, self.queue.get(retry.id).result)

    def test_invalid_and_unregistered_handlers_are_dead(self):
        bad = self.queue.enqueue("text.summary", {"text": 3})
        unknown = self.queue.enqueue("execute_shell", {"command": "never executed"})
        self.worker.drain()
        for job_id in (bad.id, unknown.id):
            job = self.queue.get(job_id)
            self.assertEqual("dead", job.status)
            self.assertEqual(1, job.attempts)

    def test_handler_can_renew_lease(self):
        registry = Registry()
        def long_work(payload, context):
            self.now += 5
            context.heartbeat()
            self.now += 6
            return {"ok": True}
        registry.register("long", long_work)
        job = self.queue.enqueue("long", {})
        outcome = Worker(self.queue, registry, worker_id="w", lease_seconds=10).step()
        self.assertEqual("succeeded", outcome.status)
        self.assertIn("heartbeat", [e["action"] for e in self.queue.events(job.id)])

    def test_stale_worker_cannot_finish(self):
        registry = Registry()
        def late(payload, context):
            self.now += 11
            return {"too": "late"}
        registry.register("late", late)
        job = self.queue.enqueue("late", {}, backoff_seconds=0)
        result = Worker(self.queue, registry, worker_id="old", lease_seconds=10).step()
        self.assertEqual("lease_lost", result.status)
        next_lease = self.queue.claim("replacement")
        self.assertEqual(job.id, next_lease.id)
        self.assertEqual(2, next_lease.attempts)

class CLITests(unittest.TestCase):
    def test_module_end_to_end(self):
        with tempfile.TemporaryDirectory() as folder:
            db = str(Path(folder) / "cli.sqlite3")
            def cli(*args):
                return subprocess.run([sys.executable, "-m", "taskrelay", "--db", db, *args],
                                      text=True, capture_output=True, check=False)
            initial = cli("init")
            self.assertEqual(0, initial.returncode, initial.stderr)
            create = cli("enqueue", "text.summary", "--payload", '{"text":"hello queue"}', "--key", "example")
            self.assertEqual(0, create.returncode, create.stderr)
            job = json.loads(create.stdout)
            self.assertNotIn("lease_token", job)
            again = cli("enqueue", "text.summary", "--payload", '{"text":"hello queue"}', "--key", "example")
            self.assertEqual(job["id"], json.loads(again.stdout)["id"])
            result = cli("work")
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual("succeeded", json.loads(result.stdout)[0]["status"])
            detail = json.loads(cli("show", job["id"]).stdout)
            self.assertEqual(2, detail["result"]["words"])
            self.assertEqual(1, json.loads(cli("stats").stdout)["succeeded"])
            self.assertEqual(3, len(json.loads(cli("events", job["id"]).stdout)))
            self.assertEqual(2, cli("enqueue", "shell", "--payload", "{}").returncode)
            self.assertEqual(2, cli("enqueue", "text.summary", "--payload", "null").returncode)

if __name__ == "__main__":
    unittest.main()
