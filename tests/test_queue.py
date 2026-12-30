from concurrent.futures import ThreadPoolExecutor
import tempfile
import threading
import unittest
from pathlib import Path

from taskrelay import Queue, LeaseLost, IdempotencyConflict

class Clock:
    def __init__(self):
        self.value = 1000.0
    def __call__(self):
        return self.value
    def advance(self, amount):
        self.value += amount

class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "queue.sqlite3"
        self.clock = Clock()
        self.queue = Queue(self.path, clock=self.clock)

    def test_persistence_and_success(self):
        submitted = self.queue.enqueue("sum", {"v": [1, 2]})
        reopened = Queue(self.path, clock=self.clock)
        job = reopened.claim("worker")
        self.assertEqual(submitted.id, job.id)
        self.assertEqual(1, job.attempts)
        finished = reopened.complete(job.id, job.lease_token, {"sum": 3})
        self.assertEqual("succeeded", finished.status)
        self.assertIsNone(finished.lease_token)
        self.assertEqual({"sum": 3}, self.queue.get(job.id).result)
        self.assertEqual(["enqueued", "claimed", "succeeded"],
                         [e["action"] for e in self.queue.events(job.id)])

    def test_priority_delay_and_ready_stats(self):
        low = self.queue.enqueue("x", {}, priority=0)
        high = self.queue.enqueue("x", {}, priority=50)
        delayed = self.queue.enqueue("x", {}, priority=100, delay_seconds=10)
        self.assertEqual(2, self.queue.stats()["ready"])
        self.assertEqual(high.id, self.queue.claim("a").id)
        self.assertEqual(low.id, self.queue.claim("a").id)
        self.assertIsNone(self.queue.claim("a"))
        self.clock.advance(10)
        self.assertEqual(delayed.id, self.queue.claim("b").id)

    def test_retry_backoff_cap_and_dead_letter(self):
        job = self.queue.enqueue("x", {}, max_attempts=3, backoff_seconds=2, max_backoff_seconds=3)
        first = self.queue.claim("a")
        retry = self.queue.fail(job.id, first.lease_token, "interrupted")
        self.assertEqual(self.clock() + 2, retry.available_at)
        self.assertIsNone(self.queue.claim("b"))
        self.clock.advance(2)
        second = self.queue.claim("b")
        retry = self.queue.fail(job.id, second.lease_token, "again")
        self.assertEqual(self.clock() + 3, retry.available_at)
        self.clock.advance(3)
        third = self.queue.claim("c")
        dead = self.queue.fail(job.id, third.lease_token, "exhausted")
        self.assertEqual("dead", dead.status)
        self.assertEqual(3, dead.attempts)
        self.assertEqual(1, self.queue.stats()["dead"])
        self.assertIsNone(self.queue.claim("c"))

    def test_expired_lease_and_fencing(self):
        original = self.queue.enqueue("x", {}, backoff_seconds=0)
        old = self.queue.claim("lost", lease_seconds=2)
        self.clock.advance(2)
        self.assertEqual(1, self.queue.stats()["expired"])
        replacement = self.queue.claim("replacement", lease_seconds=5)
        self.assertEqual(original.id, replacement.id)
        self.assertNotEqual(old.lease_token, replacement.lease_token)
        for operation in (self.queue.complete, self.queue.fail):
            with self.assertRaises(LeaseLost):
                operation(old.id, old.lease_token, "stale")
        with self.assertRaises(LeaseLost):
            self.queue.heartbeat(old.id, old.lease_token)
        self.assertEqual("succeeded", self.queue.complete(replacement.id, replacement.lease_token, {}).status)

    def test_expired_final_attempt_dies(self):
        original = self.queue.enqueue("x", {}, max_attempts=1)
        self.queue.claim("worker", lease_seconds=1)
        self.clock.advance(1)
        self.assertEqual(1, self.queue.recover_expired())
        self.assertEqual(0, self.queue.recover_expired())
        self.assertEqual("dead", self.queue.get(original.id).status)

    def test_heartbeat_never_shortens_lease(self):
        self.queue.enqueue("x", {})
        job = self.queue.claim("worker", lease_seconds=10)
        self.clock.advance(2)
        renewal = self.queue.heartbeat(job.id, job.lease_token, lease_seconds=1)
        self.assertEqual(job.lease_until, renewal.lease_until)
        renewal = self.queue.heartbeat(job.id, job.lease_token, lease_seconds=20)
        self.assertEqual(self.clock() + 20, renewal.lease_until)
        self.clock.advance(10)
        self.assertEqual(0, self.queue.recover_expired())
        self.assertEqual("succeeded", self.queue.complete(job.id, job.lease_token, None).status)

    def test_idempotency_canonical_json_and_conflict(self):
        one = self.queue.enqueue("x", {"b": 2, "a": 1}, idempotency_key="order-1")
        same = self.queue.enqueue("x", {"a": 1, "b": 2}, idempotency_key="order-1")
        self.assertEqual(one.id, same.id)
        with self.assertRaises(IdempotencyConflict):
            self.queue.enqueue("x", {"a": 5}, idempotency_key="order-1")
        self.assertEqual(1, self.queue.stats()["total"])
        self.assertEqual(1, len(self.queue.events(one.id)))

    def test_parallel_claims_no_duplicate_lease(self):
        count = 48
        for i in range(count):
            self.queue.enqueue("x", {"i": i})
        barrier = threading.Barrier(6)
        def consume(i):
            q = Queue(self.path, clock=self.clock)
            barrier.wait(timeout=10)
            ids = []
            while True:
                job = q.claim(f"worker-{i}")
                if job is None:
                    break
                ids.append(job.id)
                q.complete(job.id, job.lease_token, {"i": job.payload["i"]})
            return ids
        with ThreadPoolExecutor(max_workers=6) as pool:
            ids = [job_id for batch in pool.map(consume, range(6)) for job_id in batch]
        self.assertEqual(count, len(ids))
        self.assertEqual(count, len(set(ids)))
        self.assertEqual(count, self.queue.stats()["succeeded"])
        self.assertTrue(all(job.attempts == 1 for job in self.queue.list(limit=100)))

    def test_parallel_idempotency(self):
        barrier = threading.Barrier(8)
        def submit(i):
            q = Queue(self.path, clock=self.clock)
            barrier.wait(timeout=10)
            return q.enqueue("x", {}, idempotency_key="singleton").id
        with ThreadPoolExecutor(max_workers=8) as pool:
            ids = list(pool.map(submit, range(8)))
        self.assertEqual(1, len(set(ids)))
        self.assertEqual(1, self.queue.stats()["total"])

    def test_input_validation_and_missing_job(self):
        for args in (["bad kind", {}], ["x", []], ["x", {"n": float("nan")}], ["x", {"blob": "a" * 300000}]):
            with self.assertRaises(ValueError):
                self.queue.enqueue(*args)
        for options in ({"priority": 101}, {"max_attempts": 0}, {"delay_seconds": -1}, {"backoff_seconds": 2, "max_backoff_seconds": 1}):
            with self.assertRaises(ValueError):
                self.queue.enqueue("x", {}, **options)
        with self.assertRaises(KeyError):
            self.queue.get("not-found")
        self.assertEqual(0, self.queue.stats()["total"])

    def test_permanent_error_dead_without_retry(self):
        self.queue.enqueue("x", {}, max_attempts=3)
        job = self.queue.claim("worker")
        dead = self.queue.fail(job.id, job.lease_token, "bad input", retryable=False)
        self.assertEqual("dead", dead.status)
        self.assertEqual(1, dead.attempts)

if __name__ == "__main__":
    unittest.main()
