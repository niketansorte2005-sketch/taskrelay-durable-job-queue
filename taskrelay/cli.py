"""Local operator interface. All output is machine-readable JSON."""
from __future__ import annotations
import argparse
from dataclasses import asdict
import json
import os
import socket
import sqlite3
import sys
import time

from .handlers import default_registry
from .queue import Queue, STATES
from .worker import Worker

def _emit(value):
    print(json.dumps(value, indent=2, sort_keys=True), flush=True)

def _public(job):
    body = asdict(job)
    body.pop("lease_token")  # do not disclose fencing credentials
    return body

def _parser():
    parser = argparse.ArgumentParser(prog="taskrelay", description="Durable local SQLite job queue")
    parser.add_argument("--db", default="taskrelay.sqlite3", help="database path")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init", help="initialize database")
    commands.add_parser("handlers", help="available safe handlers")
    submit = commands.add_parser("enqueue", help="submit finite JSON object to a registered handler")
    submit.add_argument("kind")
    submit.add_argument("--payload", default="{}")
    submit.add_argument("--key")
    submit.add_argument("--priority", type=int, default=0)
    submit.add_argument("--attempts", type=int, default=3)
    submit.add_argument("--delay", type=float, default=0)
    submit.add_argument("--backoff", type=float, default=1)
    submit.add_argument("--max-backoff", type=float, default=60)
    work = commands.add_parser("work", help="process ready jobs; exits when none are ready unless --watch")
    work.add_argument("--worker-id", default=f"{socket.gethostname()}:{os.getpid()}")
    work.add_argument("--lease", type=float, default=30)
    work.add_argument("--max-jobs", type=int, default=1000)
    work.add_argument("--watch", action="store_true")
    work.add_argument("--poll", type=float, default=0.2)
    show = commands.add_parser("show", help="view job state and safe result")
    show.add_argument("id")
    ls = commands.add_parser("list", help="view recent jobs")
    ls.add_argument("--status", choices=STATES)
    ls.add_argument("--limit", type=int, default=50)
    events = commands.add_parser("events", help="view lifecycle history")
    events.add_argument("id")
    commands.add_parser("stats", help="queue status counts")
    commands.add_parser("recover", help="recover expired leases")
    return parser

def main(argv=None):
    args = _parser().parse_args(argv)
    registry = default_registry()
    try:
        if args.command == "handlers":
            _emit(registry.names())
            return 0
        queue = Queue(args.db)
        if args.command == "init":
            _emit({"initialized": args.db})
        elif args.command == "enqueue":
            if args.kind not in registry.names():
                raise ValueError("unregistered handler; see taskrelay handlers")
            job = queue.enqueue(args.kind, json.loads(args.payload), idempotency_key=args.key,
                priority=args.priority, max_attempts=args.attempts, delay_seconds=args.delay,
                backoff_seconds=args.backoff, max_backoff_seconds=args.max_backoff)
            _emit(_public(job))
        elif args.command == "work":
            if not 1 <= args.max_jobs <= 10000 or not 0.01 <= args.poll <= 3600:
                raise ValueError("max-jobs must be 1-10000; poll must be 0.01-3600 seconds")
            worker = Worker(queue, registry, worker_id=args.worker_id, lease_seconds=args.lease)
            if args.watch:
                count = 0
                while count < args.max_jobs:
                    outcome = worker.step()
                    if outcome is None:
                        time.sleep(args.poll)
                    else:
                        _emit(asdict(outcome))
                        count += 1
            else:
                _emit([asdict(outcome) for outcome in worker.drain(args.max_jobs)])
        elif args.command == "show":
            _emit(_public(queue.get(args.id)))
        elif args.command == "list":
            _emit([_public(job) for job in queue.list(status=args.status, limit=args.limit)])
        elif args.command == "events":
            _emit(queue.events(args.id))
        elif args.command == "stats":
            _emit(queue.stats())
        elif args.command == "recover":
            _emit({"recovered": queue.recover_expired()})
        return 0
    except KeyboardInterrupt:
        return 130
    except (ValueError, KeyError, sqlite3.Error, OSError) as exc:
        print(f"taskrelay: {exc}", file=sys.stderr)
        return 2
