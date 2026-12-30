"""Explicit handler registry; payloads are data, never shell commands or code."""
from __future__ import annotations
from dataclasses import dataclass
import hashlib
import math
from typing import Any, Callable

class PermanentError(ValueError):
    """Invalid or unsupported job, not safe to retry."""

class TransientError(RuntimeError):
    """A retryable error (for example, temporary resource unavailability)."""

@dataclass(frozen=True)
class Context:
    job_id: str
    attempt: int
    heartbeat: Callable[[], None]

Handler = Callable[[dict, Context], Any]

class Registry:
    def __init__(self):
        self._handlers: dict[str, Handler] = {}

    def register(self, name: str, handler: Handler) -> None:
        if not name or name in self._handlers or not callable(handler):
            raise ValueError(f"invalid or duplicate handler: {name}")
        self._handlers[name] = handler

    def names(self) -> list[str]:
        return sorted(self._handlers)

    def execute(self, name: str, payload: dict, context: Context) -> Any:
        if name not in self._handlers:
            raise PermanentError(f"unregistered handler: {name}")
        return self._handlers[name](payload, context)

def _text(payload: dict) -> str:
    value = payload.get("text")
    if not isinstance(value, str):
        raise PermanentError("text must be a string")
    return value

def text_summary(payload: dict, context: Context) -> dict:
    text = _text(payload)
    return {"characters": len(text), "words": len(text.split()),
            "lines": len(text.splitlines())}

def checksum(payload: dict, context: Context) -> dict:
    return {"sha256": hashlib.sha256(_text(payload).encode("utf-8")).hexdigest()}

def aggregate(payload: dict, context: Context) -> dict:
    values = payload.get("values")
    if not isinstance(values, list) or not values or len(values) > 10000:
        raise PermanentError("values must be a nonempty list (max 10000 items)")
    try:
        if any(type(v) not in (int, float) or not math.isfinite(v) for v in values):
            raise PermanentError("values must contain finite numbers only")
        total = math.fsum(values)
    except (OverflowError, ValueError) as exc:
        raise PermanentError("numeric range unsupported") from exc
    return {"count": len(values), "min": min(values), "max": max(values),
            "sum": total, "mean": total / len(values)}

def retry_demo(payload: dict, context: Context) -> dict:
    fail_until = payload.get("fail_until", 1)
    if type(fail_until) is not int or not 0 <= fail_until <= 20:
        raise PermanentError("fail_until must be an integer from 0 to 20")
    if context.attempt <= fail_until:
        raise TransientError("simulated temporary interruption")
    return {"recovered": True, "attempt": context.attempt}

def default_registry() -> Registry:
    registry = Registry()
    registry.register("text.summary", text_summary)
    registry.register("text.sha256", checksum)
    registry.register("numbers.aggregate", aggregate)
    registry.register("demo.retry", retry_demo)
    return registry
