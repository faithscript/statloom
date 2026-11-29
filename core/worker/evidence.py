"""core/worker/evidence.py: progress beacons (liveness) and the evidence board (readiness) (W23).

Navigation:
  Beacons         each loop stamps a monotonic time around every sub-operation; overdue() lists stalled loops
  EvidenceBoard   timestamped dependency observations; fresh_ok() is False for a stale or failed observation
  parse_kafka_stats  reduce librdkafka's statistics JSON to what readiness needs

Liveness asks only "did every loop make progress within its own bound?" and never touches a dependency.
Readiness asks "is each piece of evidence ok AND recent?": an observation older than its max age counts as
failed, so a hung probe thread makes the worker not ready instead of leaving a stale "ready" in place.
Both take an injectable clock so tests control time. Thread-safe.
"""
import json
import threading
import time
from dataclasses import dataclass


class Beacons:
    def __init__(self, clock=time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._last: dict[str, float] = {}
        self._max_age: dict[str, float] = {}
        self._suspended: set[str] = set()

    def register(self, name: str, max_age_seconds: float) -> None:
        with self._lock:
            self._max_age[name] = max_age_seconds
            self._last[name] = self._clock()

    def stamp(self, name: str) -> None:
        with self._lock:
            if name not in self._max_age:
                raise KeyError(name)
            self._last[name] = self._clock()

    def suspend(self, name: str) -> None:
        """A loop that is legitimately idle (e.g. the keeper when no attempt runs) is not judged."""
        with self._lock:
            self._suspended.add(name)

    def resume(self, name: str) -> None:
        with self._lock:
            self._suspended.discard(name)
            self._last[name] = self._clock()

    def overdue(self) -> list[str]:
        now = self._clock()
        with self._lock:
            return sorted(n for n, age in self._max_age.items()
                          if n not in self._suspended and now - self._last[n] > age)

    def age(self, name: str) -> float:
        with self._lock:
            return self._clock() - self._last[name]


@dataclass(frozen=True)
class Observation:
    ok: bool
    at: float


class EvidenceBoard:
    def __init__(self, clock=time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._items: dict[str, Observation] = {}

    def record(self, name: str, ok: bool) -> None:
        with self._lock:
            self._items[name] = Observation(bool(ok), self._clock())

    def fresh_ok(self, name: str, max_age_seconds: float) -> bool:
        with self._lock:
            o = self._items.get(name)
        return o is not None and o.ok and (self._clock() - o.at) <= max_age_seconds

    def get(self, name: str) -> Observation | None:
        with self._lock:
            return self._items.get(name)


@dataclass(frozen=True)
class KafkaEvidence:
    brokers_up: int
    group_state: str | None
    join_state: str | None

    @property
    def connected_and_steady(self) -> bool:
        return self.brokers_up >= 1 and self.join_state == "steady"


def parse_kafka_stats(raw: str | bytes) -> KafkaEvidence | None:
    """librdkafka statistics JSON -> broker connectivity and group membership. None if unreadable."""
    try:
        obj = json.loads(raw)
        brokers = obj.get("brokers") or {}
        up = sum(1 for b in brokers.values() if isinstance(b, dict) and b.get("state") == "UP" and b.get("nodeid", 0) >= 0)
        cgrp = obj.get("cgrp") or {}
        return KafkaEvidence(up, cgrp.get("state"), cgrp.get("join_state"))
    except (ValueError, AttributeError, TypeError):
        return None
