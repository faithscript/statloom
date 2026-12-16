"""core/worker/evidence.py: progress beacons (liveness) and the evidence board (readiness) (W23).

Navigation:
  Beacons         each loop stamps a monotonic time around every sub-operation; overdue() lists stalled loops
  EvidenceBoard   timestamped dependency observations; fresh_ok() is False for a stale or failed observation
  parse_kafka_stats  reduce librdkafka's statistics JSON to what readiness and FetchProgress need
  FetchProgress   liveness for the fetcher: fetch requests must keep moving while the group is up and a partition
                  is assigned and unpaused; stalled() after fetch_stall_seconds without one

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
    fetch_requests: int = 0

    @property
    def connected_and_steady(self) -> bool:
        return self.brokers_up >= 1 and self.join_state == "steady"

    @property
    def group_steady(self) -> bool:
        return self.group_state == "up" and self.join_state == "steady"


def parse_kafka_stats(raw: str | bytes) -> KafkaEvidence | None:
    """librdkafka statistics JSON -> broker connectivity and group membership. None if unreadable."""
    try:
        obj = json.loads(raw)
        brokers = obj.get("brokers") or {}
        real = [b for b in brokers.values() if isinstance(b, dict) and b.get("nodeid", 0) >= 0]
        up = sum(1 for b in real if b.get("state") == "UP")
        fetches = sum(int((b.get("req") or {}).get("Fetch", 0)) for b in real)
        cgrp = obj.get("cgrp") or {}
        return KafkaEvidence(up, cgrp.get("state"), cgrp.get("join_state"), fetches)
    except (ValueError, AttributeError, TypeError):
        return None


class FetchProgress:
    def __init__(self, stall_seconds: float, clock=time.monotonic) -> None:
        self._stall_seconds, self._clock = stall_seconds, clock
        self._lock = threading.Lock()
        self._count: int | None = None
        self._since: float | None = None
        self._reported = False

    def observe(self, fetch_requests: int, expecting: bool) -> bool:
        now = self._clock()
        with self._lock:
            if not expecting:
                self._count, self._since, self._reported = None, None, False
                return False
            if fetch_requests != self._count:
                self._count, self._since, self._reported = fetch_requests, now, False
                return False
            if self._reported or now - self._since < self._stall_seconds:
                return False
            self._reported = True
            return True

    def stalled_seconds(self) -> float:
        with self._lock:
            since = self._since
        return 0.0 if since is None else self._clock() - since

    def stalled(self) -> bool:
        return self.stalled_seconds() >= self._stall_seconds
