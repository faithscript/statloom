"""core/worker/guard.py: exactly one outcome per attempt (W26).

Navigation:
  AttemptGuard   ACTIVE -> OUTCOME(kind) -> DONE, under one mutex
  KINDS          complete, fail, release, abandon

Several parties may try to end the same attempt: the executor (complete, or fail-and-requeue, or an
abandon-release after a lost lease) and the shutdown path (a fenced release). begin_outcome(kind) returns
True for exactly one caller; every other caller must do nothing. The winner writes with its own session
and then calls finish(). A caller that wants to wait for the winner uses wait_done().

The guard decides nothing about the DATABASE: whether a write is accepted is the fence's job. It only
prevents this process from contending with itself, and makes "after a release, the executor can no
longer write" a property of the object instead of a convention.
"""
import threading
from enum import Enum

KINDS = frozenset({"complete", "fail", "release", "abandon"})


class GuardState(Enum):
    ACTIVE = "active"
    OUTCOME = "outcome"
    DONE = "done"


class AttemptGuard:
    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._state = GuardState.ACTIVE
        self._kind: str | None = None

    @property
    def state(self) -> GuardState:
        with self._cond:
            return self._state

    @property
    def kind(self) -> str | None:
        with self._cond:
            return self._kind

    def is_active(self) -> bool:
        with self._cond:
            return self._state is GuardState.ACTIVE

    def begin_outcome(self, kind: str) -> bool:
        if kind not in KINDS:
            raise ValueError("unknown outcome kind")
        with self._cond:
            if self._state is not GuardState.ACTIVE:
                return False
            self._state, self._kind = GuardState.OUTCOME, kind
            return True

    def finish(self) -> None:
        with self._cond:
            if self._state is not GuardState.OUTCOME:
                raise RuntimeError("finish() without a begun outcome")
            self._state = GuardState.DONE
            self._cond.notify_all()

    def wait_done(self, timeout: float) -> bool:
        with self._cond:
            return self._cond.wait_for(lambda: self._state is GuardState.DONE, timeout=timeout)
