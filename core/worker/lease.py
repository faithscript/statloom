"""core/worker/lease.py: the lease keeper: heartbeats and the worker's LOCAL view of its lease (W8, W9, W27).

Navigation:
  LeaseState    ALIVE, SUSPECT, LOST_DEADLINE, LOST_FENCED
  LeaseKeeper   heartbeat loop with a conservative monotonic deadline; tick() does one step without a thread

Local state gates STARTING work; the database fence alone gates WRITING (the existing rules accept a
completion from an expired but unreclaimed owner). So:
  * The deadline is the monotonic time taken BEFORE a claim (or heartbeat) request was sent, plus the
    lease: always earlier than the database's real deadline, never later.
  * SUSPECT = the last heartbeat failed, or less than one interval remains. A successful heartbeat returns
    the keeper to ALIVE.
  * LOST_DEADLINE = the deadline passed with no success (local clock only). LOST_FENCED = the database said
    StaleClaim while the attempt's guard was still ACTIVE. Both are IRREVERSIBLE: a late successful reply
    never revives them. After either, no further heartbeat is sent (heartbeating for an attempt the worker
    has abandoned would strand the job behind a lease nobody uses).
  * A heartbeat that FAILS (any exception other than StaleClaim) changes nothing but the SUSPECT flag: whether
    it committed is unknown, and the conservative deadline already covers both cases.
Own session per tick, from a factory the runtime points at its own small engine, so a busy executor can never
starve the heartbeat of a connection. Never logs exception text.
"""
import logging
import random
import threading
import time
import uuid
from enum import Enum

from core.db.session import session_scope
from core.services.errors import StaleClaim
# One statement per heartbeat (job_state.heartbeat also re-reads the row): the keeper's worst case is then exactly one
# connect plus one statement, which is what the startup check `connect + statement < heartbeat interval` assumes.
from core.services.job_state import extend_lease as heartbeat
from core.worker.guard import AttemptGuard

log = logging.getLogger("statloom.worker.lease")


class LeaseState(Enum):
    ALIVE = "alive"
    SUSPECT = "suspect"
    LOST_DEADLINE = "lost_deadline"
    LOST_FENCED = "lost_fenced"

    @property
    def is_lost(self) -> bool:
        return self in (LeaseState.LOST_DEADLINE, LeaseState.LOST_FENCED)


class LeaseKeeper:
    def __init__(self, job_id: uuid.UUID, worker: str, attempt: int, lease_seconds: float, interval_seconds: float,
                 session_factory, guard: AttemptGuard, *, claim_sent_at: float, clock=time.monotonic,
                 beacon=None, rng: random.Random | None = None) -> None:
        if interval_seconds > lease_seconds / 3:
            raise ValueError("heartbeat interval must be at most a third of the lease")
        self.job_id, self.worker, self.attempt = job_id, worker, attempt
        self._lease, self._interval = float(lease_seconds), float(interval_seconds)
        self._factory, self._guard, self._clock, self._beacon = session_factory, guard, clock, beacon
        self._rng = rng or random.Random()
        self._lock = threading.Lock()
        self._deadline = claim_sent_at + self._lease        # valid before the first heartbeat
        self._last_failed = False
        self._lost: LeaseState | None = None                # sticky once set
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.heartbeats_ok = 0
        self.heartbeats_failed = 0

    # --- state -------------------------------------------------------------------------------
    @property
    def deadline(self) -> float:
        with self._lock:
            return self._deadline

    @property
    def state(self) -> LeaseState:
        with self._lock:
            return self._state_locked()

    def _state_locked(self) -> LeaseState:
        if self._lost is not None:
            return self._lost
        now = self._clock()
        if now >= self._deadline:
            self._lost = LeaseState.LOST_DEADLINE
            log.info("lease_lost", extra={"job_id": str(self.job_id), "worker": self.worker, "attempt": self.attempt,
                                          "reason": "deadline"})
            return self._lost
        if self._last_failed or self._deadline - now < self._interval:
            return LeaseState.SUSPECT
        return LeaseState.ALIVE

    # --- one heartbeat -----------------------------------------------------------------------
    def tick(self) -> LeaseState:
        """Send one heartbeat (if the attempt is not already lost) and return the resulting state."""
        if self.state.is_lost:
            return self.state                                # no heartbeat for an abandoned attempt (W27)
        sent = self._clock()                                 # taken BEFORE the request leaves
        try:
            with session_scope(self._factory) as s:
                heartbeat(s, self.job_id, self.worker, self.attempt, self._lease)
        except StaleClaim:
            with self._lock:
                if self._lost is None and self._guard.is_active():
                    self._lost = LeaseState.LOST_FENCED
                    log.info("lease_lost", extra={"job_id": str(self.job_id), "worker": self.worker,
                                                  "attempt": self.attempt, "reason": "stale_claim"})
        except Exception as e:  # noqa: BLE001  a failed heartbeat is counted, never raised into the executor
            with self._lock:
                self._last_failed = True
                self.heartbeats_failed += 1
            log.warning("heartbeat_failed", extra={"job_id": str(self.job_id), "worker": self.worker,
                                                   "attempt": self.attempt, "reason": type(e).__name__.lower()[:60]})
        else:
            with self._lock:
                if self._lost is None and self._clock() >= self._deadline:
                    self._lost = LeaseState.LOST_DEADLINE    # the reply arrived after the deadline: too late (W27)
                elif self._lost is None:
                    self._deadline = max(self._deadline, sent + self._lease)
                    self._last_failed = False
                    self.heartbeats_ok += 1
        finally:
            if self._beacon:
                self._beacon()
        return self.state

    # --- the thread --------------------------------------------------------------------------
    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("already started")
        self._thread = threading.Thread(target=self._run, name=f"lease-keeper-{self.attempt}", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            if self.state.is_lost:
                return
            self.tick()
            # the interval, jittered by up to 10 % so many workers do not heartbeat in lock-step
            if self._stop.wait(self._interval * (0.9 + 0.1 * self._rng.random())):
                return

    @property
    def thread(self) -> threading.Thread | None:
        """The heartbeat thread once started. It can outlive stop()'s bounded join (a heartbeat blocked in the database
        for up to connect + statement timeout), so whoever disposes the keeper's engine must check it has ended."""
        return self._thread

    def stop(self, timeout: float = 5.0) -> bool:
        """Stop and join the thread (bounded). True if it ended; False if it is still finishing a heartbeat."""
        self._stop.set()
        t = self._thread
        if t is not None:
            t.join(timeout)
            return not t.is_alive()
        return True
