"""core/worker/recovery.py: recover jobs whose lease expired (D3; W6, W16, W17).

Navigation:
  Recovery.run_once   one bounded pass: (1) fail every expired job already at its cap (no slot needed), (2) reclaim-and-run
                      AT MOST ONE other expired job
  Recovery.quiesce    shutdown: wait until no reclaim is in flight (new work is refused once `stop_event` is set)
  Recovery.next_delay the interval (jittered), backed off (to at most 4x) while Postgres is failing
  RecoveryReport      what a pass did

Postgres only: recovery never calls Kafka, so a Kafka outage cannot starve it. `reclaim_expired` makes the reclaimer
the new owner, so a reclaimed job must be RUN by the reclaimer: that needs the work slot. Jobs already at their attempt
cap are found by their OWN query and failed before anything else, with no slot (finding A7: they cannot wait behind a
batch of reclaimable jobs, so a worker-killing poison job ends whatever the saturation). Concurrent recovery is safe
because every action is a compare-and-set. An unconfirmed reclaim is reconciled, never assumed to have failed.

Shutdown (finding A4): once `stop_event` is set, recovery takes no new work. A reclaim that is already in flight finishes
under `_gate`; if shutdown began meanwhile, the reclaimed attempt is NOT handed to the executor but passed to
`release(attempt)` (a fenced fail-and-requeue), so it is never stranded behind a lease nobody renews. The runtime calls
quiesce() before it shuts the session factories down. `runner(attempt, slot_release)` takes over the slot otherwise.
Logs ids and counts only. No fixed recovery latency is claimed.
"""
import logging
import random
import threading
import time
from dataclasses import dataclass

from core.db.session import session_scope
from core.services.job_state import find_expired, find_expired_at_cap, reclaim_expired
from core.worker.pipeline import Attempt
from core.worker.reconcile import (ClaimKind, claim_reconciled, is_infrastructure_error, is_retryable_definite,
                                   observe_job)
from core.worker.slot import WorkSlot

log = logging.getLogger("statloom.worker.recovery")

SLOT_OWNER = "recovery"
MAX_BACKOFF_FACTOR = 4


@dataclass(frozen=True)
class RecoveryReport:
    expired_seen: int = 0
    failed_at_cap: int = 0
    reclaimed: int = 0
    declined_busy: int = 0
    stopped_by: str = "done"       # done | budget | stop | db_error
    released_at_shutdown: int = 0


class Recovery:
    def __init__(self, factory, slot: WorkSlot, settings, worker: str, runner, *, clock=time.monotonic,
                 sleep=time.sleep, rng: random.Random | None = None, beacon=None,
                 stop_event: threading.Event | None = None, release=None) -> None:
        self._factory, self._slot, self._s, self._worker, self._runner = factory, slot, settings, worker, runner
        self._clock, self._sleep, self._rng = clock, sleep, rng or random.Random()
        self._beacon = beacon or (lambda: None)
        self._stop = stop_event or threading.Event()
        self._release = release
        self._gate = threading.Lock()                 # held from "take the slot" until the attempt is handed over
        self._bad = 0

    def quiesce(self, timeout: float) -> bool:
        """Wait (bounded) until no reclaim is in flight. With `stop_event` set, no new one can start afterwards."""
        if self._gate.acquire(timeout=max(0.0, timeout)):
            self._gate.release()
            return True
        return False

    def run_once(self) -> RecoveryReport:
        s = self._s
        start = self._clock()
        seen = capped = reclaimed = busy = released = 0
        stopped = "done"
        try:
            # (1) jobs at their cap: failed with no slot, before anything else
            self._beacon()
            with session_scope(self._factory) as sess:
                at_cap = find_expired_at_cap(sess, s.recovery_batch)
            for jid in at_cap:
                if self._stop.is_set():
                    break
                self._beacon()
                with session_scope(self._factory) as sess:
                    job = reclaim_expired(sess, jid, self._worker, s.lease_seconds)
                if job is not None and job.status == "failed":
                    capped += 1
                    log.info("lease_reclaimed", extra={"job_id": str(jid), "outcome": "max_attempts_exceeded"})
            # (2) at most one reclaim-and-run
            self._beacon()
            with session_scope(self._factory) as sess:
                ids = find_expired(sess, s.recovery_batch)
            seen = len(ids) + len(at_cap)
            for jid in ids:
                if self._stop.is_set():
                    stopped = "stop"
                    break
                if self._clock() - start >= s.recovery_cycle_budget_seconds:
                    stopped = "budget"
                    break
                self._beacon()
                obs = observe_job(self._factory, jid)
                if obs is None or obs.status != "running" or not obs.lease_expired:
                    continue                                              # recovered meanwhile (or the owner is back)
                if obs.attempt_count >= obs.max_attempts:                 # reached the cap since step (1)
                    with session_scope(self._factory) as sess:
                        job = reclaim_expired(sess, jid, self._worker, s.lease_seconds)
                    if job is not None and job.status == "failed":
                        capped += 1
                    continue
                outcome = self._reclaim_one(jid, obs)
                if outcome == "busy":
                    busy += 1
                    continue
                if outcome == "capped":
                    capped += 1
                    continue
                if outcome == "reclaimed":
                    reclaimed += 1
                    break                                                 # one reclaim-and-run per pass
                if outcome == "released":
                    released += 1
                    break
                if outcome == "stop":
                    stopped = "stop"
                    break
        except Exception as e:  # noqa: BLE001
            if not (is_infrastructure_error(e) or is_retryable_definite(e)):
                raise
            log.warning("recovery_db_error", extra={"reason": type(e).__name__.lower()[:60]})
            stopped = "db_error"
        self._bad = self._bad + 1 if stopped == "db_error" else 0
        return RecoveryReport(seen, capped, reclaimed, busy, stopped, released)

    def _reclaim_one(self, jid, obs) -> str:
        s = self._s
        with self._gate:
            if self._stop.is_set():
                return "stop"
            if not self._slot.try_acquire(SLOT_OWNER):
                return "busy"
            handed_over = False
            try:
                res = claim_reconciled(self._factory, jid, self._worker, s.lease_seconds,
                                       budget_seconds=s.reconcile_budget_seconds, clock=self._clock, sleep=self._sleep,
                                       claim_fn=reclaim_expired, reclaim=True, stop=self._stop, progress=self._beacon)
                if res.kind is ClaimKind.CLAIMED and res.job_status == "failed":
                    return "capped"                                       # lost the race to the cap: failed, nothing to run
                if res.kind not in (ClaimKind.CLAIMED, ClaimKind.ADOPTED):
                    return "none"
                att = Attempt(jid, self._worker, res.attempt, obs.max_attempts, res.first_sent_at)
                if self._stop.is_set() and self._release is not None:
                    # shutdown began while the reclaim was in flight: hand the job back instead of running it
                    log.info("shutdown_release", extra={"job_id": str(jid), "worker": self._worker, "attempt": res.attempt,
                                                        "reason": "recovery_in_flight"})
                    self._release(att)
                    return "released"
                log.info("lease_reclaimed", extra={"job_id": str(jid), "worker": self._worker,
                                                   "attempt": res.attempt, "outcome": res.kind.value})
                done = threading.Event()

                def release_slot(done=done):                          # idempotent: the runner calls it once
                    if not done.is_set():
                        done.set()
                        self._slot.release(SLOT_OWNER)
                handed_over = True
                try:
                    self._runner(att, release_slot)
                except BaseException:
                    release_slot()                                    # the runner failed before it could
                    raise
                return "reclaimed"
            finally:
                if not handed_over:
                    self._slot.release(SLOT_OWNER)

    def next_delay(self) -> float:
        base = self._s.recovery_interval_seconds
        d = base * min(MAX_BACKOFF_FACTOR, 2 ** self._bad) if self._bad else base
        return d * (0.8 + 0.4 * self._rng.random())
