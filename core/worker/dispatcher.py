"""core/worker/dispatcher.py: announce queued jobs that need announcing (D1, Q1 recovery and retry release; W15, W17, W18).

Navigation:
  Dispatcher.run_once   one bounded cycle: pick, mark (compare-and-set), publish, one job at a time
  Dispatcher.next_delay when to run again: the interval (jittered), backed off while Kafka or Postgres is failing
  DispatchReport       what a cycle did and why it stopped

A cycle is bounded by `dispatch_batch` jobs AND `dispatch_cycle_budget_seconds`, and a circuit opens after two
consecutive failed publishes. So its worst-case duration is about budget + one publish timeout + one database
operation, never batch x publish timeout. Marking and publishing alternate per job, so an aborted cycle leaves no job
marked but never attempted. A publish that fails keeps its mark (delivery is unconfirmed; the job is announced again
after its republish interval). An unconfirmed MARK commit is followed by a publish anyway: at-least-once is the safe
side, a duplicate message is harmless. A deadlock or other retryable database error counts as a lost round.
Never touches Kafka inside a Postgres transaction. Logs ids and counts only.
"""
import logging
import random
import threading
import time
from dataclasses import dataclass

from core.db.session import session_scope
from core.services.announcement import announce_next
from core.worker.reconcile import is_infrastructure_error, is_retryable_definite

log = logging.getLogger("statloom.worker.dispatcher")

CIRCUIT_FAILURES = 2
MAX_BACKOFF_SECONDS = 60.0


@dataclass(frozen=True)
class DispatchReport:
    announced: int = 0
    publish_failed: int = 0
    stopped_by: str = "idle"       # idle | batch | budget | circuit | stop | db_error


class Dispatcher:
    def __init__(self, factory, publisher, settings, *, clock=time.monotonic, rng: random.Random | None = None,
                 beacon=None, stop_event: threading.Event | None = None) -> None:
        self._factory, self._publisher, self._s = factory, publisher, settings
        self._clock, self._rng = clock, rng or random.Random()
        self._beacon = beacon or (lambda: None)
        self._stop = stop_event or threading.Event()
        self._bad_cycles = 0                       # consecutive cycles that ended in a circuit or a database error

    def run_once(self) -> DispatchReport:
        s = self._s
        start = self._clock()
        announced = failed = streak = 0
        stopped = "idle"
        while True:
            if self._stop.is_set():
                stopped = "stop"
                break
            if announced + failed >= s.dispatch_batch:
                stopped = "batch"
                break
            if self._clock() - start >= s.dispatch_cycle_budget_seconds:
                stopped = "budget"
                break
            self._beacon()
            job_id = None
            try:
                with session_scope(self._factory) as sess:
                    job_id = announce_next(sess, first_grace=s.first_announce_grace_seconds,
                                           republish_after=s.republish_after_seconds,
                                           republish_cap=s.republish_cap_seconds, progress=self._beacon)
            except Exception as e:  # noqa: BLE001
                if job_id is None:
                    if not (is_infrastructure_error(e) or is_retryable_definite(e)):
                        raise
                    log.warning("dispatch_db_error", extra={"reason": type(e).__name__.lower()[:60]})
                    stopped = "db_error"
                    break
                # the mark's commit is unconfirmed (B20): publish anyway; a duplicate message is harmless
                log.warning("outcome_unconfirmed", extra={"reason": type(e).__name__.lower()[:60]})
            if job_id is None:
                break                                              # nothing needs announcing
            self._beacon()
            try:
                self._publisher.publish(str(job_id))
            except Exception as e:  # noqa: BLE001  PublishFailed, or anything the publisher raises: delivery unconfirmed
                failed += 1
                streak += 1
                log.warning("publish_unconfirmed", extra={"job_id": str(job_id), "reason": type(e).__name__.lower()[:60]})
                if streak >= CIRCUIT_FAILURES:
                    stopped = "circuit"
                    break
            else:
                announced += 1
                streak = 0
                log.info("job_announced", extra={"job_id": str(job_id)})
            self._beacon()
        self._bad_cycles = self._bad_cycles + 1 if stopped in ("circuit", "db_error") else 0
        return DispatchReport(announced, failed, stopped)

    def next_delay(self) -> float:
        """Seconds until the next cycle: the interval, or a capped exponential back-off while cycles keep failing;
        jittered by +-20 % so workers do not run in lock-step."""
        base = self._s.dispatch_interval_seconds
        d = min(MAX_BACKOFF_SECONDS, base * 2 ** min(self._bad_cycles, 10)) if self._bad_cycles else base
        return d * (0.8 + 0.4 * self._rng.random())
