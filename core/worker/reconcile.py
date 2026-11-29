"""core/worker/reconcile.py: what to do when a Postgres write may or may not have committed (D16, W31).

Navigation:
  ShuttingDown          raised by a session factory once shutdown has begun (nothing was sent)
  is_unknown_outcome    is this exception "the commit may or may not have happened"?
  is_retryable_definite the server rolled the transaction back with an error that may pass if tried again
  is_infrastructure_error  Statloom's OWN database (or its connection pool, or shutdown) failed: never a job failure
  JobObservation        a job's durable state, read through a NEW connection (lease/availability on the DB clock)
  observe_job           read it
  Resolution            what the observation says about OUR attempt
  classify_after_write  STILL_OURS (the write did not apply) or an OVER state (it applied, or was superseded)
  run_outcome           run an outcome write; on an unknown or retryable result, reconcile and re-offer or stop
  claim_reconciled      claim a job; on an unknown or zero-row result, adopt a claim that is ours (if its lease is valid)

A connection error during or after COMMIT is NOT proof of rollback: the server may have committed (and may even commit
after the client has reconnected). So the worker never guesses. It reads the job and decides from the fence (worker id,
attempt), which is unique to this process life:
  * running, claimed_by = us, attempt = ours  -> the write did NOT apply and we still own the attempt: offer it again.
    Every outcome write is a compare-and-set on that fence, so offering it again can apply at most once.
  * anything else -> the attempt is over (our write committed, or someone superseded us): stop, write nothing more.
One classification of Statloom infrastructure failures is shared by the claim path, reconciliation, and the pipeline
(review finding A2): any DBAPI error, a connection-pool timeout, or ShuttingDown. Such a failure is a reason to hold and
retry, never a reason to fail a job or to acknowledge a message.
Long loops call `progress()` before every database operation and around every back-off sleep (liveness, finding A3)
and the claim loop stops early when `stop` is set (shutdown, finding A3). An ADOPTED claim's deadline seed is derived
from the database's own remaining lease (finding A5): the local deadline can only be earlier than the database's, never
later. Never logs exception text.
"""
import logging
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Callable

import sqlalchemy.exc as sa_exc
from sqlalchemy import text

from core.db.session import session_scope
from core.services.errors import StaleClaim
from core.services.job_state import claim

log = logging.getLogger("statloom.worker.reconcile")

_ADMIN_SHUTDOWN = {"57P01", "57P02", "57P03"}     # server went away mid-statement: the outcome is unknown
BACKOFF_CAP_SECONDS = 5.0                          # the longest single back-off sleep in a reconciliation loop


class ShuttingDown(Exception):
    """Raised by a session factory once shutdown has begun: nothing was sent to the database."""


def is_unknown_outcome(exc: BaseException) -> bool:
    """True when `exc` means the write's fate is unknown (a lost connection), False when the server answered
    (a constraint, a deadlock abort, a cancelled statement: the transaction is definitely rolled back)."""
    orig = exc.orig if isinstance(exc, sa_exc.DBAPIError) else exc
    if isinstance(exc, sa_exc.DBAPIError) and exc.connection_invalidated:
        return True
    state = getattr(orig, "sqlstate", None)
    if state is not None:
        return state.startswith("08") or state in _ADMIN_SHUTDOWN
    if isinstance(exc, (sa_exc.OperationalError, sa_exc.InterfaceError)):
        return True
    # a driver error that reached us unwrapped (no server SQLSTATE means the failure was on the client side)
    return type(orig).__name__ in ("OperationalError", "InterfaceError") or isinstance(
        orig, (ConnectionError, TimeoutError, EOFError))


_RETRYABLE = {"40001", "40P01", "55P03", "57014"}    # serialization, deadlock, lock timeout, statement timeout


def is_retryable_definite(exc: BaseException) -> bool:
    """The server answered with an error that rolled the transaction back and may pass if tried again: the write
    did NOT apply. (A late-committing old backend makes a re-offer wait on its row lock; the wait times out
    with 57014 or 55P03, and the right response is to try again within the budget.)"""
    orig = exc.orig if isinstance(exc, sa_exc.DBAPIError) else exc
    return getattr(orig, "sqlstate", None) in _RETRYABLE


# SQLSTATE classes that mean "Statloom's database is unavailable or refusing service", not "this statement is wrong":
# 08 connection exception, 28 invalid authorization (e.g. a rotated password), 3D invalid catalog (database missing),
# 53 insufficient resources (53300 too_many_connections, disk full), 57 operator intervention (shutdown, cancel),
# 58 system error. A constraint violation (23) or a programming error (42) is NOT infrastructure: it propagates.
_INFRA_CLASSES = ("08", "28", "3D", "53", "57", "58")


def is_infrastructure_error(exc: BaseException) -> bool:
    """Statloom's own database, its connection pool, or shutdown failed (as opposed to the job, or a bug). A definite
    error of this kind (e.g. 53300 too_many_connections, 28P01, a pool timeout, ShuttingDown) applied nothing."""
    if isinstance(exc, (sa_exc.TimeoutError, ShuttingDown)) or is_unknown_outcome(exc):
        return True
    orig = exc.orig if isinstance(exc, sa_exc.DBAPIError) else exc
    state = getattr(orig, "sqlstate", None)
    return isinstance(state, str) and state[:2] in _INFRA_CLASSES


@dataclass(frozen=True)
class JobObservation:
    status: str
    claimed_by: str | None
    attempt_count: int
    max_attempts: int
    lease_expired: bool | None      # on the DATABASE clock; None when not running
    available: bool                 # available_at <= now() on the database clock
    has_result: bool
    available_at: datetime | None = None
    lease_remaining_seconds: float | None = None    # lease_expires_at - now() on the DATABASE clock; None when not running


_OBSERVE = text(
    "SELECT status, claimed_by, attempt_count, max_attempts, "
    "CASE WHEN status = 'running' THEN lease_expires_at < now() END AS lease_expired, "
    "available_at <= now() AS available, available_at, "
    "EXISTS (SELECT 1 FROM result r WHERE r.job_id = job.id) AS has_result, "
    "CASE WHEN status = 'running' THEN extract(epoch FROM lease_expires_at - now()) END AS lease_remaining "
    "FROM job WHERE id = :id")


def observe_job(factory, job_id: uuid.UUID) -> JobObservation | None:
    """Read the job's durable state through a fresh session. None if there is no such job."""
    with session_scope(factory) as s:
        r = s.execute(_OBSERVE, {"id": job_id}).first()
    if r is None:
        return None
    return JobObservation(r.status, r.claimed_by, r.attempt_count, r.max_attempts, r.lease_expired, r.available,
                          r.has_result, r.available_at,
                          None if r.lease_remaining is None else float(r.lease_remaining))


class Resolution(Enum):
    STILL_OURS = "still_ours"                 # running under our fence: the write did not apply
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    RETRY_SCHEDULED = "retry_scheduled"       # queued with our attempt count: a fail-and-requeue applied
    SUPERSEDED = "superseded"                 # someone else owns or has re-run it
    GONE = "gone"                             # no such job

    @property
    def is_over(self) -> bool:
        return self is not Resolution.STILL_OURS


def classify_after_write(obs: JobObservation | None, worker: str, attempt: int) -> Resolution:
    if obs is None:
        return Resolution.GONE
    if obs.status == "running" and obs.claimed_by == worker and obs.attempt_count == attempt:
        return Resolution.STILL_OURS
    if obs.status == "succeeded":
        return Resolution.SUCCEEDED
    if obs.status == "failed":
        return Resolution.FAILED
    if obs.status == "queued" and obs.attempt_count == attempt:
        return Resolution.RETRY_SCHEDULED
    return Resolution.SUPERSEDED


class Kind(Enum):
    APPLIED = "applied"            # the write returned normally: confirmed
    REFUSED = "refused"            # StaleClaim with nothing unknown before it: not ours; nothing was written
    OVER = "over"                  # after an unknown result: the attempt is over (see .resolution)
    UNRESOLVED = "unresolved"      # could not establish the outcome within the budget: do NOT acknowledge


@dataclass(frozen=True)
class OutcomeResult:
    kind: Kind
    resolution: Resolution | None = None
    value: Any = None
    unknowns: int = 0              # how many writes were unconfirmed along the way


def _backoff(n: int) -> float:
    return min(0.25 * 2 ** n, BACKOFF_CAP_SECONDS)


def _noop() -> None:
    return None


def _nap(seconds: float, sleep, stop: threading.Event | None, progress) -> None:
    """A back-off sleep through the injected `sleep` (so tests' clocks advance), in slices of at most 0.2 s so a
    shutdown request is noticed promptly; progress is stamped around it."""
    progress()
    remaining = seconds
    while remaining > 0 and not (stop is not None and stop.is_set()):
        chunk = min(0.2, remaining)
        sleep(chunk)
        remaining -= chunk
    progress()


def run_outcome(write: Callable[[], Any], observe: Callable[[], JobObservation | None], worker: str, attempt: int, *,
                budget_seconds: float, clock=time.monotonic, sleep=time.sleep, max_reoffers: int = 5,
                progress: Callable[[], None] | None = None) -> OutcomeResult:
    """Run `write` (one transaction on the (worker, attempt) fence). If its result is unknown, reconcile.

    `write` returns a value on success; raises StaleClaim when the fence refuses (zero rows). An infrastructure failure
    that applied nothing (a definite database or pool error) is treated like a retryable rollback: look, then try again
    within the budget. Any other exception propagates (the transaction definitely rolled back)."""
    progress = progress or _noop
    unknowns = 0
    reoffers = 0
    end = clock() + budget_seconds
    while True:
        progress()
        try:
            return OutcomeResult(Kind.APPLIED, value=write(), unknowns=unknowns)
        except StaleClaim:
            if unknowns == 0:
                return OutcomeResult(Kind.REFUSED)
            resolution = _observe_until(observe, worker, attempt, end, clock, sleep, progress)
            return OutcomeResult(Kind.OVER if resolution else Kind.UNRESOLVED, resolution, unknowns=unknowns)
        except Exception as e:  # noqa: BLE001
            if is_unknown_outcome(e):
                unknowns += 1
                log.warning("outcome_unconfirmed", extra={"worker": worker, "attempt": attempt,
                                                           "reason": type(e).__name__.lower()[:60]})
            elif is_retryable_definite(e) or is_infrastructure_error(e):
                # rolled back, or never sent: not applied; still ours unless the state says otherwise
                log.info("outcome_retry", extra={"worker": worker, "attempt": attempt,
                                                  "reason": type(e).__name__.lower()[:60]})
            else:
                raise
        resolution = _observe_until(observe, worker, attempt, end, clock, sleep, progress)
        if resolution is None:
            return OutcomeResult(Kind.UNRESOLVED, unknowns=unknowns)
        log.info("outcome_reconciled", extra={"worker": worker, "attempt": attempt, "outcome": resolution.value})
        if resolution.is_over:
            return OutcomeResult(Kind.OVER, resolution, unknowns=unknowns)
        reoffers += 1
        if reoffers > max_reoffers or clock() >= end:
            return OutcomeResult(Kind.UNRESOLVED, resolution, unknowns=unknowns)


def _observe_until(observe, worker, attempt, end, clock, sleep, progress=_noop) -> Resolution | None:
    """Read the job until a read succeeds or the budget ends (None)."""
    n = 0
    while True:
        progress()
        try:
            return classify_after_write(observe(), worker, attempt)
        except Exception as e:  # noqa: BLE001
            if not (is_retryable_definite(e) or is_infrastructure_error(e)):
                raise
        if clock() >= end:
            return None
        _nap(min(_backoff(n), max(0.0, end - clock())), sleep, None, progress)
        n += 1


class ClaimKind(Enum):
    CLAIMED = "claimed"            # the claim returned: attempt is job.attempt_count
    ADOPTED = "adopted"            # the claim's result was lost but the row shows it is ours, with a VALID lease
    NOT_CLAIMABLE = "not_claimable"  # zero rows and not ours (or ours but expired): the caller decides from `obs`
    UNRESOLVED = "unresolved"      # could not read the state (or shutdown began): hold the message, do NOT acknowledge


@dataclass(frozen=True)
class ClaimResult:
    kind: ClaimKind
    attempt: int | None = None
    obs: JobObservation | None = None
    first_sent_at: float | None = None   # the DEADLINE SEED: a monotonic time t with t + lease <= the database's lease end
    job_status: str | None = None        # CLAIMED only: "running", or "failed" when a reclaim found the job at its cap
    max_attempts: int | None = None      # CLAIMED or ADOPTED: the job's pinned cap (the retry decision needs it)


def claim_reconciled(factory, job_id: uuid.UUID, worker: str, lease_seconds: float, *, budget_seconds: float,
                     clock=time.monotonic, sleep=time.sleep, claim_fn=claim, observe=None,
                     max_sends: int = 3, reclaim: bool = False, stop: threading.Event | None = None,
                     progress: Callable[[], None] | None = None) -> ClaimResult:
    """Claim (or, with reclaim=True, reclaim an expired lease), surviving a lost acknowledgement and outages.

    `claimed_by = worker` can only come from our own claim (the id is unique to this process life). Such a row is
    adopted only while its lease is VALID, and the deadline seed is then derived from the database's remaining lease
    measured from just before the observation was sent, so the local deadline is never later than the database's.
    An expired lease of ours is not adopted: with reclaim=True it is reclaimed (a new attempt); otherwise NOT_CLAIMABLE
    is returned with the observation and the caller reclaims it. A definite infrastructure failure applied nothing; it
    is retried within the budget like a lost connection. `stop` ends the loop early with UNRESOLVED."""
    observe = observe or (lambda: observe_job(factory, job_id))
    progress = progress or _noop
    end = clock() + budget_seconds
    first_sent = None
    sends = 0

    def stopping() -> bool:
        return stop is not None and stop.is_set()
    while True:
        if stopping():
            return ClaimResult(ClaimKind.UNRESOLVED, first_sent_at=first_sent)
        progress()
        sent = clock()
        first_sent = sent if first_sent is None else first_sent
        sends += 1
        try:
            with session_scope(factory) as s:
                job = claim_fn(s, job_id, worker, lease_seconds)
            if job is not None:
                return ClaimResult(ClaimKind.CLAIMED, job.attempt_count, None, first_sent, job.status, job.max_attempts)
        except Exception as e:  # noqa: BLE001
            if is_unknown_outcome(e):
                log.warning("outcome_unconfirmed", extra={"worker": worker, "reason": type(e).__name__.lower()[:60]})
            elif not (is_retryable_definite(e) or is_infrastructure_error(e)):
                raise
        # zero rows, unknown, a retryable rollback, or an infrastructure failure: read the truth
        n = 0
        while True:
            if stopping():
                return ClaimResult(ClaimKind.UNRESOLVED, first_sent_at=first_sent)
            progress()
            obs_sent = clock()
            try:
                obs = observe()
                break
            except Exception as e:  # noqa: BLE001
                if not (is_retryable_definite(e) or is_infrastructure_error(e)):
                    raise
                if clock() >= end:
                    return ClaimResult(ClaimKind.UNRESOLVED, first_sent_at=first_sent)
                _nap(min(_backoff(n), max(0.0, end - clock())), sleep, stop, progress)
                n += 1
        ours = obs is not None and obs.status == "running" and obs.claimed_by == worker
        if ours and not obs.lease_expired and obs.lease_remaining_seconds is not None:
            seed = min(first_sent, obs_sent + obs.lease_remaining_seconds - lease_seconds)
            log.info("outcome_reconciled", extra={"worker": worker, "attempt": obs.attempt_count, "outcome": "adopted"})
            return ClaimResult(ClaimKind.ADOPTED, obs.attempt_count, obs, seed, "running", obs.max_attempts)
        if obs is not None and obs.attempt_count < obs.max_attempts and sends < max_sends and clock() < end and (
                (obs.status == "running" and obs.lease_expired) if reclaim else (obs.status == "queued" and obs.available)):
            continue                                   # not applied (or ours but expired) and still claimable: send again
        return ClaimResult(ClaimKind.NOT_CLAIMABLE, None, obs, first_sent)
