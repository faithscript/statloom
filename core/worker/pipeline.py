"""core/worker/pipeline.py: run ONE claimed attempt from load to outcome (D3, D8, D9, D16; W1 to W9, W19, W26, W31).

Navigation:
  StepHooks       named boundaries (test injection, D14); a no-op by default
  Attempt         what the caller learned from the claim: job, worker, attempt, the claim's send time, the guard
  PipelineDeps    sessions, settings, clock, hooks, connector factory (everything injectable)
  AttemptResult   what happened, and whether the message may be acknowledged
  run_attempt     S1 start keeper, S2 load, S3 render, S4 query, S5 compute, S6 outcome, S7 stop keeper

Rules applied here:
  * No Statloom transaction is open while user work runs (W5): load, heartbeat, and outcome are separate short
    transactions; the query and the engine run with none open.
  * Local lease state gates STARTING work: S4 needs ALIVE (it waits out SUSPECT until ALIVE or lost); a LOST attempt
    starts nothing. The database fence alone gates WRITING: a finished result may be offered once even in
    LOST_DEADLINE (approved); LOST_FENCED (a StaleClaim was seen) writes nothing at all (W2).
  * Exactly one outcome per attempt (AttemptGuard, W26). If the shutdown path won it, this attempt writes nothing.
  * A Statloom database error while loading is NOT a job failure: the attempt is abandoned and the lease expires.
    A write whose result is unknown is reconciled (D16), never assumed rolled back.
  * Failures are classified once, at the source (retry.classify); only transient ones retry; a retry is scheduled in
    the same transaction as the failure.
Never logs exception text, SQL, parameters, or the secret.
"""
import logging
import random
import threading
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable

from core.connectors import create_connector
from core.db.session import session_scope
from core.engines import run_engine, to_json
from core.metrics import check_columns, render
from core.services.connections import load_connection_spec
from core.services.engine_registry import load_pinned
from core.services.job_state import get_job
from core.services.metric_registry import load_renderable
from core.worker.guard import AttemptGuard
from core.worker.lease import LeaseKeeper, LeaseState
from core.worker.outcomes import write_complete, write_fail, write_release
from core.worker.reconcile import (Kind, OutcomeResult, Resolution, ShuttingDown, is_infrastructure_error,  # noqa: F401
                                   is_retryable_definite, observe_job, run_outcome)
from core.worker.retry import Failure, Retry, classify, decide

log = logging.getLogger("statloom.worker.pipeline")


class StepHooks:
    """Test injection (D14): `at(step, attempt)` is called at each named boundary. Production passes this no-op."""
    STEPS = ("after_claim", "after_load", "after_render", "before_query", "after_query", "after_compute",
             "before_outcome", "after_outcome")

    def at(self, step: str, attempt: "Attempt") -> None:
        return None


@dataclass
class Attempt:
    job_id: uuid.UUID
    worker: str
    attempt: int
    max_attempts: int
    claim_sent_at: float                          # monotonic, taken BEFORE the claim request was sent
    guard: AttemptGuard = field(default_factory=AttemptGuard)
    keeper: LeaseKeeper | None = None
    ref: Any = None                               # opaque to the pipeline (the consumer's message coordinates)


@dataclass
class PipelineDeps:
    factory: Any                                  # Statloom sessions: load, observe
    keeper_factory: Any                           # Statloom sessions for the keeper (its own small engine in production)
    settings: Any                                 # WorkerSettings
    outcome_factory: Any = None                   # sessions for outcome writes (default: factory)
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    rng: random.Random | None = None
    hooks: StepHooks = field(default_factory=StepHooks)
    connector_factory: Callable = create_connector
    stop_event: threading.Event | None = None     # set when shutdown begins
    start_keeper: bool = True                     # tests that drive tick() by hand pass False
    beacon: Callable[[], None] | None = None      # the keeper's progress beacon
    track_thread: Callable[[threading.Thread], None] | None = None   # told about every keeper thread (pre-disposal check)


class Result(Enum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"                             # terminal failure recorded
    RETRY_SCHEDULED = "retry_scheduled"
    RELEASED = "released"                         # lost the lease locally; handed the job back (fail + requeue(0))
    ABANDONED_FENCED = "abandoned_fenced"         # StaleClaim seen: not ours; nothing written
    ABANDONED = "abandoned"                       # could not use Statloom's database: nothing written; the lease expires
    REFUSED = "refused"                           # the fence refused our one offer (zero rows): stored nothing
    SUPERSEDED = "superseded"                     # after an unknown result the job turned out to be over or someone else's
    SHUTDOWN_RELEASED = "shutdown_released"       # the shutdown path won the guard: this executor writes nothing
    UNRESOLVED = "unresolved"                     # the outcome could not be established: do NOT acknowledge


# Results for which the Kafka message's disposition is durable and known (W11). SHUTDOWN_RELEASED, RELEASED,
# ABANDONED and UNRESOLVED are deliberately NOT acknowledged: the message stays, so it is redelivered and the
# claim decides, without depending on the dispatcher to repair a missing message.
_ACK = {Result.SUCCEEDED, Result.FAILED, Result.RETRY_SCHEDULED, Result.ABANDONED_FENCED, Result.REFUSED,
        Result.SUPERSEDED}


@dataclass(frozen=True)
class AttemptResult:
    result: Result
    failure_code: str | None = None
    resolution: Resolution | None = None
    unknown_outcomes: int = 0
    duration_ms: int = 0

    @property
    def ack(self) -> bool:
        return self.result in _ACK


def _is_infra(exc: BaseException) -> bool:
    """Statloom's own database, its connection pool, or shutdown was the problem, not the job (one shared
    classification with the claim path and reconciliation: review findings A2 and B3)."""
    return is_infrastructure_error(exc) or is_retryable_definite(exc)


def _wait_alive(keeper: LeaseKeeper, deps: PipelineDeps) -> LeaseState:
    """SUSPECT: do not START the user query yet. Wait for ALIVE or a loss (the keeper's clock settles it)."""
    while True:
        st = keeper.state
        if st is not LeaseState.SUSPECT:
            return st
        if deps.stop_event is not None and deps.stop_event.is_set():
            return st
        deps.sleep(0.05)


def run_attempt(att: Attempt, deps: PipelineDeps) -> AttemptResult:
    started = deps.clock()
    s = deps.settings
    keeper = LeaseKeeper(att.job_id, att.worker, att.attempt, s.lease_seconds, s.heartbeat_seconds, deps.keeper_factory,
                         att.guard, claim_sent_at=att.claim_sent_at, clock=deps.clock, beacon=deps.beacon)
    att.keeper = keeper
    if deps.start_keeper:
        keeper.start()
        if deps.track_thread is not None:                     # the keeper may outlive this attempt (bounded join below)
            deps.track_thread(keeper.thread)
    try:
        out = _run(att, deps, keeper)
    except ShuttingDown:
        out = AttemptResult(Result.ABANDONED)
    except Exception as e:  # noqa: BLE001  an unexpected error outside the job's own steps (a hook, a definite write error)
        log.error("attempt_error", extra={"job_id": str(att.job_id), "worker": att.worker, "attempt": att.attempt,
                                          "reason": type(e).__name__.lower()[:60]})
        out = AttemptResult(Result.ABANDONED)                  # nothing was written (or it is the lease's to resolve)
    finally:
        keeper.stop()                                         # joined only AFTER the guard is DONE (finish() ran in _offer)
    out = AttemptResult(out.result, out.failure_code, out.resolution, out.unknown_outcomes,
                        int((deps.clock() - started) * 1000))
    extra = {"job_id": str(att.job_id), "worker": att.worker, "attempt": att.attempt, "outcome": out.result.value,
             "duration_ms": out.duration_ms}
    if out.failure_code:
        extra["failure_code"] = out.failure_code
    log.info("attempt_finished", extra=extra)
    return out


def _checkpoint(att: Attempt, deps: PipelineDeps, keeper: LeaseKeeper, *, need_alive: bool = False) -> AttemptResult | None:
    """Before starting a step: may it start? None means go on. Otherwise the attempt ends here."""
    st = keeper.state
    if st is LeaseState.SUSPECT and need_alive:
        st = _wait_alive(keeper, deps)
    if st is LeaseState.LOST_FENCED:
        return AttemptResult(Result.ABANDONED_FENCED)         # not ours: write nothing at all (W2)
    if st is LeaseState.LOST_DEADLINE:
        return _abandon_release(att, deps)                    # no result in hand: hand the job back, once
    return None


def _outcome_factory(deps: PipelineDeps):
    return deps.outcome_factory or deps.factory


def _observe(att: Attempt, deps: PipelineDeps):
    return lambda: observe_job(deps.factory, att.job_id)


def _run_write(att: Attempt, deps: PipelineDeps, write) -> OutcomeResult:
    return run_outcome(write, _observe(att, deps), att.worker, att.attempt,
                       budget_seconds=deps.settings.reconcile_budget_seconds, clock=deps.clock, sleep=deps.sleep)


def _abandon_release(att: Attempt, deps: PipelineDeps) -> AttemptResult:
    if not att.guard.begin_outcome("abandon"):
        return AttemptResult(Result.SHUTDOWN_RELEASED)        # the shutdown path already owns the outcome
    try:
        res = _run_write(att, deps, lambda: write_release(_outcome_factory(deps), att.job_id, att.worker, att.attempt,
                                                          "lease_lost"))
    finally:
        att.guard.finish()
    if res.kind is Kind.APPLIED:
        return AttemptResult(Result.RELEASED, "lease_lost", unknown_outcomes=res.unknowns)
    return _map_other(res)


def _map_other(res: OutcomeResult) -> AttemptResult:
    if res.kind is Kind.REFUSED:
        return AttemptResult(Result.REFUSED)
    if res.kind is Kind.UNRESOLVED:
        return AttemptResult(Result.UNRESOLVED, unknown_outcomes=res.unknowns)
    return AttemptResult(Result.SUPERSEDED, resolution=res.resolution, unknown_outcomes=res.unknowns)


def _offer(att: Attempt, deps: PipelineDeps, keeper: LeaseKeeper, kind: str, write, delay: float | None = None,
           failure: Failure | None = None) -> AttemptResult:
    """S6: the single outcome offer. Allowed in ALIVE, SUSPECT and LOST_DEADLINE; never after LOST_FENCED."""
    if keeper.state is LeaseState.LOST_FENCED:
        return AttemptResult(Result.ABANDONED_FENCED)
    if not att.guard.begin_outcome(kind):
        return AttemptResult(Result.SHUTDOWN_RELEASED)        # shutdown won: write nothing
    try:
        deps.hooks.at("before_outcome", att)
        res = _run_write(att, deps, write)
        deps.hooks.at("after_outcome", att)
    finally:
        att.guard.finish()
    if res.kind is Kind.APPLIED:
        if kind == "complete":
            return AttemptResult(Result.SUCCEEDED, unknown_outcomes=res.unknowns)
        queued = getattr(res.value, "status", None) == "queued"
        return AttemptResult(Result.RETRY_SCHEDULED if queued else Result.FAILED, failure.code if failure else None,
                             unknown_outcomes=res.unknowns)
    if res.kind is Kind.OVER:
        r = res.resolution
        if kind == "complete" and r is Resolution.SUCCEEDED:
            return AttemptResult(Result.SUCCEEDED, resolution=r, unknown_outcomes=res.unknowns)
        if kind == "fail" and r in (Resolution.RETRY_SCHEDULED, Resolution.FAILED):
            return AttemptResult(Result.RETRY_SCHEDULED if r is Resolution.RETRY_SCHEDULED else Result.FAILED,
                                 failure.code if failure else None, resolution=r, unknown_outcomes=res.unknowns)
    return _map_other(res)


def _fail(att: Attempt, deps: PipelineDeps, keeper: LeaseKeeper, exc: BaseException) -> AttemptResult:
    failure = classify(exc)
    s = deps.settings
    d = decide(failure, att.attempt, att.max_attempts, s.retry_base_seconds, s.retry_cap_seconds, deps.rng)
    delay = d.delay_seconds if isinstance(d, Retry) else None
    if delay is None and failure.transient:                    # a transient failure at the cap: say so
        failure = Failure(failure.code, f"{failure.message} (attempt {att.attempt} of {att.max_attempts})"[:500], True)
    return _offer(att, deps, keeper, "fail",
                  lambda: write_fail(_outcome_factory(deps), att.job_id, att.worker, att.attempt, failure, delay),
                  delay, failure)


def _run(att: Attempt, deps: PipelineDeps, keeper: LeaseKeeper) -> AttemptResult:
    s = deps.settings
    hooks = deps.hooks
    hooks.at("after_claim", att)

    # --- S2 load: one short read transaction (decrypts the secret) ---------------------------------
    if (end := _checkpoint(att, deps, keeper)) is not None:
        return end
    try:
        with session_scope(deps.factory) as sess:
            job = get_job(sess, att.job_id)
            renderable = load_renderable(sess, job.metric_version_id)
            engine, pinned = load_pinned(sess, job.engine_version_id)
            spec = load_connection_spec(sess, job.connection_id)
            parameters, engine_params, control = dict(job.parameters), dict(job.engine_params), job.control_variant
    except Exception as e:  # noqa: BLE001
        if _is_infra(e):
            return AttemptResult(Result.ABANDONED)             # Statloom's own database: not a job failure
        return _fail(att, deps, keeper, e)
    hooks.at("after_load", att)

    # --- S3 render (pure) ----------------------------------------------------------------------------
    try:
        if (end := _checkpoint(att, deps, keeper)) is not None:
            return end
        rendered = render(renderable.sql_template, renderable.specs, parameters)
        hooks.at("after_render", att)

        # --- S4 query: may START only when ALIVE; no Statloom transaction is open ----------------------
        if (end := _checkpoint(att, deps, keeper, need_alive=True)) is not None:
            return end
        hooks.at("before_query", att)
        with deps.connector_factory(spec) as connector:
            result = connector.run_query(rendered.sql, rendered.params, timeout_s=s.query_timeout_seconds,
                                         max_rows=s.max_rows)
        check_columns(result.columns)
        hooks.at("after_query", att)

        # --- S5 compute: pure, in-process; data already in hand ---------------------------------------
        if (end := _checkpoint(att, deps, keeper)) is not None:
            return end
        output = to_json(run_engine(engine, pinned, renderable.metric_type, result.columns, result.rows, control,
                                    engine_params))
        hooks.at("after_compute", att)
    except Exception as e:  # noqa: BLE001  a typed failure of the job (or an unexpected one: permanent, type only)
        if _is_infra(e):
            return AttemptResult(Result.ABANDONED)
        return _fail(att, deps, keeper, e)

    # --- S6 outcome: the one offer (the fence arbitrates; LOST_DEADLINE may still offer finished work) ----
    return _offer(att, deps, keeper, "complete",
                  lambda: write_complete(_outcome_factory(deps), att.job_id, att.worker, att.attempt, output))
