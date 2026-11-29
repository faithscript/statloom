"""Component 6, P4: one attempt end to end (real PostgreSQL, a real read-only user database, the reference engine).

Navigation:
  success             the stored result equals a direct computation (oracle); one result, one attempt
  failure classes     one test per class: the job lands in the state and code the plan prescribes
  retry scheduling    transient -> queued with a future available_at in ONE transaction (no visible `failed` gap)
  no open transaction no Statloom transaction is open while the user query runs (with a positive control)
  heartbeats          the keeper keeps the lease alive WHILE the query runs
  lost lease          at every checkpoint: LOST_FENCED writes nothing; LOST_DEADLINE hands back or offers once
  suspect             S4 does not start in SUSPECT; S5 and S6 proceed
  one outcome         the shutdown path winning the guard leaves the executor writing nothing
  unconfirmed commits S6 through a simulated lost acknowledgement and through a really severed connection
  hooks               an error at each boundary leaves the state the boundary table predicts
  secrets             a canary secret never reaches a log line, a failure message, or an exception
"""
import io
import json
import logging
import socket
import threading
import time
from dataclasses import replace

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from core.config import WorkerSettings
from core.connectors import create_connector
from core.connectors.base import QueryResult
from core.db.session import get_engine, session_scope
from core.engines import registry as engine_registry
from core.engines.base import Engine
from core.engines.contract import EngineInput, EngineOutput
from core.logging import configure_logging
from core.metrics import MetricType
from core.models import Job, Result as ResultRow
from core.services.job_state import claim, reclaim_expired
from core.worker.lease import LeaseState
from core.worker.pipeline import PipelineDeps, Result, StepHooks, run_attempt
from tests.invariants.test_job_retry_schema import set_lease
from tests.invariants.test_jobs import factory, secret_key  # noqa: F401  (fixtures)
from tests.pg_fault_proxy import PgFaultProxy
from tests.worker_support import (FakeClock, Faults, World, build_world, claim_attempt, close, faulty_factory, oracle,
                                  recording_factory, seed_obs)

CANARY = "CANARY-PASSWORD-7c1e"


# --- fixtures and helpers ---------------------------------------------------------------------------------------
@pytest.fixture
def world(factory, user_db):
    seed_obs(user_db)
    return build_world(factory, user_db)


class Hooks(StepHooks):
    def __init__(self, **by_step):
        self.by_step, self.seen = by_step, []

    def at(self, step, attempt):
        self.seen.append(step)
        fn = self.by_step.get(step)
        if fn:
            fn(attempt)


class Counting:
    """Wraps the connector factory: how many times did the attempt touch the user database?"""
    def __init__(self, inner=create_connector):
        self.inner, self.opened = inner, 0

    def __call__(self, spec):
        self.opened += 1
        return self.inner(spec)


def make_deps(factory, **kw):
    kw.setdefault("start_keeper", False)
    kw.setdefault("settings", WorkerSettings())
    kw.setdefault("connector_factory", Counting())
    kw.setdefault("sleep", lambda s: None)
    return PipelineDeps(factory=factory, keeper_factory=factory, **kw)


def go(world, factory, jid=None, *, worker="w1", clock=None, claim_lease=60.0, rng=None, **kw):
    jid = jid or world.submit()
    clock = clock or FakeClock()
    att = claim_attempt(factory, jid, worker, claim_lease, clock)
    deps = make_deps(factory, clock=clock, rng=rng, **kw)
    return jid, att, deps, run_attempt(att, deps)


def row(factory, jid):
    with session_scope(factory) as s:
        return s.execute(text(
            "SELECT status, attempt_count, claimed_by, failure_code, failure_message, available_at > now() AS delayed, "
            "(SELECT count(*) FROM result WHERE job_id = job.id) AS results FROM job WHERE id=:i"), {"i": jid}).one()


def reclaim_by_other(factory, jid, worker="w2"):
    set_lease(factory, jid, 30)
    with session_scope(factory) as s:
        assert reclaim_expired(s, jid, worker, 60) is not None


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# --- success ------------------------------------------------------------------------------------------------------
def test_success_stores_exactly_the_result_a_direct_computation_produces(world, factory, user_db):
    jid, att, deps, res = go(world, factory)
    assert (res.result, res.ack, res.unknown_outcomes) == (Result.SUCCEEDED, True, 0)
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.results, r.claimed_by, r.failure_code) == ("succeeded", 1, 1, None, None)
    with session_scope(factory) as s:
        stored = s.scalar(select(ResultRow.output).where(ResultRow.job_id == jid))
    close(stored, json.loads(json.dumps(oracle(user_db))))
    assert deps.connector_factory.opened == 1


def test_the_keeper_is_stopped_and_joined_when_the_attempt_ends(world, factory):
    clock = FakeClock()
    jid = world.submit()
    att = claim_attempt(factory, jid, "w1", 60, clock)
    deps = make_deps(factory, clock=clock, start_keeper=True)
    assert run_attempt(att, deps).result is Result.SUCCEEDED
    assert att.keeper._thread is not None and not att.keeper._thread.is_alive()


# --- failure classes -------------------------------------------------------------------------------------------------
def test_a_transient_failure_with_attempts_left_is_queued_for_later_and_keeps_its_failure(factory, user_db):
    seed_obs(user_db)
    w = build_world(factory, user_db, port=free_port())                   # nothing listens there
    jid, att, deps, res = go(w, factory)
    assert (res.result, res.failure_code, res.ack) == (Result.RETRY_SCHEDULED, "connection_failed", True)
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.failure_code, r.delayed, r.results) == ("queued", 1, "connection_failed", True, 0)
    assert r.failure_message == "could not reach the user database"


def test_a_transient_failure_at_the_attempt_cap_is_a_terminal_failure_with_a_clear_message(factory, user_db):
    seed_obs(user_db)
    w = build_world(factory, user_db, port=free_port())
    jid = w.submit(max_attempts=1)
    _, _, _, res = go(w, factory, jid)
    assert res.result is Result.FAILED
    r = row(factory, jid)
    assert (r.status, r.failure_code, r.results) == ("failed", "connection_failed", 0)
    assert r.failure_message.endswith("(attempt 1 of 1)")


def test_a_query_that_outlives_its_timeout_is_a_transient_query_timeout(factory, user_db):
    seed_obs(user_db)
    w = build_world(factory, user_db, sql="SELECT variant, value FROM obs, (SELECT pg_sleep(5)) s WHERE id <= :n")
    jid, att, deps, res = go(w, factory, settings=replace(WorkerSettings(), query_timeout_seconds=0.5))
    assert (res.result, res.failure_code) == (Result.RETRY_SCHEDULED, "query_timeout")
    assert row(factory, jid).status == "queued"


@pytest.mark.parametrize("name, kw, expected", [
    ("missing_column", dict(sql="SELECT variant FROM obs WHERE id <= :n"), "query_output_invalid"),
    ("rejected_sql", dict(sql="SELECT variant, value FROM no_such_table WHERE id <= :n"), "query_rejected"),
    ("degenerate", dict(sql="SELECT variant, 1.0::float8 AS value FROM obs WHERE id <= :n"), "degenerate_data"),
])
def test_permanent_failures_of_the_query_or_data_fail_at_once(factory, user_db, name, kw, expected):
    seed_obs(user_db)
    w = build_world(factory, user_db, **kw)
    jid, _, _, res = go(w, factory)
    assert (res.result, res.failure_code) == (Result.FAILED, expected)
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.failure_code, r.results) == ("failed", 1, expected, 0)


def test_a_result_larger_than_the_row_limit_fails_permanently(world, factory):
    jid, _, _, res = go(world, factory, settings=replace(WorkerSettings(), max_rows=5))
    assert (res.result, res.failure_code) == (Result.FAILED, "result_too_large")


def test_too_little_data_and_an_invalid_engine_parameter_are_permanent_input_errors(world, factory):
    _, _, _, a = go(world, factory, world.submit(parameters={"n": 2}))                # one observation per variant
    assert (a.result, a.failure_code) in {(Result.FAILED, "insufficient_data"), (Result.FAILED, "input_invalid")}
    _, _, _, b = go(world, factory, world.submit(engine_params={"confidence_level": 5}))
    assert (b.result, b.failure_code) == (Result.FAILED, "input_invalid")


def test_a_parameter_the_metric_rejects_is_a_permanent_metric_failure(world, factory):
    jid, _, _, res = go(world, factory, world.submit(parameters={}))                  # the required parameter is missing
    assert (res.result, res.failure_code) == (Result.FAILED, "metric_invalid")


def test_a_bad_credential_is_a_permanent_authentication_failure_and_the_password_never_leaks(factory, user_db, pg_is_local):
    if not pg_is_local:
        pytest.skip("needs the local cluster's password-authenticated role")
    seed_obs(user_db)
    w = build_world(factory, user_db, user="app_user", secret=CANARY)
    jid, _, _, res = go(w, factory)
    assert (res.result, res.failure_code) == (Result.FAILED, "authentication_failed")
    r = row(factory, jid)
    assert CANARY not in (r.failure_message or "")


class _CrashyParams:
    pass


def _register_fake_engines():
    from pydantic import BaseModel, ConfigDict

    class P(BaseModel):
        model_config = ConfigDict(extra="forbid")

    @engine_registry.register("crashy")
    class Crashy(Engine):
        name, version = "crashy", "1.0.0"
        supports = frozenset({MetricType.CONTINUOUS})
        params_model = P

        def run(self, inp: EngineInput) -> EngineOutput:
            raise RuntimeError("engine bug with a secret: " + CANARY)
    return Crashy


def test_an_engine_that_raises_is_a_permanent_engine_crash_and_its_text_is_not_stored(factory, user_db):
    seed_obs(user_db)
    _register_fake_engines()
    try:
        w = build_world(factory, user_db, engine_name="crashy")
        jid, _, _, res = go(w, factory)
    finally:
        engine_registry.unregister("crashy")
    assert (res.result, res.failure_code) == (Result.FAILED, "engine_crashed")
    assert CANARY not in (row(factory, jid).failure_message or "")


def test_an_engine_that_is_no_longer_registered_is_a_permanent_unknown_engine_failure(factory, user_db):
    seed_obs(user_db)
    _register_fake_engines()
    try:
        w = build_world(factory, user_db, engine_name="crashy")
    finally:
        engine_registry.unregister("crashy")
    jid, _, _, res = go(w, factory)
    assert (res.result, res.failure_code) == (Result.FAILED, "unknown_engine")


def test_a_wrong_encryption_key_is_a_permanent_credential_failure(world, factory, monkeypatch):
    from cryptography.fernet import Fernet
    from core.security.secrets import ENV_VAR
    monkeypatch.setenv(ENV_VAR, Fernet.generate_key().decode())
    jid, _, _, res = go(world, factory)
    assert (res.result, res.failure_code) == (Result.FAILED, "credential_unavailable")


def test_an_unexpected_exception_is_a_permanent_internal_error_that_records_only_its_type(world, factory):
    def boom(spec):
        raise RuntimeError("secret " + CANARY)
    jid, _, _, res = go(world, factory, connector_factory=boom)
    assert (res.result, res.failure_code) == (Result.FAILED, "internal_error")
    r = row(factory, jid)
    assert r.failure_message == "unexpected RuntimeError" and CANARY not in r.failure_message


# --- the failure and its retry are one transaction ------------------------------------------------------------------------------
def test_no_observer_ever_sees_a_failed_job_that_is_about_to_retry(factory, user_db, db_url):
    seed_obs(user_db)
    w = build_world(factory, user_db, port=free_port())
    jid = w.submit()
    seen = []

    def probe():
        seen.append(row(factory, jid).status)
    rf = recording_factory(get_engine(db_url), probe)
    _, _, _, res = go(w, factory, jid, outcome_factory=rf)
    assert res.result is Result.RETRY_SCHEDULED
    assert seen == ["queued"], f"states visible after each commit of the outcome: {seen} (a 'failed' here is the gap)"


# --- no Statloom transaction while user work runs -----------------------------------------------------------------------------
class BlockingConnector:
    def __init__(self, on_query):
        self.on_query = on_query

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def run_query(self, sql, params=None, *, timeout_s=30.0, max_rows=100_000):
        self.on_query()
        return QueryResult(("variant", "value"), tuple(("control" if i % 2 else "treatment", 10.0 + i) for i in range(40)))


def _states(admin_engine, app):
    with admin_engine.connect() as c:
        return [r[0] for r in c.execute(text("SELECT state FROM pg_stat_activity WHERE application_name = :a "
                                             "AND pid <> pg_backend_pid()"), {"a": app})]


def test_no_statloom_transaction_is_open_while_the_user_query_runs(world, factory, db_url):
    app = "statloom-test-worker"
    worker_engine = create_engine(db_url, connect_args={"application_name": app, "options": "-c timezone=UTC"})
    wf = sessionmaker(worker_engine, expire_on_commit=False, autoflush=False)
    admin = create_engine(db_url)
    observed = {}

    # a POSITIVE CONTROL: the detector really sees an open transaction on this engine
    ctl = wf()
    ctl.execute(text("SELECT 1"))
    assert "idle in transaction" in _states(admin, app), "the detector cannot see an open transaction: the test would be vacuous"
    ctl.rollback()
    ctl.close()

    def during_query():
        observed["states"] = _states(admin, app)
    jid = world.submit()
    clock = FakeClock()
    att = claim_attempt(wf, jid, "w1", 60, clock)
    deps = PipelineDeps(factory=wf, keeper_factory=wf, settings=WorkerSettings(), clock=clock, start_keeper=False,
                        connector_factory=lambda spec: BlockingConnector(during_query))
    assert run_attempt(att, deps).result is Result.SUCCEEDED
    assert observed["states"], "no pooled connection existed during the query: the check proves nothing"
    assert "idle in transaction" not in observed["states"] and "active" not in observed["states"], observed
    worker_engine.dispose()
    admin.dispose()


# --- heartbeats during the query --------------------------------------------------------------------------------------------------
def test_the_keeper_keeps_the_lease_alive_while_the_query_is_running(world, factory):
    jid = world.submit()
    settings = replace(WorkerSettings(), lease_seconds=3.0, heartbeat_seconds=1.0, pg_connect_timeout_seconds=0.5,
                       pg_statement_timeout_seconds=0.4)
    att = claim_attempt(factory, jid, "w1", 3.0, time.monotonic)
    progress = {}

    def during_query():
        deadline = time.monotonic() + 20
        while att.keeper.heartbeats_ok < 2:
            assert time.monotonic() < deadline, "no heartbeat while the query was running"
            time.sleep(0.05)
        progress["during"] = att.keeper.heartbeats_ok
    deps = PipelineDeps(factory=factory, keeper_factory=factory, settings=settings, start_keeper=True,
                        connector_factory=lambda spec: BlockingConnector(during_query))
    assert run_attempt(att, deps).result is Result.SUCCEEDED
    assert progress["during"] >= 2


# --- lost lease at each checkpoint -------------------------------------------------------------------------------------------------
STEP_QUERIES = {"after_claim": 0, "after_load": 0, "after_render": 0, "after_query": 1, "after_compute": 1}


@pytest.mark.parametrize("step", list(STEP_QUERIES))
def test_a_confirmed_loss_LOST_FENCED_writes_nothing_at_any_step(world, factory, step):
    jid = world.submit()

    def lose(att):
        reclaim_by_other(factory, jid)
        assert att.keeper.tick() is LeaseState.LOST_FENCED
    _, att, deps, res = go(world, factory, jid, hooks=Hooks(**{step: lose}))
    assert (res.result, res.ack) == (Result.ABANDONED_FENCED, True)
    r = row(factory, jid)
    assert (r.status, r.claimed_by, r.attempt_count, r.results, r.failure_code) == ("running", "w2", 2, 0, None)
    assert deps.connector_factory.opened == STEP_QUERIES[step], "no step may START after a confirmed loss"


@pytest.mark.parametrize("step", ["after_claim", "after_load", "after_render", "after_query"])
def test_a_local_deadline_loss_with_no_result_in_hand_hands_the_job_back_once(world, factory, step):
    jid = world.submit()
    clock = FakeClock()
    _, att, deps, res = go(world, factory, jid, clock=clock, hooks=Hooks(**{step: lambda a: clock.advance(61)}))
    assert (res.result, res.failure_code, res.ack) == (Result.RELEASED, "lease_lost", False)
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.failure_code, r.delayed, r.results) == ("queued", 1, "lease_lost", False, 0)
    assert deps.connector_factory.opened == STEP_QUERIES[step]


def test_a_local_deadline_loss_with_the_result_in_hand_offers_it_once_and_the_database_accepts_it(world, factory):
    jid = world.submit()
    clock = FakeClock()
    _, att, deps, res = go(world, factory, jid, clock=clock, hooks=Hooks(after_compute=lambda a: clock.advance(61)))
    assert att.keeper.state is LeaseState.LOST_DEADLINE
    assert res.result is Result.SUCCEEDED                              # finished work is not thrown away
    assert row(factory, jid).results == 1


def test_the_same_offer_after_a_real_reclaim_is_refused_and_stores_nothing(world, factory):
    jid = world.submit()
    clock = FakeClock()

    def lose_without_noticing(att):                                    # reclaimed, but the keeper has not ticked yet
        clock.advance(61)
        reclaim_by_other(factory, jid)
    _, att, deps, res = go(world, factory, jid, clock=clock, hooks=Hooks(after_compute=lose_without_noticing))
    assert (res.result, res.ack) == (Result.REFUSED, True)
    r = row(factory, jid)
    assert (r.status, r.claimed_by, r.results) == ("running", "w2", 0)


# --- SUSPECT: S4 waits, S5 and S6 go on ---------------------------------------------------------------------------------------------
def test_the_user_query_does_not_start_while_suspect_and_starts_once_the_lease_is_healthy_again(world, factory):
    jid = world.submit()
    clock = FakeClock()
    log_ = []
    att_holder = {}

    def become_suspect(att):
        att_holder["att"] = att
        clock.advance(50)                                              # 10 s left of a 60 s lease: less than one interval
        assert att.keeper.state is LeaseState.SUSPECT

    def waiting(_s):                                                   # each wait step, the keeper's heartbeat succeeds
        log_.append(deps_.connector_factory.opened)
        att_holder["att"].keeper.tick()
    deps_ = make_deps(factory, clock=clock, hooks=Hooks(after_render=become_suspect), sleep=waiting)
    att = claim_attempt(factory, jid, "w1", 60, clock)
    res = run_attempt(att, deps_)
    assert res.result is Result.SUCCEEDED
    assert log_ and set(log_) == {0}, "the user database must not be touched while SUSPECT"
    assert deps_.connector_factory.opened == 1


def test_a_lease_that_never_recovers_never_starts_the_query_and_hands_the_job_back(world, factory):
    jid = world.submit()
    clock = FakeClock()
    holder = {}

    def become_suspect(att):
        holder["att"] = att
        clock.advance(50)

    def waiting(_s):
        clock.advance(5)                                               # time passes, no successful heartbeat: LOST_DEADLINE
    _, att, deps, res = go(world, factory, jid, clock=clock, hooks=Hooks(after_render=become_suspect), sleep=waiting)
    assert (res.result, res.failure_code) == (Result.RELEASED, "lease_lost")
    assert deps.connector_factory.opened == 0
    assert row(factory, jid).status == "queued"


def test_compute_and_the_outcome_proceed_while_suspect(world, factory):
    jid = world.submit()
    clock = FakeClock()

    def become_suspect(att):
        clock.advance(50)
        assert att.keeper.state is LeaseState.SUSPECT
    _, att, deps, res = go(world, factory, jid, clock=clock, hooks=Hooks(after_query=become_suspect))
    assert res.result is Result.SUCCEEDED and row(factory, jid).results == 1


# --- one outcome per attempt ----------------------------------------------------------------------------------------------------------
def test_when_the_shutdown_path_wins_the_guard_the_executor_writes_nothing(world, factory):
    jid = world.submit()
    won = {}

    def shutdown_wins(att):
        won["ok"] = att.guard.begin_outcome("release")
    _, att, deps, res = go(world, factory, jid, hooks=Hooks(after_compute=shutdown_wins))
    assert won["ok"] and (res.result, res.ack) == (Result.SHUTDOWN_RELEASED, False)
    r = row(factory, jid)
    assert (r.status, r.claimed_by, r.results) == ("running", "w1", 0)


# --- unconfirmed commits at S6 --------------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("mode", ["after", "before"])
def test_a_lost_acknowledgement_of_the_completion_never_duplicates_or_loses_the_result(world, factory, db_url, mode):
    faults = Faults()
    of = faulty_factory(get_engine(db_url), faults)
    jid = world.submit()
    _, att, deps, res = go(world, factory, jid, outcome_factory=of, hooks=Hooks(before_outcome=lambda a: faults.arm(mode)))
    assert faults.fired == 1 and (res.result, res.unknown_outcomes) == (Result.SUCCEEDED, 1)
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.results) == ("succeeded", 1, 1)


@pytest.mark.parametrize("mode", ["after", "before"])
def test_a_lost_acknowledgement_of_a_retry_schedule_never_schedules_twice(factory, user_db, db_url, mode):
    seed_obs(user_db)
    w = build_world(factory, user_db, port=free_port())
    faults = Faults()
    of = faulty_factory(get_engine(db_url), faults)
    jid = w.submit()
    _, _, _, res = go(w, factory, jid, outcome_factory=of, hooks=Hooks(before_outcome=lambda a: faults.arm(mode)))
    assert (res.result, res.unknown_outcomes) == (Result.RETRY_SCHEDULED, 1)
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.failure_code, r.delayed) == ("queued", 1, "connection_failed", True)


@pytest.mark.parametrize("mode", ["after", "before"])
def test_REAL_severed_connection_during_the_completion_commit(world, factory, db_url, mode):
    u = make_url(db_url)
    proxy = PgFaultProxy(u.host, u.port)
    engine = create_engine(proxy.url_for(db_url), connect_args={"options": "-c timezone=UTC -c statement_timeout=1500",
                                                                 "connect_timeout": 5}, pool_pre_ping=False)
    pf = sessionmaker(engine, expire_on_commit=False, autoflush=False)
    try:
        jid = world.submit()
        arm = proxy.arm_cut_after_commit if mode == "after" else proxy.arm_cut_before_commit
        _, att, deps, res = go(world, factory, jid, outcome_factory=pf, hooks=Hooks(before_outcome=lambda a: arm()))
        assert proxy.fired.is_set(), proxy.diagnostics()
        assert (res.result, res.unknown_outcomes) == (Result.SUCCEEDED, 1)
        r = row(factory, jid)
        assert (r.status, r.attempt_count, r.results) == ("succeeded", 1, 1)
    finally:
        engine.dispose()
        proxy.close()


def test_an_outcome_that_cannot_be_established_is_unresolved_and_not_acknowledged(world, factory, db_url, monkeypatch):
    import core.worker.pipeline as pl

    def unreadable(*a, **k):
        from tests.worker_support import LOST_ACK
        raise LOST_ACK
    faults = Faults()
    of = faulty_factory(get_engine(db_url), faults)
    monkeypatch.setattr(pl, "observe_job", unreadable)
    clock = FakeClock()
    deps_sleep = lambda s: clock.advance(max(s, 1.0))                   # noqa: E731
    jid = world.submit()
    att = claim_attempt(factory, jid, "w1", 60, clock)
    deps = make_deps(factory, clock=clock, outcome_factory=of, sleep=deps_sleep,
                     settings=replace(WorkerSettings(), reconcile_budget_seconds=5.0),
                     hooks=Hooks(before_outcome=lambda a: faults.arm("after")))
    res = run_attempt(att, deps)
    assert (res.result, res.ack) == (Result.UNRESOLVED, False)
    assert row(factory, jid).status == "succeeded"                      # durable truth the worker never learned


# --- an error at each boundary ----------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("step", ["after_claim", "after_load", "before_outcome"])
def test_an_error_outside_the_jobs_own_steps_abandons_without_writing_anything(world, factory, step):
    def boom(att):
        raise RuntimeError("hook failure " + CANARY)
    buf = io.StringIO()
    configure_logging("DEBUG", stream=buf)
    jid = world.submit()
    _, att, deps, res = go(world, factory, jid, hooks=Hooks(**{step: boom}))
    assert "attempt_error" in buf.getvalue() and CANARY not in buf.getvalue(), "the error is logged by TYPE only"
    assert (res.result, res.ack) == (Result.ABANDONED, False)
    r = row(factory, jid)
    assert (r.status, r.claimed_by, r.attempt_count, r.results, r.failure_code) == ("running", "w1", 1, 0, None)
    assert att.guard.state.value in ("active", "done")                  # an outcome that began was finished, never leaked


@pytest.mark.parametrize("step", ["after_render", "before_query", "after_query", "after_compute"])
def test_an_error_inside_the_jobs_own_steps_is_an_internal_failure_with_only_the_type(world, factory, step):
    def boom(att):
        raise RuntimeError("hook failure " + CANARY)
    jid = world.submit()
    _, att, deps, res = go(world, factory, jid, hooks=Hooks(**{step: boom}))
    assert (res.result, res.failure_code) == (Result.FAILED, "internal_error")
    r = row(factory, jid)
    assert r.failure_message == "unexpected RuntimeError" and CANARY not in r.failure_message


# --- secrets and logs --------------------------------------------------------------------------------------------------------------------
def test_a_canary_secret_never_reaches_a_log_line_on_success_or_failure(factory, user_db, capsys):
    seed_obs(user_db)
    buf = io.StringIO()
    configure_logging("DEBUG", stream=buf)
    ok = build_world(factory, user_db, secret=CANARY)                    # the local cluster trusts the password
    assert go(ok, factory)[3].result is Result.SUCCEEDED
    bad = build_world(factory, user_db, secret=CANARY, port=free_port())
    assert go(bad, factory)[3].result is Result.RETRY_SCHEDULED
    odd = build_world(factory, user_db, secret=CANARY)
    go(odd, factory, connector_factory=lambda spec: (_ for _ in ()).throw(RuntimeError(CANARY)))
    out = buf.getvalue() + capsys.readouterr().out
    assert CANARY not in out and "attempt_finished" in out
    for line in buf.getvalue().strip().splitlines():
        json.loads(line)                                                 # every line is one clean JSON object
