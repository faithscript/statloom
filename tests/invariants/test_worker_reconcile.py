"""Component 6, P3: reconciliation after an unconfirmed PostgreSQL commit (D16, W31). Real PostgreSQL.

Navigation:
  classifier         is_unknown_outcome / is_retryable_definite on the exceptions the driver and server produce
  SIMULATED          a session whose commit really commits and THEN raises (committed-but-unconfirmed), or raises
                     INSTEAD of committing (rolled back), for claim, reclaim, complete, fail+requeue and release
  REAL (proxy)       the same decisions against a genuinely severed connection (tests/pg_fault_proxy.py): lost reply,
                     lost request, and a late commit by an old backend that still holds its row lock
Each scenario asserts the DURABLE state, not only the return value: exactly one result, exactly one attempt consumed,
no duplicate failure record. Nothing here infers rollback from an error.

Limits, stated: the simulated tests prove the decision table, not the driver's exception path (the proxy tests cover
that, for complete and claim only, on this macOS+Docker-free local setup). They do not model a network partition that
heals after the lease has been reclaimed beyond the 'superseded' scenarios.
"""
import threading
import time

import psycopg.errors as pge
import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session, sessionmaker

from core.db.session import get_engine, session_scope
from core.models import Job
from core.services.errors import StaleClaim
from core.services.job_state import claim, reclaim_expired
from core.worker.outcomes import write_complete, write_fail, write_release
from core.worker.reconcile import (ClaimKind, Kind, Resolution, claim_reconciled, classify_after_write, is_retryable_definite,
                                   is_unknown_outcome, observe_job, run_outcome)
from core.worker.retry import Failure
from tests.invariants.test_job_retry_schema import fail_it, set_lease
from tests.invariants.test_jobs import OUTPUT, factory, graph, new_job, secret_key  # noqa: F401  (fixtures)
from tests.pg_fault_proxy import PgFaultProxy

LOST = OperationalError("COMMIT", None, pge.OperationalError("server closed the connection unexpectedly"),
                        connection_invalidated=True)
TRANSIENT = Failure("connection_failed", "could not reach the user database", True)


# --- classifier ----------------------------------------------------------------------------------------------
@pytest.mark.parametrize("exc, unknown, retryable", [
    (pge.OperationalError("connection lost"), True, False),                                     # no sqlstate: client-side loss
    (OperationalError("c", None, pge.OperationalError("lost"), connection_invalidated=True), True, False),
    (OperationalError("c", None, pge.OperationalError("lost")), True, False),
    (OperationalError("c", None, pge.AdminShutdown("terminating")), True, False),               # 57P01
    (OperationalError("c", None, pge.ConnectionFailure("x")), True, False),                     # 08006
    (ConnectionResetError(), True, False), (TimeoutError(), True, False), (EOFError(), True, False),
    (OperationalError("c", None, pge.DeadlockDetected("x")), False, True),                      # 40P01: definitely rolled back
    (OperationalError("c", None, pge.SerializationFailure("x")), False, True),                  # 40001
    (OperationalError("c", None, pge.LockNotAvailable("x")), False, True),                      # 55P03
    (OperationalError("c", None, pge.QueryCanceled("x")), False, True),                         # 57014 (statement timeout)
    (IntegrityError("c", None, pge.UniqueViolation("x")), False, False),                        # a real error: propagate
    (OperationalError("c", None, pge.UndefinedTable("x")), False, False),
    (ValueError("x"), False, False), (StaleClaim("x"), False, False), (KeyError("x"), False, False),
])
def test_the_classifier_separates_unknown_outcomes_from_definite_ones(exc, unknown, retryable):
    assert is_unknown_outcome(exc) is unknown and is_retryable_definite(exc) is retryable


# --- a session that loses the acknowledgement (SIMULATED) ----------------------------------------------------------
class Faults:
    """One-shot controller: the next commit is 'after' (really commits, then raises) or 'before' (rolls back, raises)."""
    def __init__(self):
        self.mode = None
        self.fired = 0

    def arm(self, mode):
        self.mode = mode


def faulty_factory(engine, faults):
    class FaultySession(Session):
        def commit(self):
            mode, faults.mode = faults.mode, None
            if mode == "before":
                faults.fired += 1
                self.rollback()
                raise LOST
            super().commit()
            if mode == "after":
                faults.fired += 1
                raise LOST
    return sessionmaker(engine, class_=FaultySession, expire_on_commit=False, autoflush=False)


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += max(s, 0.01)


@pytest.fixture
def rig(factory, graph, db_url):
    faults = Faults()
    ff = faulty_factory(get_engine(db_url), faults)
    return factory, graph, faults, ff


def state(factory, jid):
    with session_scope(factory) as s:
        row = s.execute(text("SELECT status, attempt_count, claimed_by, failure_code, available_at > now() AS delayed, "
                             "(SELECT count(*) FROM result WHERE job_id = job.id) AS results FROM job WHERE id=:i"),
                        {"i": jid}).one()
    return row


def running(factory, graph, worker="w1"):
    jid = new_job(factory, graph)
    with session_scope(factory) as s:
        a = claim(s, jid, worker, 60).attempt_count
    return jid, a


class Counted:
    def __init__(self, fn):
        self.fn, self.calls = fn, 0

    def __call__(self):
        self.calls += 1
        return self.fn()


def observer(factory, jid, before_first=None):
    calls = {"n": 0}

    def observe():
        calls["n"] += 1
        if calls["n"] == 1 and before_first:
            before_first()
        return observe_job(factory, jid)
    observe.calls = calls
    return observe


def run(write, observe, worker, attempt, clock=None, **kw):
    clock = clock or Clock()
    return run_outcome(write, observe, worker, attempt, budget_seconds=kw.pop("budget", 30), clock=clock, sleep=clock.sleep, **kw)


# ---- complete -----------------------------------------------------------------------------------------------------
def test_complete_committed_but_unconfirmed_is_found_succeeded_and_never_written_twice(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    write = Counted(lambda: write_complete(ff, jid, "w1", a, OUTPUT))
    faults.arm("after")
    res = run(write, observer(factory, jid), "w1", a)
    assert (res.kind, res.resolution, res.unknowns) == (Kind.OVER, Resolution.SUCCEEDED, 1)
    assert write.calls == 1, "the worker must NOT offer a write it has found to be applied"
    s = state(factory, jid)
    assert (s.status, s.results, s.attempt_count) == ("succeeded", 1, a)


def test_complete_rolled_back_is_found_still_ours_and_offered_again_exactly_once(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    write = Counted(lambda: write_complete(ff, jid, "w1", a, OUTPUT))
    faults.arm("before")
    res = run(write, observer(factory, jid), "w1", a)
    assert (res.kind, res.unknowns) == (Kind.APPLIED, 1) and write.calls == 2
    s = state(factory, jid)
    assert (s.status, s.results, s.attempt_count) == ("succeeded", 1, a)


def test_complete_superseded_after_an_unknown_result_stops_and_stores_nothing(rig):
    factory, graph, faults, ff = rig

    def reclaimed_by_someone_else():
        set_lease(factory, jid, 30)
        with session_scope(factory) as s:
            assert reclaim_expired(s, jid, "w2", 60) is not None
    jid, a = running(factory, graph)
    write = Counted(lambda: write_complete(ff, jid, "w1", a, OUTPUT))
    faults.arm("before")
    res = run(write, observer(factory, jid, before_first=reclaimed_by_someone_else), "w1", a)
    assert (res.kind, res.resolution) == (Kind.OVER, Resolution.SUPERSEDED) and write.calls == 1
    s = state(factory, jid)
    assert (s.status, s.results, s.claimed_by, s.attempt_count) == ("running", 0, "w2", a + 1)


def test_complete_unreadable_state_is_unresolved_and_must_not_be_acknowledged(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    faults.arm("after")                                          # it really committed, but the worker cannot find out

    def unreadable():
        raise LOST
    res = run(Counted(lambda: write_complete(ff, jid, "w1", a, OUTPUT)), unreadable, "w1", a, budget=5)
    assert res.kind is Kind.UNRESOLVED and res.resolution is None
    assert state(factory, jid).status == "succeeded"             # the truth is durable even though the worker never learned it


# ---- fail + requeue (retry scheduling) ---------------------------------------------------------------------------------------------
def test_retry_scheduling_committed_but_unconfirmed_is_not_scheduled_twice(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    write = Counted(lambda: write_fail(ff, jid, "w1", a, TRANSIENT, 600))
    faults.arm("after")
    res = run(write, observer(factory, jid), "w1", a)
    assert (res.kind, res.resolution) == (Kind.OVER, Resolution.RETRY_SCHEDULED) and write.calls == 1
    s = state(factory, jid)
    assert (s.status, s.attempt_count, s.failure_code, s.delayed) == ("queued", a, "connection_failed", True)


def test_retry_scheduling_rolled_back_is_offered_again_with_the_same_delay(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    write = Counted(lambda: write_fail(ff, jid, "w1", a, TRANSIENT, 600))
    faults.arm("before")
    res = run(write, observer(factory, jid), "w1", a)
    assert (res.kind, res.unknowns) == (Kind.APPLIED, 1) and write.calls == 2
    s = state(factory, jid)
    assert (s.status, s.attempt_count, s.delayed) == ("queued", a, True)


def test_a_terminal_failure_committed_but_unconfirmed_is_found_failed(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    faults.arm("after")
    res = run(Counted(lambda: write_fail(ff, jid, "w1", a, Failure("input_invalid", "m", False), None)), observer(factory, jid), "w1", a)
    assert (res.kind, res.resolution) == (Kind.OVER, Resolution.FAILED)
    assert state(factory, jid).failure_code == "input_invalid"


def test_a_release_committed_but_unconfirmed_is_found_requeued(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    faults.arm("after")
    res = run(Counted(lambda: write_release(ff, jid, "w1", a, "worker_shutdown")), observer(factory, jid), "w1", a)
    assert (res.kind, res.resolution) == (Kind.OVER, Resolution.RETRY_SCHEDULED)
    s = state(factory, jid)
    assert (s.status, s.failure_code, s.delayed) == ("queued", "worker_shutdown", False)


# ---- claim and reclaim ------------------------------------------------------------------------------------------------------------
def claim_run(rig_, fn=claim, expired=False, before_first=None, observe=None, clock=None):
    factory, graph, faults, ff = rig_
    jid = new_job(factory, graph)
    if expired:
        with session_scope(factory) as s:
            claim(s, jid, "w0", 60)
        set_lease(factory, jid, 30)
    clock = clock or Clock()
    return jid, claim_reconciled(ff, jid, "w1", 60, budget_seconds=30, clock=clock, sleep=clock.sleep, claim_fn=fn,
                                 observe=observe or observer(factory, jid, before_first), reclaim=expired)


@pytest.mark.parametrize("expired, fn, attempt", [(False, claim, 1), (True, reclaim_expired, 2)], ids=["claim", "reclaim"])
def test_a_claim_that_committed_but_was_not_confirmed_is_adopted_and_costs_one_attempt(rig, expired, fn, attempt):
    factory, graph, faults, ff = rig
    faults.arm("after")
    jid, res = claim_run(rig, fn, expired)
    assert (res.kind, res.attempt) == (ClaimKind.ADOPTED, attempt) and res.first_sent_at is not None
    s = state(factory, jid)
    assert (s.status, s.claimed_by, s.attempt_count) == ("running", "w1", attempt), "exactly one attempt consumed, not two"


@pytest.mark.parametrize("expired, fn, attempt", [(False, claim, 1), (True, reclaim_expired, 2)], ids=["claim", "reclaim"])
def test_a_claim_that_rolled_back_is_sent_again_and_costs_exactly_one_attempt(rig, expired, fn, attempt):
    factory, graph, faults, ff = rig
    faults.arm("before")
    jid, res = claim_run(rig, fn, expired)
    assert (res.kind, res.attempt) == (ClaimKind.CLAIMED, attempt)
    s = state(factory, jid)
    assert (s.status, s.claimed_by, s.attempt_count) == ("running", "w1", attempt)


def test_the_lease_deadline_is_seeded_from_BEFORE_the_claim_was_sent_not_from_its_reply(rig):
    factory, graph, faults, ff = rig
    jid = new_job(factory, graph)
    clock = Clock()
    clock.t = 100.0

    def slow_claim(session, job_id, worker, lease):
        clock.t += 7.0                                           # the claim "takes 7 s" between send and reply
        return claim(session, job_id, worker, lease)
    res = claim_reconciled(ff, jid, "w1", 60, budget_seconds=30, clock=clock, sleep=clock.sleep, claim_fn=slow_claim,
                           observe=observer(factory, jid))
    assert res.kind is ClaimKind.CLAIMED and res.first_sent_at == 100.0, "must be the time BEFORE the request, never after the reply"
    faults.arm("after")                                          # and the same when the reply is lost and the claim is adopted
    jid2 = new_job(factory, graph)
    clock.t = 200.0
    res = claim_reconciled(ff, jid2, "w1", 60, budget_seconds=30, clock=clock, sleep=clock.sleep, claim_fn=slow_claim,
                           observe=observer(factory, jid2))
    assert res.kind is ClaimKind.ADOPTED and res.first_sent_at == 200.0


def test_a_claim_that_lost_the_race_after_an_unknown_result_is_not_adopted(rig):
    factory, graph, faults, ff = rig

    def somebody_else_claims():
        with session_scope(factory) as s:
            claim(s, jid, "w9", 60)
    faults.arm("before")
    jid = new_job(factory, graph)
    clock = Clock()
    res = claim_reconciled(ff, jid, "w1", 60, budget_seconds=30, clock=clock, sleep=clock.sleep,
                           observe=observer(factory, jid, before_first=somebody_else_claims))
    assert res.kind is ClaimKind.NOT_CLAIMABLE and res.obs.claimed_by == "w9"
    assert state(factory, jid).attempt_count == 1


def test_an_unreadable_state_after_an_unknown_claim_is_unresolved(rig):
    factory, graph, faults, ff = rig
    faults.arm("after")

    def unreadable():
        raise LOST
    jid, res = claim_run(rig, observe=unreadable)
    assert res.kind is ClaimKind.UNRESOLVED and res.first_sent_at is not None


def test_a_zero_row_claim_of_a_job_that_is_already_ours_is_adopted_not_refused(rig):
    """The old backend can commit our first claim AFTER we saw 'queued' and sent it again: the second claim then
    updates zero rows, yet the row says claimed_by = us. Adopt it."""
    factory, graph, faults, ff = rig
    jid = new_job(factory, graph)
    with session_scope(factory) as s:
        claim(s, jid, "w1", 60)                                  # our earlier claim, committed late
    clock = Clock()
    res = claim_reconciled(ff, jid, "w1", 60, budget_seconds=30, clock=clock, sleep=clock.sleep, observe=observer(factory, jid))
    assert (res.kind, res.attempt) == (ClaimKind.ADOPTED, 1)


@pytest.mark.parametrize("setup, kind", [
    ("terminal", ClaimKind.NOT_CLAIMABLE), ("delayed", ClaimKind.NOT_CLAIMABLE), ("owned", ClaimKind.NOT_CLAIMABLE)])
def test_a_job_that_is_not_claimable_is_reported_with_its_state_for_the_disposition(rig, setup, kind):
    factory, graph, faults, ff = rig
    jid = new_job(factory, graph)
    if setup == "terminal":
        fail_it(factory, jid, "w5")
    elif setup == "delayed":
        fail_it(factory, jid, "w5")
        from core.services.job_state import requeue
        with session_scope(factory) as s:
            requeue(s, jid, 600)
    else:
        with session_scope(factory) as s:
            claim(s, jid, "w5", 60)
    clock = Clock()
    res = claim_reconciled(ff, jid, "w1", 60, budget_seconds=30, clock=clock, sleep=clock.sleep, observe=observer(factory, jid))
    assert res.kind is kind and res.obs is not None
    assert {"terminal": "failed", "delayed": "queued", "owned": "running"}[setup] == res.obs.status
    if setup == "delayed":
        assert res.obs.available is False                        # the caller sees WHY: not yet available (database clock)


# ---- definite errors are not unknown outcomes -------------------------------------------------------------------------------------
def test_a_definite_error_propagates_and_is_not_retried_as_an_unknown_outcome(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)

    def broken():
        raise IntegrityError("INSERT", None, pge.UniqueViolation("duplicate"))
    with pytest.raises(IntegrityError):
        run(broken, observer(factory, jid), "w1", a)


def test_a_statement_timeout_is_retried_without_being_called_an_unknown_outcome(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise OperationalError("UPDATE", None, pge.QueryCanceled("canceling statement due to statement timeout"))
        return write_complete(ff, jid, "w1", a, OUTPUT)
    res = run(flaky, observer(factory, jid), "w1", a)
    assert (res.kind, res.unknowns) == (Kind.APPLIED, 0) and calls["n"] == 2
    assert state(factory, jid).results == 1


def test_the_reoffer_loop_is_bounded(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    always = Counted(lambda: (_ for _ in ()).throw(LOST))        # every write is lost AND never applies
    res = run(always, observer(factory, jid), "w1", a, max_reoffers=3)
    assert res.kind is Kind.UNRESOLVED and always.calls == 4


def test_classification_after_a_write_covers_every_durable_state(rig):
    factory, graph, faults, ff = rig
    jid, a = running(factory, graph)
    cls = lambda: classify_after_write(observe_job(factory, jid), "w1", a)   # noqa: E731
    assert cls() is Resolution.STILL_OURS
    assert classify_after_write(observe_job(factory, jid), "someone-else", a) is Resolution.SUPERSEDED
    assert classify_after_write(None, "w1", a) is Resolution.GONE
    # the SAME worker id can hold a LATER attempt of the same job (it retried it itself): that is not "still ours"
    from dataclasses import replace
    later = replace(observe_job(factory, jid), attempt_count=a + 1)
    assert later.status == "running" and later.claimed_by == "w1"
    assert classify_after_write(later, "w1", a) is Resolution.SUPERSEDED, "an older attempt's write is over once a later attempt runs"
    with session_scope(factory) as s:
        write_complete(factory, jid, "w1", a, OUTPUT)
    assert cls() is Resolution.SUCCEEDED


# ===== REAL severed connections (through the fault proxy) ====================================================================
@pytest.fixture
def real(factory, graph, db_url):
    u = make_url(db_url)
    proxy = PgFaultProxy(u.host, u.port)
    engine = create_engine(proxy.url_for(db_url), connect_args={"options": "-c timezone=UTC -c statement_timeout=1500",
                                                                 "connect_timeout": 5}, pool_pre_ping=False)
    pf = sessionmaker(engine, expire_on_commit=False, autoflush=False)
    yield factory, graph, proxy, pf
    engine.dispose()
    proxy.close()


def go_real(proxy, mode):
    {"after": proxy.arm_cut_after_commit, "before": proxy.arm_cut_before_commit, "hold": proxy.arm_hold_commit}[mode]()


def real_run(write, observe, w, a):
    return run_outcome(write, observe, w, a, budget_seconds=60)


def test_REAL_lost_reply_complete_committed_is_found_succeeded(real):
    factory, graph, proxy, pf = real
    jid, a = running(factory, graph)
    write = Counted(lambda: write_complete(pf, jid, "w1", a, OUTPUT))
    go_real(proxy, "after")
    res = real_run(write, observer(factory, jid), "w1", a)
    assert proxy.fired.is_set(), proxy.diagnostics()
    assert (res.kind, res.resolution) == (Kind.OVER, Resolution.SUCCEEDED) and write.calls == 1
    s = state(factory, jid)
    assert (s.status, s.results) == ("succeeded", 1)


def test_REAL_lost_request_complete_not_applied_is_offered_again(real):
    factory, graph, proxy, pf = real
    jid, a = running(factory, graph)
    write = Counted(lambda: write_complete(pf, jid, "w1", a, OUTPUT))
    go_real(proxy, "before")
    res = real_run(write, observer(factory, jid), "w1", a)
    assert proxy.fired.is_set(), proxy.diagnostics()
    assert (res.kind, res.unknowns) == (Kind.APPLIED, 1) and write.calls == 2
    assert state(factory, jid).results == 1


def test_REAL_late_commit_by_the_old_backend_is_detected_and_nothing_is_written_twice(real):
    """The partition case: the client's COMMIT is held; the old backend keeps its transaction and row lock. The re-offer
    waits on that lock and times out (a definite rollback, retried). When the late COMMIT finally arrives, the re-offer
    gets StaleClaim and the worker finds the job succeeded: one result, one write."""
    factory, graph, proxy, pf = real
    jid, a = running(factory, graph)
    write = Counted(lambda: write_complete(pf, jid, "w1", a, OUTPUT))
    obs = observer(factory, jid)
    go_real(proxy, "hold")
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("res", real_run(write, obs, "w1", a)))
    t.start()
    assert proxy.fired.wait(10), proxy.diagnostics()
    deadline = time.monotonic() + 30
    while write.calls < 3:                                       # >= 2 re-offers must have timed out on the held row lock
        assert time.monotonic() < deadline, f"re-offers made: {write.calls}"
        time.sleep(0.05)
    assert state(factory, jid).results == 0                      # still uncommitted
    proxy.release_held_commit(forward=True)
    t.join(40)
    assert not t.is_alive()
    res = out["res"]
    assert (res.kind, res.resolution) == (Kind.OVER, Resolution.SUCCEEDED)
    s = state(factory, jid)
    assert (s.status, s.results) == ("succeeded", 1)


def test_REAL_old_backend_aborts_and_the_reoffer_then_succeeds(real):
    factory, graph, proxy, pf = real
    jid, a = running(factory, graph)
    write = Counted(lambda: write_complete(pf, jid, "w1", a, OUTPUT))
    go_real(proxy, "hold")
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("res", real_run(write, observer(factory, jid), "w1", a)))
    t.start()
    assert proxy.fired.wait(10)
    deadline = time.monotonic() + 30
    while write.calls < 2:
        assert time.monotonic() < deadline
        time.sleep(0.05)
    proxy.release_held_commit(forward=False)                     # the dead connection is finally noticed: the tx aborts
    t.join(40)
    assert not t.is_alive()
    res = out["res"]
    assert res.kind is Kind.APPLIED
    assert state(factory, jid).results == 1


@pytest.mark.parametrize("mode, kind, attempt", [("after", ClaimKind.ADOPTED, 1), ("before", ClaimKind.CLAIMED, 1)])
def test_REAL_claim_over_a_severed_connection(real, mode, kind, attempt):
    factory, graph, proxy, pf = real
    jid = new_job(factory, graph)
    go_real(proxy, mode)
    res = claim_reconciled(pf, jid, "w1", 60, budget_seconds=60, observe=observer(factory, jid))
    assert proxy.fired.is_set(), proxy.diagnostics()
    assert (res.kind, res.attempt) == (kind, attempt)
    s = state(factory, jid)
    assert (s.status, s.claimed_by, s.attempt_count) == ("running", "w1", 1)
