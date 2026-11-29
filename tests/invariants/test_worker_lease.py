"""Component 6, P3: the lease keeper (real PostgreSQL, a fake monotonic clock).

Navigation:
  deadline          initial deadline from the claim's SEND time; each heartbeat extends from its send time; never decreases
  states            ALIVE <-> SUSPECT; LOST_DEADLINE and LOST_FENCED are irreversible
  late reply        a heartbeat that returns after the deadline does not revive the attempt; no further heartbeats
  fence             StaleClaim after a real reclaim -> LOST_FENCED, but only while the attempt's guard is ACTIVE
  database vs local the database still accepts the owner of record after expiry; a LOST_DEADLINE worker's single
                    outcome offer is accepted until a real reclaim, refused after it
  thread            own backend connection; advances the lease; stops on request; no heartbeats once lost
"""
import threading
import time

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import OperationalError

import core.worker.lease as lease_mod
from core.db.session import session_scope
from core.models import Job, Result
from core.services.job_state import claim, reclaim_expired
from tests.invariants.test_jobs import OUTPUT, factory, graph, new_job, secret_key  # noqa: F401  (fixtures)
from tests.invariants.test_job_retry_schema import set_lease
from core.worker.guard import AttemptGuard
from core.worker.lease import LeaseKeeper, LeaseState
from core.worker.outcomes import write_complete
from core.worker.reconcile import Kind, observe_job, run_outcome

LEASE, INTERVAL = 60.0, 15.0


class FakeClock:
    def __init__(self, t=5000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, s):
        self.t += s


@pytest.fixture
def clock():
    return FakeClock()


def running_job(factory, graph, worker="w1"):
    jid = new_job(factory, graph)
    with session_scope(factory) as s:
        job = claim(s, jid, worker, LEASE)
    return jid, job.attempt_count


def keeper(factory, jid, attempt, clock, guard=None, worker="w1", sent_offset=0.0, **kw):
    return LeaseKeeper(jid, worker, attempt, LEASE, INTERVAL, factory, guard or AttemptGuard(),
                       claim_sent_at=clock() + sent_offset, clock=clock, **kw)


def lease_of(factory, jid):
    with session_scope(factory) as s:
        return s.scalar(select(Job.lease_expires_at).where(Job.id == jid))


def db_lease_seconds_left(factory, jid):
    with session_scope(factory) as s:
        return float(s.scalar(text("SELECT extract(epoch FROM lease_expires_at - now()) FROM job WHERE id=:i"), {"i": jid}))


@pytest.fixture
def around_heartbeat(monkeypatch):
    """Wrap the heartbeat the keeper calls so a test can act 'during' the request (advance the fake clock, count, fail)."""
    state = {"before": None, "calls": 0, "fail": None}
    real = lease_mod.heartbeat

    def wrapper(session, *a, **kw):
        state["calls"] += 1
        if state["fail"]:
            raise state["fail"]
        if state["before"]:
            state["before"]()
        return real(session, *a, **kw)
    monkeypatch.setattr(lease_mod, "heartbeat", wrapper)
    return state


OUTAGE = OperationalError("SELECT", None, Exception("server closed the connection"), connection_invalidated=True)


# --- deadline ------------------------------------------------------------------------------------------
def test_the_initial_deadline_comes_from_the_claim_send_time_before_any_heartbeat(factory, graph, clock):
    jid, att = running_job(factory, graph)
    k = keeper(factory, jid, att, clock, sent_offset=-3.0)          # the claim request was sent 3 s ago
    assert k.deadline == clock() - 3.0 + LEASE and k.state is LeaseState.ALIVE and k.heartbeats_ok == 0


def test_each_heartbeat_extends_the_deadline_from_its_SEND_time_not_its_reply_time(factory, graph, clock, around_heartbeat):
    jid, att = running_job(factory, graph)
    k = keeper(factory, jid, att, clock)
    around_heartbeat["before"] = lambda: clock.advance(4.0)         # the request takes 4 s of (fake) time after being sent
    sent = clock()
    before = lease_of(factory, jid)
    assert k.tick() is LeaseState.ALIVE
    assert k.deadline == sent + LEASE, "the deadline must be computed from the time BEFORE the request, not after the reply"
    assert lease_of(factory, jid) >= before and k.heartbeats_ok == 1


def test_the_deadline_never_decreases(factory, graph, clock, around_heartbeat):
    jid, att = running_job(factory, graph)
    k = keeper(factory, jid, att, clock)
    seen = [k.deadline]
    for step in (1, 5, 0.5, 10):
        clock.advance(step)
        k.tick()
        seen.append(k.deadline)
    assert seen == sorted(seen)


# --- states ---------------------------------------------------------------------------------------------
def test_a_failed_heartbeat_is_suspect_and_the_next_success_returns_to_alive(factory, graph, clock, around_heartbeat):
    jid, att = running_job(factory, graph)
    k = keeper(factory, jid, att, clock)
    assert k.state is LeaseState.ALIVE
    clock.advance(10)
    around_heartbeat["fail"] = OUTAGE
    assert k.tick() is LeaseState.SUSPECT and k.heartbeats_failed == 1
    deadline = k.deadline
    around_heartbeat["fail"] = None
    clock.advance(2)
    assert k.tick() is LeaseState.ALIVE and k.deadline > deadline


def test_less_than_one_interval_of_lease_left_is_suspect_even_without_a_failure(factory, graph, clock):
    jid, att = running_job(factory, graph)
    k = keeper(factory, jid, att, clock)
    clock.advance(LEASE - INTERVAL + 1)                              # 14 s left (< the 15 s interval)
    assert k.state is LeaseState.SUSPECT
    clock.advance(INTERVAL)                                          # past the deadline
    assert k.state is LeaseState.LOST_DEADLINE


def test_lost_deadline_is_irreversible_and_a_late_reply_does_not_revive_it(factory, graph, clock, around_heartbeat):
    jid, att = running_job(factory, graph)
    k = keeper(factory, jid, att, clock)
    # the heartbeat request is sent just before the deadline and its reply arrives after it
    clock.advance(LEASE - 1)
    around_heartbeat["before"] = lambda: clock.advance(5.0)
    deadline = k.deadline
    assert k.tick() is LeaseState.LOST_DEADLINE
    assert k.deadline == deadline and k.heartbeats_ok == 0, "a reply after the deadline must not extend it"
    assert around_heartbeat["calls"] == 1
    assert db_lease_seconds_left(factory, jid) > 30, "the database DID extend the lease (so the worker must hand the job back)"
    around_heartbeat["before"] = None
    for _ in range(3):
        assert k.tick() is LeaseState.LOST_DEADLINE                  # still lost; and:
    assert around_heartbeat["calls"] == 1, "no further heartbeat is sent for an abandoned attempt"
    assert k.state is LeaseState.LOST_DEADLINE


def test_stale_claim_after_a_real_reclaim_is_lost_fenced_and_irreversible(factory, graph, clock, around_heartbeat):
    jid, att = running_job(factory, graph)
    k = keeper(factory, jid, att, clock)
    set_lease(factory, jid, 5)
    with session_scope(factory) as s:
        assert reclaim_expired(s, jid, "w2", LEASE).attempt_count == att + 1
    assert k.tick() is LeaseState.LOST_FENCED
    for _ in range(3):
        assert k.tick() is LeaseState.LOST_FENCED
    assert around_heartbeat["calls"] == 1                            # and it stopped heartbeating


def test_stale_claim_does_not_mean_lost_once_an_outcome_has_begun(factory, graph, clock):
    """A heartbeat that races the outcome commit gets StaleClaim from the database because the job is finished:
    that is not an ownership loss and must not flip the attempt to LOST_FENCED."""
    jid, att = running_job(factory, graph)
    g = AttemptGuard()
    k = keeper(factory, jid, att, clock, guard=g)
    assert g.begin_outcome("complete")
    run_outcome(lambda: write_complete(factory, jid, "w1", att, OUTPUT), lambda: observe_job(factory, jid), "w1", att, budget_seconds=5)
    assert k.tick() is not LeaseState.LOST_FENCED and k.state is not LeaseState.LOST_FENCED


# --- the database's rules vs the local state ------------------------------------------------------------------
def test_the_database_accepts_the_owner_of_record_after_expiry_until_someone_reclaims(factory, graph, clock):
    jid, att = running_job(factory, graph)
    set_lease(factory, jid, 120)                                     # expired two minutes ago, nobody reclaimed it
    k = keeper(factory, jid, att, clock)
    clock.advance(LEASE + 1)
    assert k.state is LeaseState.LOST_DEADLINE                      # the worker's conservative local view says lost...
    res = run_outcome(lambda: write_complete(factory, jid, "w1", att, OUTPUT), lambda: observe_job(factory, jid),
                      "w1", att, budget_seconds=5)
    assert res.kind is Kind.APPLIED                                  # ...but the database still accepts its one outcome offer
    with session_scope(factory) as s:
        assert s.scalar(select(Job.status).where(Job.id == jid)) == "succeeded"
        assert s.scalar(text("SELECT count(*) FROM result WHERE job_id=:i"), {"i": jid}) == 1


def test_after_a_real_reclaim_the_same_offer_is_refused_and_stores_nothing(factory, graph, clock):
    jid, att = running_job(factory, graph)
    set_lease(factory, jid, 120)
    with session_scope(factory) as s:
        reclaim_expired(s, jid, "w2", LEASE)
    res = run_outcome(lambda: write_complete(factory, jid, "w1", att, OUTPUT), lambda: observe_job(factory, jid),
                      "w1", att, budget_seconds=5)
    assert res.kind is Kind.REFUSED
    with session_scope(factory) as s:
        assert s.scalar(text("SELECT count(*) FROM result WHERE job_id=:i"), {"i": jid}) == 0
        assert s.scalar(select(Job.status).where(Job.id == jid)) == "running"


# --- the thread -----------------------------------------------------------------------------------------------
def test_the_real_thread_extends_the_lease_with_its_own_connection_and_stops(factory, graph, monkeypatch):
    jid, att = running_job(factory, graph)
    pids = set()
    real = lease_mod.heartbeat

    def spy(session, *a, **kw):
        pids.add(session.scalar(text("SELECT pg_backend_pid()")))
        return real(session, *a, **kw)
    monkeypatch.setattr(lease_mod, "heartbeat", spy)
    k = LeaseKeeper(jid, "w1", att, 3.0, 1.0, factory, AttemptGuard(), claim_sent_at=time.monotonic())
    executor_session = factory()                                     # stands in for the executor's own connection
    executor_pid = executor_session.scalar(text("SELECT pg_backend_pid()"))
    k.start()
    try:
        deadline = time.monotonic() + 15

        def wait_for(n):
            while k.heartbeats_ok < n:
                assert time.monotonic() < deadline, f"keeper made {k.heartbeats_ok} heartbeats (failed {k.heartbeats_failed})"
                time.sleep(0.05)
        wait_for(1)
        first = lease_of(factory, jid)               # (the claim's 60 s lease was replaced by the keeper's 3 s one)
        wait_for(3)
        assert lease_of(factory, jid) > first, "successive heartbeats must move the database lease forward"
    finally:
        assert k.stop(5)
        executor_session.close()
    assert pids and executor_pid not in pids, "the keeper must not share the executor's backend connection"
    n = k.heartbeats_ok
    time.sleep(1.5)                                                  # (only to give a would-be zombie thread time to act)
    assert k.heartbeats_ok == n, "no heartbeat after stop()"


def test_the_thread_exits_by_itself_once_the_attempt_is_lost(factory, graph, around_heartbeat):
    jid, att = running_job(factory, graph)
    k = LeaseKeeper(jid, "w1", att, 3.0, 1.0, factory, AttemptGuard(), claim_sent_at=time.monotonic())
    set_lease(factory, jid, 5)
    with session_scope(factory) as s:
        reclaim_expired(s, jid, "w2", 60)
    k.start()
    deadline = time.monotonic() + 15
    while k.state is not LeaseState.LOST_FENCED:
        assert time.monotonic() < deadline
        time.sleep(0.05)
    k._thread.join(5)
    assert not k._thread.is_alive()
    assert around_heartbeat["calls"] == 1


def test_a_keeper_refuses_an_interval_that_could_lose_the_lease_to_one_missed_beat(factory, graph, clock):
    jid, att = running_job(factory, graph)
    with pytest.raises(ValueError):
        LeaseKeeper(jid, "w1", att, 60, 25, factory, AttemptGuard(), claim_sent_at=0.0, clock=clock)
