"""Component 6, P5: expired-lease recovery (real PostgreSQL; the real pipeline for reclaim-and-run).

Navigation:
  cap path           a job at its attempt cap is failed with NO slot, even while the slot is busy
  reclaim-and-run    a reclaimed job is run by the reclaimer exactly once; one reclaim per pass; a busy slot declines
  concurrency        eight concurrent recovery passes reclaim an expired job exactly once
  late owners        a lapsed original is refused after a reclaim
  independence       a blocked publisher (a dead Kafka) does not delay recovery
  database errors    a lost round, not a crash; back-off up to 4x
  unconfirmed        an unconfirmed reclaim is adopted, not repeated
"""
import threading
from dataclasses import replace

import pytest
from sqlalchemy import text
import psycopg.errors as pge
from sqlalchemy.exc import OperationalError

from core.config import WorkerSettings
from core.db.session import get_engine, session_scope
from core.services.errors import StaleClaim
from core.services.job_state import claim
from core.worker.dispatcher import Dispatcher
from core.worker.outcomes import write_complete
from core.worker.pipeline import PipelineDeps, Result, run_attempt
from core.worker.recovery import Recovery
from core.worker.slot import WorkSlot
from tests.invariants.test_job_retry_schema import set_lease
from tests.invariants.test_jobs import OUTPUT, factory, graph, new_job, secret_key  # noqa: F401  (fixtures)
from tests.invariants.test_worker_pipeline import Counting, row
from tests.worker_support import FakeClock, Faults, build_world, faulty_factory, seed_obs

S = replace(WorkerSettings(), recovery_batch=10)


def expired_running(factory, jid, worker="dead", attempts=1, ago=30):
    """A job claimed `attempts` times by a worker that then died: running, lease expired."""
    for i in range(attempts):
        with session_scope(factory) as s:
            claim(s, jid, worker + str(i), 60)
        if i < attempts - 1:
            set_lease(factory, jid, 30)
            with session_scope(factory) as s:
                from core.services.job_state import reclaim_expired
                reclaim_expired(s, jid, worker + str(i + 1), 60)
    set_lease(factory, jid, ago)


class Runner:
    """Records what recovery hands over, runs nothing, and releases the slot like the executor would."""
    def __init__(self):
        self.attempts = []

    def __call__(self, att, release):
        self.attempts.append(att)
        release()


def recovery(factory, slot=None, runner=None, worker="r1", settings=S, **kw):
    return Recovery(factory, slot or WorkSlot(), settings, worker, runner or Runner(), **kw)


# --- the cap path -----------------------------------------------------------------------------------------------------------
def test_a_job_at_its_cap_is_failed_without_taking_the_slot_even_when_the_slot_is_busy(factory, graph):
    jid = new_job(factory, graph, max_attempts=2)
    expired_running(factory, jid, attempts=2)
    slot = WorkSlot()
    assert slot.try_acquire("consumer")                                            # saturated with another job
    runner = Runner()
    rep = recovery(factory, slot, runner).run_once()
    assert (rep.failed_at_cap, rep.reclaimed, rep.declined_busy) == (1, 0, 0) and runner.attempts == []
    with session_scope(factory) as s:
        r = s.execute(text("SELECT status, failure_code, attempt_count FROM job WHERE id=:i"), {"i": jid}).one()
    assert tuple(r) == ("failed", "max_attempts_exceeded", 2)
    assert slot.owner == "consumer"                                                # the slot was never touched


# --- reclaim and run ----------------------------------------------------------------------------------------------------------
def test_a_busy_slot_declines_reclaim_and_the_job_waits(factory, graph):
    jid = new_job(factory, graph)
    expired_running(factory, jid)
    slot = WorkSlot()
    slot.try_acquire("consumer")
    runner = Runner()
    rep = recovery(factory, slot, runner).run_once()
    assert (rep.reclaimed, rep.declined_busy) == (0, 1) and runner.attempts == []
    with session_scope(factory) as s:
        assert s.scalar(text("SELECT attempt_count FROM job WHERE id=:i"), {"i": jid}) == 1       # untouched: no attempt consumed
    slot.release("consumer")
    assert recovery(factory, slot, runner).run_once().reclaimed == 1               # and it is picked up once the slot frees


def test_one_reclaim_and_run_per_pass_and_the_slot_is_released_by_the_runner(factory, graph):
    ids = [new_job(factory, graph) for _ in range(3)]
    for j in ids:
        expired_running(factory, j)
    slot, runner = WorkSlot(), Runner()
    rec = recovery(factory, slot, runner)
    assert rec.run_once().reclaimed == 1 and len(runner.attempts) == 1 and not slot.busy
    assert [rec.run_once().reclaimed for _ in range(2)] == [1, 1] and len(runner.attempts) == 3
    assert {a.job_id for a in runner.attempts} == set(ids)
    assert all(a.attempt == 2 and a.worker == "r1" and a.claim_sent_at is not None for a in runner.attempts)


def test_the_oldest_expiry_is_recovered_first(factory, graph):
    old, new = new_job(factory, graph), new_job(factory, graph)
    expired_running(factory, new, ago=10)
    expired_running(factory, old, ago=500)
    runner = Runner()
    recovery(factory, runner=runner).run_once()
    assert [a.job_id for a in runner.attempts] == [old]


def test_a_job_whose_owner_came_back_is_left_alone(factory, graph):
    jid = new_job(factory, graph)
    expired_running(factory, jid)
    class Late(Runner):
        pass
    runner = Runner()
    rec = recovery(factory, runner=runner)
    with session_scope(factory) as s:
        s.execute(text("SET LOCAL session_replication_role = replica"))
        s.execute(text("UPDATE job SET lease_expires_at = now() + interval '1 minute' WHERE id=:i"), {"i": jid})   # heartbeat won
    assert rec.run_once().reclaimed == 0 and runner.attempts == []


def test_a_job_whose_owner_heartbeated_after_the_list_was_read_is_skipped_without_touching_the_slot(factory, graph, monkeypatch):
    """The window between find_expired and acting: the owner's heartbeat arrives. Recovery re-reads the job and moves on
    (it must not even count the busy slot against a job that is no longer expired)."""
    import core.worker.recovery as rec_mod
    jid = new_job(factory, graph)
    with session_scope(factory) as s:
        claim(s, jid, "alive", 3600)                                                  # a long, valid lease
    monkeypatch.setattr(rec_mod, "find_expired", lambda sess, limit: [jid])           # the stale list
    slot = WorkSlot()
    slot.try_acquire("consumer")
    runner = Runner()
    rep = recovery(factory, slot, runner).run_once()
    assert (rep.expired_seen, rep.reclaimed, rep.declined_busy, rep.failed_at_cap) == (1, 0, 0, 0) and runner.attempts == []


def test_a_reclaimed_job_is_run_by_the_reclaimer_and_completes_exactly_once(factory, user_db):
    seed_obs(user_db)
    w = build_world(factory, user_db)
    jid = w.submit()
    expired_running(factory, jid, worker="crashed")
    clock = FakeClock()
    done = {}

    def runner(att, release):
        try:
            deps = PipelineDeps(factory=factory, keeper_factory=factory, settings=S, clock=clock, start_keeper=False,
                                connector_factory=Counting(), sleep=lambda s_: None)
            done["res"] = run_attempt(att, deps)
        finally:
            release()
    rep = recovery(factory, runner=runner, clock=clock).run_once()
    assert rep.reclaimed == 1 and done["res"].result is Result.SUCCEEDED
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.results) == ("succeeded", 2, 1)
    # the lapsed original, arriving late, is refused and stores nothing
    with pytest.raises(StaleClaim):
        with session_scope(factory):
            write_complete(factory, jid, "crashed0", 1, OUTPUT)
    assert row(factory, jid).results == 1


# --- concurrency -----------------------------------------------------------------------------------------------------------------
def test_eight_concurrent_recovery_passes_reclaim_an_expired_job_exactly_once(factory, graph):
    jid = new_job(factory, graph)
    expired_running(factory, jid)
    runners = [Runner() for _ in range(8)]
    recs = [recovery(factory, WorkSlot(), runners[i], worker=f"r{i}") for i in range(8)]
    barrier = threading.Barrier(8)
    reports = [None] * 8

    def go(i):
        barrier.wait()
        reports[i] = recs[i].run_once()
    ts = [threading.Thread(target=go, args=(i,)) for i in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert sum(r.reclaimed for r in reports) == 1 and sum(len(r.attempts) for r in runners) == 1
    with session_scope(factory) as s:
        assert s.scalar(text("SELECT attempt_count FROM job WHERE id=:i"), {"i": jid}) == 2        # one reclaim: one attempt


def test_concurrent_cap_failures_fail_the_job_once(factory, graph):
    jid = new_job(factory, graph, max_attempts=1)
    expired_running(factory, jid)
    recs = [recovery(factory, WorkSlot(), worker=f"r{i}") for i in range(8)]
    barrier = threading.Barrier(8)
    reports = []

    def go(i):
        barrier.wait()
        reports.append(recs[i].run_once())
    ts = [threading.Thread(target=go, args=(i,)) for i in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert sum(r.failed_at_cap for r in reports) == 1


# --- independence from Kafka -------------------------------------------------------------------------------------------------------
def test_a_blocked_publisher_does_not_delay_recovery(factory, graph):
    new_job(factory, graph)                                                        # an announce candidate
    jid = new_job(factory, graph)
    expired_running(factory, jid)
    entered, release = threading.Event(), threading.Event()

    class Blocking:                                                                # a Kafka that never answers
        def publish(self, job_id):
            entered.set()
            release.wait(30)
            from core.api.publisher import PublishFailed
            raise PublishFailed()
    d = Dispatcher(factory, Blocking(), replace(S, first_announce_grace_seconds=0.0))
    t = threading.Thread(target=d.run_once, daemon=True)
    t.start()
    try:
        assert entered.wait(10), "the dispatcher never reached the publisher"
        runner = Runner()
        rep = recovery(factory, runner=runner).run_once()                         # the dispatcher thread is blocked right now
        assert t.is_alive() and rep.reclaimed == 1 and [a.job_id for a in runner.attempts] == [jid]
    finally:
        release.set()
        t.join(10)


# --- database errors, back-off, budget -----------------------------------------------------------------------------------------------
def test_a_lost_connection_is_a_lost_round_and_the_delay_backs_off_to_at_most_four_times(factory, graph):
    class Broken:
        def __call__(self):
            raise OperationalError("SELECT", None, pge.OperationalError("lost"), connection_invalidated=True)
    rec = recovery(Broken(), rng=__import__("random").Random(3))
    delays = []
    for _ in range(6):
        assert rec.run_once().stopped_by == "db_error"
        delays.append(rec.next_delay())
    base = S.recovery_interval_seconds
    assert delays[0] > base * 1.2 and max(delays) <= base * 4 * 1.2 + 1e-9 and delays[-1] >= base * 4 * 0.8


def test_the_delay_returns_to_normal_after_a_good_pass(factory, graph):
    rec = recovery(factory, rng=__import__("random").Random(3))
    rec._bad = 3
    assert rec.run_once().stopped_by == "done"
    assert rec.next_delay() <= S.recovery_interval_seconds * 1.2 + 1e-9


def test_a_programming_error_is_not_swallowed():
    class Boom:
        def __call__(self):
            raise ZeroDivisionError("bug")
    with pytest.raises(ZeroDivisionError):
        recovery(Boom()).run_once()


def test_the_pass_stops_at_its_time_budget(factory, graph):
    """The budget bounds the scan of reclaim candidates (here every candidate is declined because the slot is busy and
    each step costs 30 s of fake time)."""
    for _ in range(5):
        expired_running(factory, new_job(factory, graph))
    clock = FakeClock()
    slot = WorkSlot()
    slot.try_acquire("consumer")
    rep = recovery(factory, slot, clock=clock, beacon=lambda: clock.advance(30.0),
                   settings=replace(S, recovery_cycle_budget_seconds=50.0)).run_once()
    assert rep.stopped_by == "budget" and rep.declined_busy < 5


# --- unconfirmed reclaim ---------------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("mode, attempts_expected", [("after", 2), ("before", 2)])
def test_an_unconfirmed_reclaim_is_adopted_or_repeated_but_costs_one_attempt(factory, graph, db_url, mode, attempts_expected):
    jid = new_job(factory, graph)
    expired_running(factory, jid)
    faults = Faults()
    ff = faulty_factory(get_engine(db_url), faults)
    faults.arm(mode, skip=3)                    # the at-cap query, find_expired and observe_job commit normally; the RECLAIM's does not
    runner = Runner()
    rep = Recovery(ff, WorkSlot(), S, "r1", runner).run_once()
    assert faults.fired == 1 and rep.reclaimed == 1 and [a.attempt for a in runner.attempts] == [attempts_expected]
    with session_scope(factory) as s:
        r = s.execute(text("SELECT status, claimed_by, attempt_count FROM job WHERE id=:i"), {"i": jid}).one()
    assert tuple(r) == ("running", "r1", attempts_expected)
