"""Component 6, P5: the dispatcher (Q1 recovery and retry release). Real PostgreSQL; a fake publisher, then a real broker.

Navigation:
  announcing          grace for a fresh job, once per interval, interval growth, a due retry at once
  failure handling    a failed publish keeps its mark; a dead broker never loses a job; the circuit stops a cycle
  bounded cycle       batch, budget, circuit: a cycle's duration is bounded; nothing is marked without being attempted
  fair order          200 jobs: every job is announced once before any is announced twice
  unconfirmed marks   publish anyway; a duplicate message is the price, never a lost job
  database errors     a deadlock or lost connection is a lost round, not a crash
  Q1 end to end       the API (real KafkaJobPublisher, dead address) accepts a job; a real dispatcher announces it on a real
                      broker; the message parses back to the job id
"""
import threading
import time
import uuid
from dataclasses import replace

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
import psycopg.errors as pge

from core.api import ApiDeps, create_app
from core.api.kafka_publisher import KafkaJobPublisher
from core.api.publisher import PublishFailed
from core.config import WorkerSettings
from core.db.session import get_engine, session_scope
from core.services.job_state import requeue
from core.worker.dispatcher import Dispatcher
from core.worker.messages import parse_message
from tests.conftest import read_topic
from tests.invariants.test_api_phase_b import env, job_body, register, secret_key as api_secret_key  # noqa: F401
from tests.invariants.test_job_retry_schema import backdate_available, fail_it, put_announcement
from tests.invariants.test_jobs import factory, graph, new_job, secret_key  # noqa: F401  (fixtures)
from tests.worker_support import FakeClock, Faults, faulty_factory

S0 = replace(WorkerSettings(), first_announce_grace_seconds=0.0, republish_after_seconds=60.0, republish_cap_seconds=900.0)


class FakePublisher:
    def __init__(self, fail=lambda n: False, on_publish=None):
        self.published, self.fail, self.on_publish, self.calls = [], fail, on_publish, 0

    def publish(self, job_id):
        self.calls += 1
        if self.on_publish:
            self.on_publish(job_id)
        if self.fail(self.calls):
            raise PublishFailed()
        self.published.append(job_id)


def dispatcher(factory, pub, settings=S0, clock=None, **kw):
    return Dispatcher(factory, pub, settings, clock=clock or FakeClock(), **kw)


def marks(factory):
    with session_scope(factory) as s:
        return {str(r[0]): r[1] for r in s.execute(text("SELECT job_id, announce_count FROM job_announcement"))}


# --- announcing ------------------------------------------------------------------------------------------------------
def test_a_fresh_job_waits_out_the_grace_then_is_announced_once(factory, graph):
    jid = new_job(factory, graph)
    pub = FakePublisher()
    d = dispatcher(factory, pub, replace(S0, first_announce_grace_seconds=3600.0))
    assert d.run_once().announced == 0 and pub.published == []                    # the API's own publish is the normal path
    d = dispatcher(factory, pub)
    rep = d.run_once()
    assert (rep.announced, rep.stopped_by) == (1, "idle") and pub.published == [str(jid)]
    assert dispatcher(factory, pub).run_once().announced == 0                   # announced recently: not again
    assert marks(factory) == {str(jid): 1}


def test_a_job_is_announced_again_only_after_its_interval_and_the_interval_grows(factory, graph):
    jid = new_job(factory, graph)
    backdate_available(factory, jid, seconds=100_000)
    pub = FakePublisher()
    put_announcement(factory, jid, 30, 1)                                          # announced 30 s ago, interval 60 s
    assert dispatcher(factory, pub).run_once().announced == 0
    put_announcement(factory, jid, 61, 1)
    assert dispatcher(factory, pub).run_once().announced == 1
    assert marks(factory)[str(jid)] == 2                                           # the count grew: the next interval is 120 s
    put_announcement(factory, jid, 100, 2)
    assert dispatcher(factory, pub).run_once().announced == 0
    put_announcement(factory, jid, 121, 2)
    assert dispatcher(factory, pub).run_once().announced == 1


def test_a_retry_that_is_due_is_announced_immediately_whatever_the_grace(factory, graph):
    jid = new_job(factory, graph)
    fail_it(factory, jid)
    with session_scope(factory) as s:
        requeue(s, jid, 600)
    pub = FakePublisher()
    d = dispatcher(factory, pub, replace(S0, first_announce_grace_seconds=3600.0))
    assert d.run_once().announced == 0                                             # not due yet
    backdate_available(factory, jid)
    assert d.run_once().announced == 1 and pub.published == [str(jid)]


def test_a_retry_generation_is_announced_at_once_even_after_many_announcements(factory, graph):
    jid = new_job(factory, graph)
    backdate_available(factory, jid, 100_000)
    put_announcement(factory, jid, 5, 900)                                         # a huge count from the first generation
    fail_it(factory, jid)
    with session_scope(factory) as s:
        requeue(s, jid, 0)
    backdate_available(factory, jid, 1)                                            # the retry became available after the mark
    pub = FakePublisher()
    assert dispatcher(factory, pub, replace(S0, republish_after_seconds=3600.0, republish_cap_seconds=3600.0)).run_once().announced == 1
    assert marks(factory)[str(jid)] == 1                                           # and the count restarted


# --- failure handling ----------------------------------------------------------------------------------------------------
def test_a_failed_publish_keeps_its_mark_and_the_job_stays_queued_for_a_later_cycle(factory, graph):
    jid = new_job(factory, graph)
    pub = FakePublisher(fail=lambda n: True)
    rep = dispatcher(factory, pub).run_once()
    assert (rep.announced, rep.publish_failed) == (0, 1)
    assert marks(factory) == {str(jid): 1}
    with session_scope(factory) as s:
        assert s.scalar(text("SELECT status FROM job WHERE id=:i"), {"i": jid}) == "queued"      # never lost
    put_announcement(factory, jid, 61, 1)
    ok = FakePublisher()
    assert dispatcher(factory, ok).run_once().announced == 1 and ok.published == [str(jid)]


def test_two_consecutive_failures_open_the_circuit_and_nothing_is_marked_without_a_publish_attempt(factory, graph):
    for _ in range(10):
        new_job(factory, graph)
    pub = FakePublisher(fail=lambda n: True)
    rep = dispatcher(factory, pub).run_once()
    assert (rep.publish_failed, rep.stopped_by) == (2, "circuit") and pub.calls == 2
    assert len(marks(factory)) == 2, "a job was marked that was never offered to the publisher"


def test_a_success_resets_the_failure_streak(factory, graph):
    for _ in range(8):
        new_job(factory, graph)
    pub = FakePublisher(fail=lambda n: n % 2 == 1)                                 # fail, ok, fail, ok, ...: never two in a row
    rep = dispatcher(factory, pub, replace(S0, dispatch_batch=8)).run_once()
    assert rep.stopped_by == "batch" and (rep.announced, rep.publish_failed) == (4, 4)


def test_the_batch_limit_bounds_a_cycle(factory, graph):
    for _ in range(12):
        new_job(factory, graph)
    rep = dispatcher(factory, FakePublisher(), replace(S0, dispatch_batch=5)).run_once()
    assert (rep.announced, rep.stopped_by) == (5, "batch")


def test_the_time_budget_bounds_a_cycle_whatever_each_publish_costs(factory, graph):
    for _ in range(30):
        new_job(factory, graph)
    clock = FakeClock()
    pub = FakePublisher(on_publish=lambda j: clock.advance(5.0))                   # every publish costs its full 5 s deadline
    rep = dispatcher(factory, pub, replace(S0, dispatch_batch=50, dispatch_cycle_budget_seconds=15.0), clock).run_once()
    assert (rep.announced, rep.stopped_by) == (3, "budget")                        # 15 s / 5 s, not 50 x 5 s = 250 s


def test_the_next_delay_backs_off_while_kafka_fails_and_recovers_afterwards(factory, graph):
    new_job(factory, graph)
    new_job(factory, graph)
    pub = FakePublisher(fail=lambda n: n <= 100)
    s = replace(S0, republish_after_seconds=0.0, republish_cap_seconds=0.0)       # re-pick the jobs every cycle: Kafka keeps failing
    d = dispatcher(factory, pub, s, rng=__import__("random").Random(7))
    delays = []
    for _ in range(6):
        assert d.run_once().stopped_by == "circuit"
        delays.append(d.next_delay())
        time.sleep(0.01)
    base = S0.dispatch_interval_seconds
    assert delays[0] >= base * 0.8 * 2 - 1e-9, delays                                # already backed off after the first bad cycle
    assert max(delays) <= 60 * 1.2 + 1e-9 and delays[-1] >= 60 * 0.8 - 1e-9, delays  # and capped at 60 s (+-20 %)
    pub.fail = lambda n: False
    for _ in range(3):
        time.sleep(0.01)
        d.run_once()
    assert d.next_delay() <= base * 1.2 + 1e-9, "the delay must return to the normal interval once publishing works"


def put_announcement_all(factory):
    with session_scope(factory) as s:
        s.execute(text("SET LOCAL session_replication_role = replica"))
        s.execute(text("UPDATE job_announcement SET announced_at = now() - interval '1 hour'"))


def test_a_dead_real_broker_never_loses_a_job(factory, graph):
    jid = new_job(factory, graph)
    pub = KafkaJobPublisher("127.0.0.1:1", "t.dead", timeout_seconds=1.0)
    try:
        rep = dispatcher(factory, pub).run_once()
    finally:
        pub.close(timeout=1)
    assert rep.announced == 0 and rep.publish_failed >= 1 and pub.unconfirmed >= 1
    with session_scope(factory) as s:
        assert s.scalar(text("SELECT status FROM job WHERE id=:i"), {"i": jid}) == "queued"


# --- fairness ----------------------------------------------------------------------------------------------------------------
def test_every_job_is_announced_once_before_any_is_announced_twice(factory, graph):
    ids = {str(new_job(factory, graph)) for _ in range(40)}
    pub = FakePublisher()
    s = replace(S0, dispatch_batch=5, republish_after_seconds=0.0, republish_cap_seconds=0.0)
    for _ in range(8):                                                             # 8 cycles x 5 = 40 announcements
        dispatcher(factory, pub, s).run_once()
        time.sleep(0.01)
    assert len(pub.published) == 40 and set(pub.published) == ids and len(set(pub.published)) == 40, \
        "some job was announced twice before every job was announced once"
    for _ in range(8):                                                             # and the second round is complete too
        dispatcher(factory, pub, s).run_once()
        time.sleep(0.01)
    from collections import Counter
    assert set(Counter(pub.published).values()) == {2}


# --- unconfirmed marks and database errors -------------------------------------------------------------------------------------
@pytest.mark.parametrize("mode", ["after", "before"])
def test_an_unconfirmed_mark_still_publishes(factory, graph, db_url, mode):
    jid = new_job(factory, graph)
    faults = Faults()
    ff = faulty_factory(get_engine(db_url), faults)
    faults.arm(mode)
    pub = FakePublisher()
    rep = dispatcher(ff, pub).run_once()
    assert faults.fired == 1 and rep.announced >= 1 and set(pub.published) == {str(jid)}
    if mode == "after":                                                            # the mark was durable: announced exactly once
        assert pub.published == [str(jid)] and marks(factory) == {str(jid): 1}
    else:                                                                          # rolled back: unmarked, so the SAME cycle announces
        assert len(pub.published) == 2 and marks(factory) == {str(jid): 1}         # it again: a duplicate message, never a lost job


def test_a_deadlock_or_lost_connection_is_a_lost_round_not_a_crash(factory, graph):
    new_job(factory, graph)

    class Broken:
        def __init__(self, exc):
            self.exc = exc

        def __call__(self):
            raise self.exc
    for exc in (OperationalError("SELECT", None, pge.DeadlockDetected("deadlock detected")),
                OperationalError("SELECT", None, pge.OperationalError("server closed the connection"), connection_invalidated=True)):
        d = dispatcher(Broken(exc), FakePublisher())
        rep = d.run_once()
        assert (rep.announced, rep.stopped_by) == (0, "db_error")
        assert d.next_delay() > S0.dispatch_interval_seconds * 0.8                 # and the next cycle is delayed


def test_a_programming_error_is_not_swallowed(factory, graph):
    class Boom:
        def __call__(self):
            raise ZeroDivisionError("bug")
    with pytest.raises(ZeroDivisionError):
        dispatcher(Boom(), FakePublisher()).run_once()


def test_stop_is_honoured_between_jobs(factory, graph):
    for _ in range(6):
        new_job(factory, graph)
    stop = threading.Event()
    pub = FakePublisher(on_publish=lambda j: stop.set())
    rep = dispatcher(factory, pub, stop_event=stop).run_once()
    assert (rep.announced, rep.stopped_by) == (1, "stop")


def test_the_beacon_is_stamped_around_every_sub_operation(factory, graph):
    for _ in range(3):
        new_job(factory, graph)
    stamps = []
    dispatcher(factory, FakePublisher(), beacon=lambda: stamps.append(1)).run_once()
    assert len(stamps) >= 3 * 3                                                    # before the pick, before and after the publish


# --- Q1 end to end ---------------------------------------------------------------------------------------------------------------
def test_Q1_a_job_whose_publish_was_never_confirmed_is_announced_by_the_dispatcher(env, kafka_bootstrap, jobs_topic, api_secret_key):
    """The API (real KafkaJobPublisher at a DEAD address) commits the job, the publish is not confirmed, the job stays
    queued; a dispatcher with a live broker announces it; the real message parses back to the job id."""
    from fastapi.testclient import TestClient
    ids = register(env, suffix="q1")
    dead = KafkaJobPublisher("127.0.0.1:1", jobs_topic, timeout_seconds=1.0)
    api = TestClient(create_app(ApiDeps(session_factory=env.factory, publisher=dead)), raise_server_exceptions=False)
    try:
        r = api.post("/v1/jobs", json=job_body(ids), headers={"Idempotency-Key": "q1-key"})
        assert r.status_code in (200, 201, 202), r.text
        job_id = r.json()["id"]
    finally:
        dead.close(timeout=1)
    assert dead.unconfirmed == 1
    with session_scope(env.factory) as s:
        assert s.scalar(text("SELECT status FROM job WHERE id=:i"), {"i": uuid.UUID(job_id)}) == "queued"
    live = KafkaJobPublisher(kafka_bootstrap, jobs_topic, timeout_seconds=10.0)
    try:
        rep = Dispatcher(env.factory, live, S0, clock=time.monotonic).run_once()
    finally:
        assert live.close(timeout=5) == 0
    assert (rep.announced, rep.stopped_by) == (1, "idle")
    got = read_topic(kafka_bootstrap, jobs_topic, expected=1)
    assert [str(parse_message(v)) for _, v in got] == [job_id] and [k for k, _ in got] == [job_id.encode()]
