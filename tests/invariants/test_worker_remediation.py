"""Component 6 remediation: one regression test (or more) per finding of the independent review (A1-A8, B1-B3).

Every A/B/V regression test here was first run against the PRESERVED BASELINE (the implementation before the
remediation) and failed for the reason named in its docstring. The X3 and K1 tests were run against the code before the
final fixes: the regression tests failed as intended, the new-behaviour tests failed because the behaviour was new, and the
client-property and control tests passed. The evidence is recorded in v1/component6plan.md. Tests use stable public
behaviour (job rows, committed offsets, commit requests, timings) so they run against both versions.

Navigation:
  A1  a pause issued for one partition must always have a resume path (real broker + scripted)
  A2  Statloom database failures in the claim path are holds, never handler errors; no error ever acknowledges a message
  A3  liveness bounds include reconciliation; reconciliation is shutdown-aware; the shutdown deadline starts at the request
  A4  recovery takes no new work once shutdown begins; an in-flight recovery claim is handed back, not stranded
  A5  an adopted claim's local deadline comes from the database's lease, never from "now"; an expired lease is not adopted
  A6  cleanup has one shared deadline; a hung cleanup step does not force an exit or mislabel it
  A7  jobs at their cap are failed even when the recovery batch is full of reclaimable jobs and no slot is free
  A8  a commit answer from an earlier generation never decides the current generation's bookkeeping
  B1  an unanswered commit never blocks later commits
  B2  no acknowledgement advances past a delivered-but-unprocessed offset (even with a stale delivery)
  B3  connection-pool exhaustion is an infrastructure failure, never a permanent job failure
  X3  commit answers can arrive in ANY order (experiment X3): each is matched to its own request by a metadata token;
      a missing, unknown or inconsistent token decides nothing; the record of outstanding requests is bounded
  K1  a lease keeper that outlives its attempt keeps the database pools from being disposed until it has ended
"""
import io
import json
import threading
import time
import uuid
from dataclasses import replace

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from core.api.kafka_publisher import ensure_topic
from core.config import KafkaSettings, WorkerSettings, load_worker_settings
from core.db.session import session_scope
from core.logging import configure_logging
from core.services.job_state import claim
from core.worker.consumer import JobConsumer, State
from core.worker.pipeline import AttemptResult, PipelineDeps, Result, run_attempt
from core.worker.reconcile import ClaimKind, claim_reconciled, observe_job
from core.worker.recovery import Recovery
from core.worker.runtime import Worker
from core.worker.slot import WorkSlot
from tests.fake_kafka import FakeKafka, Msg
from tests.invariants.test_job_retry_schema import set_lease
from tests.invariants.test_jobs import factory, graph, new_job, secret_key  # noqa: F401  (fixtures)
from tests.invariants.test_worker_consumer import Running, committed, produce
from tests.invariants.test_worker_consumer_machine import FakeExecutor, finish_one, job_msg, make_rig, ok, pump, status
from tests.invariants.test_worker_pipeline import Counting, row
from tests.pg_fault_proxy import PgFaultProxy
from tests.worker_procs import FAST, free_port, wait_for
from tests.worker_support import FakeClock, build_world, claim_attempt, seed_obs

pytestmark = pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")


@pytest.fixture
def world(factory, user_db):
    seed_obs(user_db)
    return build_world(factory, user_db)


@pytest.fixture
def topic(kafka_bootstrap):
    name = f"rm.{uuid.uuid4().hex[:10]}"
    ensure_topic(kafka_bootstrap, name, 1, 1)
    return name


def definite_db_error(sqlstate="53300"):
    """What psycopg raises when Postgres refuses a connection with a SQLSTATE (e.g. too_many_connections)."""
    import psycopg.errors as pge
    cls = {"53300": pge.TooManyConnections, "28P01": pge.InvalidPassword}[sqlstate]
    return OperationalError("connect", None, cls("server refused the connection"))


# ===== A1 =========================================================================================================
class _RacingClient:
    """Delegates to a REAL confluent_kafka Consumer (whose methods are read-only), but lets a test act inside poll()."""
    def __init__(self, real, after_poll):
        self._real, self._after_poll = real, after_poll

    def poll(self, timeout):
        m = self._real.poll(timeout)
        if m is not None and m.error() is None:
            self._after_poll(m)
        return m

    def __getattr__(self, name):
        return getattr(self._real, name)


def test_A1_real_broker_a_message_returned_while_recovery_briefly_held_the_slot_is_processed(kafka_bootstrap, topic, world, factory):
    """Recovery takes the slot DURING poll and releases it before the next step (a reclaim that found nothing to do).
    Baseline: the partition paused by the rewind is never resumed, so the job never runs."""
    from confluent_kafka import Consumer
    jid = world.submit()
    g = f"g.{uuid.uuid4().hex[:8]}"
    state = {"armed": True, "held": False}
    holder = {}

    def after_poll(m):
        if state["armed"]:
            state["armed"] = False
            state["held"] = holder["w"].slot.try_acquire("recovery")     # recovery grabbed the slot while poll was running
    w = Running(kafka_bootstrap, topic, g, factory, consumer_factory=lambda cfg: _RacingClient(Consumer(cfg), after_poll))
    holder["w"] = w
    real_handle = w.consumer._handle_message

    def handle_then_release(msg):
        real_handle(msg)
        if state["held"]:
            state["held"] = False
            w.slot.release("recovery")                                # ...and let it go before the next step
    w.consumer._handle_message = handle_then_release
    produce(kafka_bootstrap, topic, [jid])
    with w:
        wait_for(lambda: row(factory, jid).status == "succeeded", "the returned message to be processed", timeout=40,
                 diag=lambda: f"armed={state['armed']} job={row(factory, jid)} state={w.consumer.state}")
    assert not state["armed"], "the race was not exercised"


def test_A1_real_broker_a_handler_exception_does_not_leave_the_partition_paused_forever(kafka_bootstrap, topic, world, factory,
                                                                                        monkeypatch):
    import core.worker.consumer as cm
    real = cm.claim_reconciled
    calls = {"n": 0}

    def flaky(*a, **k):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("an unexpected handler failure")
        return real(*a, **k)
    monkeypatch.setattr(cm, "claim_reconciled", flaky)
    jid = world.submit()
    g = f"g.{uuid.uuid4().hex[:8]}"
    produce(kafka_bootstrap, topic, [jid])
    with Running(kafka_bootstrap, topic, g, factory) as w:
        wait_for(lambda: row(factory, jid).status == "succeeded", "the job to run after the handler error", timeout=60,
                 diag=lambda: f"calls={calls} job={row(factory, jid)} state={w.consumer.state}")
        wait_for(lambda: committed(kafka_bootstrap, topic, g) == 1, "the commit after the outcome")
    assert calls["n"] >= 2


def test_A1_scripted_a_rewind_while_not_busy_is_followed_by_a_resume(factory, graph):
    rig = make_rig(factory, graph)
    jid = new_job(factory, graph)
    real_poll = rig.fk.poll
    armed = {"v": True}

    def racing_poll(t):
        m = real_poll(t)
        if m is not None and armed["v"]:
            armed["v"] = False
            rig.slot.try_acquire("recovery")
        return m
    rig.fk.poll = racing_poll
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 1)                                                  # delivered, recovery holds the slot: returned and paused
    rig.slot.release("recovery")                                  # recovery found nothing to do
    pump(rig, 3)
    assert [0] in rig.fk.resume_calls, "a partition paused by a rewind must be resumed once nothing requires the pause"
    assert status(factory, jid) == ("running", "w1", 1), "the returned message must come back and be claimed"


def test_A1_scripted_a_rewind_in_the_window_after_the_post_poll_sync_is_still_resumed(factory, graph):
    """Recovery takes the slot AFTER poll returned and after the consumer re-synchronised its pauses, just before the
    handler checks whether it is busy (here: inside classify). The rewind's pause must still have a resume path."""
    rig = make_rig(factory, graph)
    jid = new_job(factory, graph)
    real_classify = rig.c.tracker.classify
    armed = {"v": True}

    def racing_classify(p, o):
        d = real_classify(p, o)
        if armed["v"]:
            armed["v"] = False
            rig.slot.try_acquire("recovery")
        return d
    rig.c.tracker.classify = racing_classify
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 1)
    assert not armed["v"] and status(factory, jid)[0] == "queued"
    rig.slot.release("recovery")
    pump(rig, 3)
    assert status(factory, jid) == ("running", "w1", 1), "the returned message must come back and be claimed"


# ===== A2 =========================================================================================================
@pytest.mark.parametrize("sqlstate", ["53300", "28P01"])
def test_A2_a_definite_database_refusal_during_a_claim_is_a_hold_not_a_handler_error(factory, graph, monkeypatch, sqlstate):
    import core.worker.reconcile as rc
    jid = new_job(factory, graph)
    rig = make_rig(factory, graph)
    real_scope = rc.session_scope
    calls = {"n": 0}

    def refusing_scope(f):
        calls["n"] += 1
        raise definite_db_error(sqlstate)
    monkeypatch.setattr(rc, "session_scope", refusing_scope)
    buf = io.StringIO()
    configure_logging("INFO", stream=buf)
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 2)
    assert rig.c.state is State.HELD_DB, "a refused database connection is an outage: hold the message"
    assert "db_hold" in buf.getvalue() and "handler_error" not in buf.getvalue(), \
        "an infrastructure failure must be classified as such (a hold), not as an unexpected handler error"
    assert rig.fk.commits == [] and status(factory, jid)[0] == "queued"
    monkeypatch.setattr(rc, "session_scope", real_scope)
    rig.clock.advance(60)
    pump(rig, 4)
    assert status(factory, jid) == ("running", "w1", 1), "the held message is processed once the database answers again"


def test_A2_an_unexpected_handler_exception_never_acknowledges_the_message_however_often_it_recurs(factory, graph, monkeypatch):
    """Baseline: three handler errors on the same (partition, offset), e.g. across rebalances, skip and ACKNOWLEDGE it."""
    import core.worker.consumer as cm
    monkeypatch.setattr(cm, "claim_reconciled", lambda *a, **k: (_ for _ in ()).throw(ZeroDivisionError("bug")))
    jid = new_job(factory, graph)
    rig = make_rig(factory, graph)
    rig.fk.deliver(job_msg(0, 0, jid))
    for _ in range(5):
        pump(rig, 2)
        rig.clock.advance(60)                                     # any back-off elapses
        rig.fk.revoke()
        rig.fk.assign(0)                                          # a rebalance redelivers from the committed offset
        pump(rig, 2)
    assert rig.fk.commits == [], "an unexpected handler exception must never justify acknowledging a message"
    assert status(factory, jid)[0] == "queued"


def test_A2_pool_exhaustion_during_a_claim_is_a_hold(factory, graph, db_url):
    jid = new_job(factory, graph)
    engine = create_engine(db_url, pool_size=1, max_overflow=0, pool_timeout=0.2)
    pf = sessionmaker(engine, expire_on_commit=False, autoflush=False)
    hog = engine.connect()                                        # the only connection is taken
    try:
        rig = make_rig(pf, graph, settings=replace(WorkerSettings(), reconcile_budget_seconds=1.0))
        buf = io.StringIO()
        configure_logging("INFO", stream=buf)
        rig.fk.deliver(job_msg(0, 0, jid))
        pump(rig, 2)
        assert rig.c.state is State.HELD_DB and rig.fk.commits == []
        assert "handler_error" not in buf.getvalue(), "pool exhaustion is infrastructure, not an unexpected handler error"
    finally:
        hog.close()
        engine.dispose()


# ===== A3 =========================================================================================================
def proxied(db_url, stmt=1.0, connect=1):
    u = make_url(db_url)
    proxy = PgFaultProxy(u.host, u.port)
    engine = create_engine(proxy.url_for(db_url), connect_args={"options": f"-c timezone=UTC -c statement_timeout={int(stmt*1000)}",
                                                                 "connect_timeout": connect}, pool_pre_ping=True,
                           pool_size=2, max_overflow=0, pool_timeout=connect)
    return proxy, engine, sessionmaker(engine, expire_on_commit=False, autoflush=False)


A3_SETTINGS = replace(WorkerSettings(), pg_connect_timeout_seconds=1.0, pg_statement_timeout_seconds=1.0,
                      pg_outcome_statement_timeout_seconds=1.0, commit_budget_seconds=1.0, reconcile_budget_seconds=12.0)


def real_time_consumer(factory_, settings, beacon=None, stop=None):
    fk, ex, slot = FakeKafka({}), FakeExecutor(), WorkSlot()

    def mk(cfg):
        fk.config = cfg
        return fk
    c = JobConsumer(bootstrap_servers="127.0.0.1:1", topic="t", group_id="g", settings=settings, factory=factory_, slot=slot,
                    executor=ex, worker="w1", consumer_factory=mk, beacon=beacon, stop_event=stop)
    c.start()
    fk.assign(0)
    c.step(0)
    return c, fk


def test_A3_the_main_loop_beacon_stays_within_its_derived_bound_while_a_claim_reconciles_against_a_dead_database(factory, graph, db_url):
    jid = new_job(factory, graph)
    proxy, engine, pf = proxied(db_url)
    stamps = []
    try:
        c, fk = real_time_consumer(pf, A3_SETTINGS, beacon=lambda: stamps.append(time.monotonic()))
        fk.deliver(job_msg(0, 0, jid))
        proxy.blackhole(True)
        proxy.drop_all()
        stamps.clear()
        start = time.monotonic()
        c.step(0)                                                 # the claim reconciles against an unreachable database
        stamps_all = [start] + stamps + [time.monotonic()]
        gap = max(b - a for a, b in zip(stamps_all, stamps_all[1:]))
        bound = A3_SETTINGS.loop_bounds(1.0)["main"]
        assert gap <= bound, f"the main loop went {gap:.1f}s without a beacon; its derived bound is {bound:.1f}s"
        assert c.state is State.HELD_DB
    finally:
        engine.dispose()
        proxy.close()


def test_A3_a_claim_reconciling_against_a_dead_database_stops_promptly_when_shutdown_is_requested(factory, graph, db_url):
    jid = new_job(factory, graph)
    proxy, engine, pf = proxied(db_url)
    stop = threading.Event()
    try:
        c, fk = real_time_consumer(pf, A3_SETTINGS, stop=stop)
        fk.deliver(job_msg(0, 0, jid))
        proxy.blackhole(True)
        proxy.drop_all()
        threading.Timer(1.5, stop.set).start()
        t0 = time.monotonic()
        c.step(0)
        took = time.monotonic() - t0
        assert took < A3_SETTINGS.reconcile_budget_seconds / 2, f"the step ignored the shutdown request for {took:.1f}s"
        assert fk.commits == []
    finally:
        engine.dispose()
        proxy.close()


@pytest.fixture
def fast_settings(monkeypatch):
    for k, v in FAST.items():
        monkeypatch.setenv(k, v)
    return replace(load_worker_settings(1.0), health_port=free_port())


def start_worker(db_url, bootstrap, topic_, settings, **kw):
    out = {"codes": []}
    w = Worker(database_url=db_url, kafka=KafkaSettings(bootstrap_servers=bootstrap, topic=topic_, partitions=1), settings=settings,
               group_id=f"g.{uuid.uuid4().hex[:6]}", install_signals=False, health_host="127.0.0.1",
               exit_fn=lambda c: out["codes"].append(c), **kw)
    t = threading.Thread(target=lambda: out.setdefault("run", w.run()), daemon=True)
    t.start()
    return w, t, out


def test_A3_the_shutdown_deadline_starts_when_shutdown_is_requested_not_when_a_blocked_claim_returns(kafka_bootstrap, topic, world,
                                                                                                   factory, db_url, fast_settings):
    u = make_url(db_url)
    proxy = PgFaultProxy(u.host, u.port)
    s = replace(fast_settings, reconcile_budget_seconds=30.0, shutdown_grace_seconds=1.0, release_budget_seconds=1.0,
                cleanup_budget_seconds=1.0)
    w, t, out = start_worker(proxy.url_for(db_url), kafka_bootstrap, topic, s, enable_dispatcher=False, enable_recovery=False)
    try:
        wait_for(lambda: w.health.readiness(), "the worker to be ready", timeout=90)
        jid = world.submit()
        proxy.blackhole(True)
        proxy.drop_all()
        produce(kafka_bootstrap, topic, [jid])
        time.sleep(3)                                             # the main loop is now inside the claim, blocked on the database
        t0 = time.monotonic()
        w.request_shutdown()
        wait_for(lambda: "run" in out or out["codes"], "the worker to finish or be forced", timeout=60)
        took = time.monotonic() - t0
        assert took <= s.hard_exit_after_seconds + 3, f"shutdown took {took:.1f}s after the request (hard deadline {s.hard_exit_after_seconds}s)"
    finally:
        proxy.close()
        t.join(30)


# ===== A4 =========================================================================================================
def test_A4_an_in_flight_recovery_claim_at_shutdown_is_handed_back_not_stranded(kafka_bootstrap, topic, world, factory, db_url,
                                                                                fast_settings, monkeypatch):
    import core.worker.recovery as rec_mod
    real = rec_mod.claim_reconciled
    reached, go = threading.Event(), threading.Event()

    def held_after_claim(*a, **k):
        res = real(*a, **k)
        reached.set()
        go.wait(60)                                               # the claim is committed; hand-over has not happened yet
        return res
    monkeypatch.setattr(rec_mod, "claim_reconciled", held_after_claim)
    s = replace(fast_settings, shutdown_grace_seconds=2.0, release_budget_seconds=3.0, cleanup_budget_seconds=3.0)
    jid = world.submit()
    with session_scope(factory) as sess:
        claim(sess, jid, "dead-worker", 60)
    set_lease(factory, jid, 30)
    w, t, out = start_worker(db_url, kafka_bootstrap, topic, s, enable_dispatcher=False, enable_recovery=True)
    try:
        assert reached.wait(90), "recovery never reclaimed the expired job"
        w.request_shutdown()
        time.sleep(s.shutdown_grace_seconds + 1.0)                # past the drain grace period
        go.set()
        wait_for(lambda: "run" in out or out["codes"], "the worker to finish", timeout=60)
    finally:
        go.set()
        t.join(30)
    r = row(factory, jid)
    assert r.status != "running", f"the reclaimed job was left running under the exiting worker: {r}"
    assert r.attempt_count == 2


def test_A4_recovery_accepts_no_new_work_once_shutdown_has_begun(factory, graph):
    jid = new_job(factory, graph)
    with session_scope(factory) as sess:
        claim(sess, jid, "dead", 60)
    set_lease(factory, jid, 30)
    stop = threading.Event()
    stop.set()
    taken = []
    rec = Recovery(factory, WorkSlot(), WorkerSettings(), "r1", lambda att, release: (taken.append(att), release()), stop_event=stop)
    rec.run_once()
    assert taken == [] and status(factory, jid) == ("running", "dead", 1)


def test_A4_shutdown_arriving_between_the_scan_and_the_reclaim_takes_no_new_work(factory, graph, monkeypatch):
    import core.worker.recovery as rec_mod
    jid = new_job(factory, graph)
    with session_scope(factory) as sess:
        claim(sess, jid, "dead", 60)
    set_lease(factory, jid, 30)
    stop = threading.Event()
    real_observe = rec_mod.observe_job

    def observe_then_shutdown(f, j):
        obs = real_observe(f, j)
        stop.set()                                                # shutdown is requested right here
        return obs
    monkeypatch.setattr(rec_mod, "observe_job", observe_then_shutdown)
    taken = []
    rec = Recovery(factory, WorkSlot(), WorkerSettings(), "r1", lambda att, release: (taken.append(att), release()), stop_event=stop)
    rec.run_once()
    assert taken == [] and status(factory, jid) == ("running", "dead", 1), "no reclaim may start once shutdown has begun"


# ===== A5 =========================================================================================================
class Clk:
    def __init__(self, t=100.0):
        self.t = t

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += max(s, 0.01)


def test_A5_an_adopted_claim_never_gets_a_later_deadline_than_the_database_lease(factory, graph):
    jid = new_job(factory, graph)
    with session_scope(factory) as s:
        claim(s, jid, "w1", 60)                                   # our earlier claim (its acknowledgement was lost)
    set_lease(factory, jid, -5)                                   # the database lease ends 5 s from now
    clk = Clk(100.0)
    res = claim_reconciled(factory, jid, "w1", 60, budget_seconds=30, clock=clk, sleep=clk.sleep)
    assert res.kind is ClaimKind.ADOPTED
    assert res.first_sent_at + 60 <= 100.0 + 5 + 0.5, \
        f"local deadline {res.first_sent_at + 60:.1f} is later than the database lease (about 105)"


def test_A5_an_expired_lease_of_ours_is_not_adopted_it_is_reclaimed(factory, graph):
    jid = new_job(factory, graph)
    with session_scope(factory) as s:
        claim(s, jid, "w1", 60)
    set_lease(factory, jid, 30)                                   # expired 30 s ago
    clk = Clk()
    res = claim_reconciled(factory, jid, "w1", 60, budget_seconds=30, clock=clk, sleep=clk.sleep)
    assert res.kind is not ClaimKind.ADOPTED, "an expired lease must not be adopted as if it were still ours"
    from core.services.job_state import reclaim_expired
    res = claim_reconciled(factory, jid, "w1", 60, budget_seconds=30, clock=clk, sleep=clk.sleep,
                           claim_fn=reclaim_expired, reclaim=True)
    assert (res.kind, res.attempt) == (ClaimKind.CLAIMED, 2)


# ===== A6 =========================================================================================================
class Publisher:
    def __init__(self):
        self.release = threading.Event()

    def publish(self, job_id):
        return None

    def close(self, timeout=5.0):
        self.release.wait(120)                                    # a close that never returns
        return 0


def test_A6_a_hung_cleanup_step_is_bounded_by_the_shared_deadline_and_does_not_force_or_mislabel_an_exit(
        kafka_bootstrap, topic, db_url, fast_settings):
    buf = io.StringIO()
    configure_logging("INFO", stream=buf)
    pub = Publisher()
    s = replace(fast_settings, shutdown_grace_seconds=1.0, release_budget_seconds=1.0, cleanup_budget_seconds=2.0)
    w, t, out = start_worker(db_url, kafka_bootstrap, topic, s, enable_dispatcher=True, enable_recovery=False, publisher=pub)
    try:
        wait_for(lambda: w.health.readiness(), "the worker to be ready", timeout=90)
        t0 = time.monotonic()
        w.request_shutdown()
        wait_for(lambda: "run" in out or out["codes"], "the worker to finish", timeout=60)
        took = time.monotonic() - t0
    finally:
        pub.release.set()
        t.join(30)
    logs = buf.getvalue()
    assert out["codes"] == [] and out.get("run") == 0, f"an idle worker with a hung publisher close was forced: {out}"
    assert took <= s.hard_exit_after_seconds + 1.0
    assert "executor_did_not_return" not in logs


# ===== A7 =========================================================================================================
def test_A7_a_job_at_its_cap_is_failed_even_when_the_recovery_batch_is_full_and_no_slot_is_free(factory, graph):
    ordinary = [new_job(factory, graph) for _ in range(10)]
    for j in ordinary:
        with session_scope(factory) as s:
            claim(s, j, "dead", 60)
        set_lease(factory, j, 600)                                # older expiries: they fill the first batch
    poison = new_job(factory, graph, max_attempts=1)
    with session_scope(factory) as s:
        claim(s, poison, "dead", 60)
    set_lease(factory, poison, 30)                                # newer expiry, at its cap
    slot = WorkSlot()
    slot.try_acquire("consumer")                                  # saturated: no reclaim-and-run possible
    rec = Recovery(factory, slot, replace(WorkerSettings(), recovery_batch=10), "r1", lambda a, r: r())
    rec.run_once()
    assert status(factory, poison)[0] == "failed", "a job at its cap must not wait behind reclaimable jobs"


# ===== A8 / B1 ====================================================================================================
def test_A8_an_answer_for_an_earlier_generation_does_not_decide_the_current_one(factory, graph):
    from confluent_kafka import KafkaError
    rig = make_rig(factory, graph)
    jid = new_job(factory, graph)
    rig.fk.auto_answer = False
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 2)
    rig.ex.finish(ok())
    pump(rig, 2)                                                  # commit (0, 1) sent in generation 1: unanswered
    rig.fk.revoke()
    rig.fk.assign(0)                                              # generation 2 starts again at the committed offset 0
    pump(rig, 4)                                                  # the message comes back (adopted: still ours)
    rig.ex.finish(ok())
    pump(rig, 2)                                                  # commit (0, 1) sent again, in generation 2
    assert rig.fk.commits == [(0, 1), (0, 1)]
    rig.fk.answer_next(partition_error=KafkaError(KafkaError.REQUEST_TIMED_OUT))    # the OLD request's answer, late: transient
    pump(rig, 2)
    assert rig.fk.commits == [(0, 1), (0, 1)], \
        "an earlier generation's transient failure must not make the current generation send a commit"
    rig.fk.answer_next()                                          # the NEW request's answer: success
    pump(rig, 1)
    assert rig.c.committed == {0: 1}, "the current generation's successful commit must be recorded"


def test_B1_an_unanswered_commit_does_not_block_later_commits(factory, graph):
    rig = make_rig(factory, graph)
    a, b = new_job(factory, graph), new_job(factory, graph)
    rig.fk.auto_answer = False                                    # the coordinator is slow: no answers for now
    rig.fk.deliver(job_msg(0, 0, a))
    rig.fk.deliver(job_msg(0, 1, b))
    pump(rig, 2)
    rig.ex.finish(ok())
    pump(rig, 3)
    rig.ex.finish(ok())
    pump(rig, 2)
    assert (0, 2) in rig.fk.commits, f"the second commit was blocked behind an unanswered one: {rig.fk.commits}"
    rig.fk.answer_next()
    rig.fk.answer_next()
    pump(rig, 3)
    assert rig.c.committed == {0: 2}


# ===== B2 =========================================================================================================
def test_B2_a_stale_delivery_never_acknowledges_past_a_delivered_but_unprocessed_offset(factory, graph):
    rig = make_rig(factory, graph)
    j11, j12 = new_job(factory, graph), new_job(factory, graph)
    rig.fk.group_committed[0] = 11
    rig.fk.revoke()
    rig.fk.assign(0)
    pump(rig, 2)
    real_poll = rig.fk.poll
    armed = {"v": True}

    def racing_poll(t):
        m = real_poll(t)
        if m is not None and armed["v"] and m.offset() == 11:
            armed["v"] = False
            rig.slot.try_acquire("recovery")                      # 11 is delivered but cannot be processed now
        return m
    rig.fk.poll = racing_poll
    rig.fk.deliver(job_msg(0, 11, j11))
    rig.fk.deliver(job_msg(0, 12, j12))
    pump(rig, 1)
    rig.slot.release("recovery")
    rig.fk.inject_stale(job_msg(0, 12, j12))                      # a stale 12 arrives before 11 comes back...
    rig.fk.inject_stale(job_msg(0, 12, j12))                      # ...twice (what a "retention gap" looks like)
    finished = 0
    for _ in range(12):
        pump(rig, 1)
        if len(rig.ex.submitted) > finished:
            got = rig.ex.submitted[finished][0].job_id
            expected = [j11, j12][finished] if finished < 2 else None
            assert got == expected, "a later offset was processed while an earlier delivered one was still unprocessed"
            rig.ex.finish(ok(), index=finished)
            finished += 1
    assert finished == 2, f"both messages must be processed, in order (processed {finished})"
    assert rig.fk.commits == [(0, 12), (0, 13)], f"commits must follow processing order: {rig.fk.commits}"


# ===== B3 =========================================================================================================
def test_B3_pool_exhaustion_while_loading_is_an_infrastructure_failure_not_a_job_failure(world, factory, db_url):
    jid = world.submit()
    engine = create_engine(db_url, pool_size=1, max_overflow=0, pool_timeout=0.2)
    pf = sessionmaker(engine, expire_on_commit=False, autoflush=False)
    clock = FakeClock()
    att = claim_attempt(factory, jid, "w1", 60, clock)
    hog = engine.connect()
    try:
        deps = PipelineDeps(factory=pf, keeper_factory=factory, outcome_factory=factory, settings=WorkerSettings(),
                            clock=clock, start_keeper=False, connector_factory=Counting(), sleep=lambda s: None)
        res = run_attempt(att, deps)
    finally:
        hog.close()
        engine.dispose()
    assert res.result is Result.ABANDONED and not res.ack
    r = row(factory, jid)
    assert (r.status, r.failure_code) == ("running", None), f"pool exhaustion recorded a permanent job failure: {r}"


# ===== A4 (executor) and A3 (idle loops) ==========================================================================
def test_A4_a_stopped_executor_refuses_new_attempts_and_the_runtime_hands_such_an_attempt_back():
    from core.worker.executor import AttemptExecutor, ExecutorStopped
    from core.worker.pipeline import Attempt
    ex = AttemptExecutor(PipelineDeps(factory=None, keeper_factory=None, settings=WorkerSettings()))
    ex.stop()
    att = Attempt(uuid.uuid4(), "w1", 2, 3, 0.0)
    with pytest.raises(ExecutorStopped):
        ex.submit(att, lambda outcome: None)
    handed_back, released = [], []
    fake = type("W", (), {})()
    fake.executor = ex
    fake._release_attempt = lambda a: handed_back.append(a)
    Worker._recovery_runner(fake, att, lambda: released.append(1))
    assert handed_back == [att] and released == [1], "a reclaimed attempt the executor cannot take must be handed back"


def test_A3_an_idle_loop_keeps_stamping_its_beacon():
    from core.worker.evidence import Beacons
    fake = type("W", (), {})()
    fake.bg_stop, fake._clock, fake.beacons = threading.Event(), time.monotonic, Beacons()
    fake.beacons.register("dispatch", 120)
    t = threading.Thread(target=Worker._loop, args=(fake, "dispatch", lambda: None, lambda: 4.0), daemon=True)
    t.start()
    worst = 0.0
    end = time.monotonic() + 3.5
    while time.monotonic() < end:
        worst = max(worst, fake.beacons.age("dispatch"))
        time.sleep(0.05)
    fake.bg_stop.set()
    t.join(5)
    assert worst < 1.6, f"an idle loop went {worst:.1f}s without a beacon (its idle wait is 4 s)"


# ===== V1: found by the stability protocol: ensure_topic treated metadata propagation as failure (Component 7 code) =====
class _MetaWithError:
    def __init__(self, real_topics, topic, err):
        self._t, self._topic, self._err = real_topics, topic, err

    @property
    def topics(self):
        class _T(dict):
            pass
        out = _T(self._t)
        stub = type("M", (), {"error": self._err, "partitions": {}})()
        out[self._topic] = stub
        return out


def test_V1_ensure_topic_tolerates_the_metadata_propagation_delay_right_after_creating_a_topic(kafka_bootstrap, monkeypatch):
    """Experiment: in 22 of 150 creations the metadata read right after a successful create said UNKNOWN_TOPIC_OR_PART;
    each was available within 100 ms. Inject exactly that once: ensure_topic must wait for it, not fail."""
    import core.api.kafka_publisher as kp
    from confluent_kafka import KafkaError
    real_admin = kp.AdminClient

    class OneStaleRead:
        def __init__(self, cfg):
            self._a = real_admin(cfg)
            self._created = False
            self._stale_left = 1

        def create_topics(self, *a, **k):
            self._created = True
            return self._a.create_topics(*a, **k)

        def list_topics(self, topic=None, timeout=None):
            md = self._a.list_topics(topic, timeout=timeout)
            if self._created and self._stale_left:
                self._stale_left -= 1
                return _MetaWithError(md.topics, topic, KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
            return md

        def __getattr__(self, name):
            return getattr(self._a, name)
    monkeypatch.setattr(kp, "AdminClient", OneStaleRead)
    kp.ensure_topic(kafka_bootstrap, f"v1.{uuid.uuid4().hex[:8]}", 3, 1)


def test_V1_ensure_topic_succeeds_for_every_one_of_many_fresh_topics(kafka_bootstrap):
    from core.api.kafka_publisher import ensure_topic
    for i in range(60):
        ensure_topic(kafka_bootstrap, f"v1m.{uuid.uuid4().hex[:8]}", 1 + i % 6, 1)


# ===== X3: commit answers in any order, matched by token ===========================================================
def _same_commit_in_two_generations(factory, graph):
    """Commit (0, 1) is sent in generation 1 and, after the partition comes back, the identical (0, 1) in generation 3:
    the one case where matching by value cannot tell two outstanding requests apart."""
    rig = make_rig(factory, graph)
    jid = new_job(factory, graph)
    rig.fk.auto_answer = False
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 2)
    rig.ex.finish(ok())
    pump(rig, 2)                                                  # commit (0, 1), generation 1: unanswered
    rig.fk.revoke()
    rig.fk.assign(0)
    pump(rig, 4)                                                  # the message comes back (adopted: still ours)
    rig.ex.finish(ok())
    pump(rig, 2)                                                  # commit (0, 1) again, current generation
    assert rig.fk.commits == [(0, 1), (0, 1)]
    return rig


def test_X3_reversed_answers_across_generations_a_current_transient_failure_is_still_retried(factory, graph):
    """Experiment X3 (real broker): a retried request is answered AFTER a later one. Baseline (matching by value): the
    current request's transient failure was taken for the old request's (ignored) and the old request's stale-group
    error for the current one's (not retried), so the current generation's commit was silently dropped."""
    from confluent_kafka import KafkaError
    rig = _same_commit_in_two_generations(factory, graph)
    rig.fk.answer_at(-1, partition_error=KafkaError(KafkaError.REQUEST_TIMED_OUT))    # the CURRENT request's answer, first
    rig.fk.answer_at(0, partition_error=KafkaError(KafkaError.ILLEGAL_GENERATION))    # then the OLD request's answer
    pump(rig, 4)
    assert rig.fk.commits == [(0, 1), (0, 1), (0, 1)], \
        f"the current generation's transient failure must be retried whatever the answer order: {rig.fk.commits}"
    assert rig.c.unmatched_answers == 0


def test_X3_reversed_answers_across_generations_a_current_success_is_recorded(factory, graph):
    """Baseline: the current request's success was attributed to the old request and ignored (committed == {})."""
    from confluent_kafka import KafkaError
    rig = _same_commit_in_two_generations(factory, graph)
    rig.fk.answer_at(-1)                                                                # the CURRENT request: success, first
    rig.fk.answer_at(0, partition_error=KafkaError(KafkaError.ILLEGAL_GENERATION))    # the OLD request: stale, second
    pump(rig, 4)
    assert rig.c.committed == {0: 1}, f"the current generation's successful commit must be recorded: {rig.c.committed}"
    assert rig.fk.commits == [(0, 1), (0, 1)]


def test_X3_every_commit_request_carries_a_token_unique_for_the_consumers_lifetime(factory, graph):
    rig = _same_commit_in_two_generations(factory, graph)
    md = rig.fk.sent_metadata
    assert all(isinstance(m, str) and m.startswith("sl:") for m in md), md
    assert len(set(md)) == len(md), "two identical (partition, offset) requests must still carry different tokens"


@pytest.mark.parametrize("error_name, fatal", [(None, False), ("REQUEST_TIMED_OUT", False), ("_TRANSPORT", True)])
def test_X3_an_answer_without_a_token_decides_nothing_except_a_fatal_error(factory, graph, error_name, fatal):
    from confluent_kafka import KafkaError
    rig = make_rig(factory, graph)
    finish_one(rig)                                               # commit (0, 1), answer held
    err = None if error_name is None else KafkaError(getattr(KafkaError, error_name), fatal=fatal)
    rig.fk.answer_at(0, partition_error=err, strip_metadata=True)  # a client that no longer copies the metadata
    pump(rig, 3)
    assert rig.c.committed == {} and rig.fk.commits == [(0, 1)], "an uncorrelated answer must neither record nor retry"
    assert rig.c.unmatched_answers == 1
    assert rig.c.fatal is fatal


def test_X3_unknown_or_inconsistent_tokens_decide_nothing_and_add_no_bookkeeping(factory, graph):
    from confluent_kafka import KafkaError
    rig = make_rig(factory, graph)
    finish_one(rig)
    token = rig.fk.sent_metadata[0]
    for i in range(50):
        rig.fk.answer_forged(0, 1, f"sl:forged:{i}")                                    # unknown tokens
    rig.fk.answer_forged(0, 2, token)                                                   # the real token, another offset
    rig.fk.answer_forged(1, 1, token)                                                   # ... another partition
    rig.fk.answer_forged(0, 1, token, topic="another.topic")                            # ... another topic
    rig.fk.answer_forged(0, 1, None, partition_error=KafkaError(KafkaError.REQUEST_TIMED_OUT))   # no token at all
    pump(rig, 60)
    assert rig.c.committed == {} and rig.fk.commits == [(0, 1)]
    assert rig.c.unmatched_answers == 54
    assert rig.c.recorded_requests == 1 and rig.c.inflight_commits == {0: 1}, "unmatched answers add or remove nothing"
    rig.fk.answer_next()                                                                # the genuine answer still matches
    pump(rig, 2)
    assert rig.c.committed == {0: 1} and rig.c.recorded_requests == 0
    rig.fk.answer_forged(0, 1, "sl:forged:fatal", partition_error=KafkaError(KafkaError._TRANSPORT, fatal=True))
    pump(rig, 2)
    assert rig.c.fatal is True, "a fatal error is obeyed even when its answer matches no request"


def test_X3_the_record_of_outstanding_requests_is_bounded_and_a_forgotten_requests_answer_decides_nothing(
        factory, graph, monkeypatch):
    import core.worker.consumer as consumer_mod
    monkeypatch.setattr(consumer_mod, "MAX_RECORDED_REQUESTS", 3)
    rig = make_rig(factory, graph)
    rig.fk.auto_answer = False
    for o in range(6):
        rig.fk.deliver(Msg(0, o, b"not json"))                    # malformed: acknowledged, one commit each
    pump(rig, 10)
    assert rig.fk.commits == [(0, o) for o in range(1, 7)]
    assert rig.c.recorded_requests == 3 and rig.c.forgotten_requests == 3
    for _ in range(3):
        rig.fk.answer_next()                                      # the three OLDEST requests (forgotten) succeed
    pump(rig, 4)
    assert rig.c.committed == {} and rig.c.unmatched_answers == 3, "a forgotten request's answer must decide nothing"
    for _ in range(3):
        rig.fk.answer_next()                                      # the three remembered requests
    pump(rig, 4)
    assert rig.c.committed == {0: 6} and rig.c.recorded_requests == 0


def test_X3_real_broker_every_commit_answer_carries_its_own_requests_metadata(kafka_bootstrap, topic):
    """The implementation property token matching relies on (librdkafka 2.16.0 copies the request's partition list,
    metadata included, into the answer), on the client's retry path (a partition the topic does not have is a retriable
    per-partition error) and on the plain path, and the broker stores the metadata with the offset."""
    from confluent_kafka import Consumer, TopicPartition as KTP
    answers, assigned = [], []
    c = Consumer({"bootstrap.servers": kafka_bootstrap, "group.id": f"g.{uuid.uuid4().hex[:8]}",
                  "enable.auto.commit": False, "on_commit": lambda err, parts: answers.extend((err, p) for p in parts)})
    try:
        c.subscribe([topic], on_assign=lambda _c, ps: assigned.extend(ps))
        end = time.monotonic() + 60
        while not assigned and time.monotonic() < end:
            c.poll(0.2)
        assert assigned, "no assignment"
        c.commit(offsets=[KTP(topic, 7, 1, metadata="tok-retried")], asynchronous=True)
        c.commit(offsets=[KTP(topic, 0, 3, metadata="tok-plain")], asynchronous=True)
        end = time.monotonic() + 60
        while len(answers) < 2 and time.monotonic() < end:
            c.poll(0.1)
        got = {p.metadata: (p.partition, p.offset, (p.error or err).name() if (p.error or err) else None)
               for err, p in answers}
        assert got == {"tok-retried": (7, 1, "UNKNOWN_TOPIC_OR_PART"), "tok-plain": (0, 3, None)}, got
        stored = c.committed([KTP(topic, 0)], timeout=10)[0]
        assert (stored.offset, stored.metadata) == (3, "tok-plain")
    finally:
        c.close()


def test_X3_real_broker_the_consumer_matches_every_answer_to_its_own_request(kafka_bootstrap, topic, world, factory):
    from confluent_kafka import Consumer, TopicPartition as KTP
    jids = [world.submit() for _ in range(3)]
    g = f"g.{uuid.uuid4().hex[:8]}"
    w = Running(kafka_bootstrap, topic, g, factory)
    produce(kafka_bootstrap, topic, jids)
    with w:
        wait_for(lambda: w.consumer.committed.get(0) == 3, "the consumer to record its matched commits", timeout=90,
                 diag=lambda: f"committed={w.consumer.committed} unmatched={w.consumer.unmatched_answers}")
        assert w.consumer.unmatched_answers == 0
    c = Consumer({"bootstrap.servers": kafka_bootstrap, "group.id": g, "enable.auto.commit": False})
    try:
        stored = c.committed([KTP(topic, 0)], timeout=10)[0]
    finally:
        c.close()
    assert stored.offset == 3 and (stored.metadata or "").startswith("sl:")


# ===== K1: a keeper that outlives its attempt keeps the pools from being disposed ==================================
def _keeper_threads():
    return [t for t in threading.enumerate() if t.name.startswith("lease-keeper-") and t.is_alive()]


def test_K1_a_keeper_still_in_a_heartbeat_after_its_attempt_prevents_disposal_and_shutdown_stays_bounded(
        kafka_bootstrap, topic, world, factory, db_url, fast_settings, monkeypatch):
    """The keeper's stop() joins for at most 5 s; a heartbeat can block for connect + statement timeout. Here the first
    heartbeat holds a checked-out keeper connection (an open read, no row lock) past the attempt's end, and a second job
    runs meanwhile. Baseline: the keeper thread was not tracked, so shutdown disposed the keeper's engine under it."""
    import core.worker.lease as lease_mod
    real = lease_mod.heartbeat
    entered, release = threading.Event(), threading.Event()

    def blocked_first_heartbeat(sess, *a, **k):
        if not entered.is_set():
            sess.execute(text("SELECT 1"))                        # the keeper now holds a connection from its pool
            entered.set()
            release.wait(120)
        return real(sess, *a, **k)
    monkeypatch.setattr(lease_mod, "heartbeat", blocked_first_heartbeat)
    buf = io.StringIO()
    configure_logging("INFO", stream=buf)
    s = replace(fast_settings, shutdown_grace_seconds=1.0, release_budget_seconds=1.0, cleanup_budget_seconds=2.0)
    w, t, out = start_worker(db_url, kafka_bootstrap, topic, s, enable_dispatcher=False, enable_recovery=False)
    try:
        wait_for(lambda: w.health.readiness(), "the worker to be ready", timeout=90)
        jid = world.submit()
        produce(kafka_bootstrap, topic, [jid])
        assert entered.wait(60), "the keeper never sent a heartbeat"
        wait_for(lambda: row(factory, jid).status not in ("queued", "running") and not w.executor.running,
                 "the attempt to end", timeout=60, diag=lambda: f"job={row(factory, jid)}")
        keepers = _keeper_threads()
        assert keepers, "the keeper should still be inside its heartbeat after its attempt ended"
        second = world.submit()                                   # a LATER attempt must not make the runtime forget it
        produce(kafka_bootstrap, topic, [second])
        wait_for(lambda: row(factory, second).status == "succeeded" and not w.executor.running, "the second job",
                 timeout=60, diag=lambda: f"job={row(factory, second)}")
        pool_before = w.engines["keeper"].pool
        t0 = time.monotonic()
        w.request_shutdown()
        wait_for(lambda: "run" in out or out["codes"], "the worker to finish", timeout=60)
        took = time.monotonic() - t0
        assert all(k.is_alive() for k in keepers), "the test must check disposal while the keeper is still alive"
        assert w.engines["keeper"].pool is pool_before, "the keeper's engine was disposed while its keeper still used it"
        assert "dispose_skipped" in buf.getvalue()
        assert out["codes"] == [] and out.get("run") == 0, f"shutdown must stay clean and bounded: {out}"
        assert took <= s.hard_exit_after_seconds + 1.0
    finally:
        release.set()
        t.join(30)


def test_K1_with_no_live_keeper_shutdown_still_disposes_the_pools(kafka_bootstrap, topic, world, factory, db_url,
                                                                    fast_settings):
    """Control for the test above: the check does not stop disposal when every tracked thread has ended."""
    s = replace(fast_settings, shutdown_grace_seconds=1.0, release_budget_seconds=1.0, cleanup_budget_seconds=2.0)
    w, t, out = start_worker(db_url, kafka_bootstrap, topic, s, enable_dispatcher=False, enable_recovery=False)
    try:
        wait_for(lambda: w.health.readiness(), "the worker to be ready", timeout=90)
        jid = world.submit()
        produce(kafka_bootstrap, topic, [jid])
        wait_for(lambda: row(factory, jid).status == "succeeded" and not w.executor.running, "the job to finish", timeout=60)
        wait_for(lambda: not _keeper_threads(), "the keeper to end", timeout=30)
        pool_before = w.engines["keeper"].pool
        w.request_shutdown()
        wait_for(lambda: "run" in out or out["codes"], "the worker to finish", timeout=60)
    finally:
        t.join(30)
    assert out.get("run") == 0
    assert w.engines["keeper"].pool is not pool_before, "with every thread ended, the pools must be disposed"
