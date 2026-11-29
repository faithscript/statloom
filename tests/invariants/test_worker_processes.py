"""Component 6, P7: REAL worker processes (real Kafka, real PostgreSQL, real signals). One session at a time.

Recovery mechanisms are isolated: a worker that is meant to die or be inspected runs with the dispatcher and recovery OFF,
and the process that recovers the job is started afterwards with only the mechanism under test ON.

Navigation:
  concurrency        three processes, twelve jobs: one result per job, one execution per job (stable, failure-free)
  kill -9            at each boundary the plan lists: another process completes the job exactly once
  redelivery alone   Kafka redelivery does NOT recover a crashed owner; the lease path does
  zombie             a frozen worker (SIGSTOP) is fenced when it wakes: it stores nothing
  shutdown           finish within the grace; release after it; a stubborn executor is ended (code 3); idle exit; a second
                     signal (code 2)
  retry exhaustion   a permanently unreachable user database ends after the attempt cap with the last failure
  poison job         a job that kills its worker ends as max_attempts_exceeded: no endless loop
  Q1 end to end      the API accepts a job it could not announce; a worker's dispatcher announces it; the worker runs it; the
                     result is fetched through the API
Hooks (tests/worker_harness.py) hold a process at a NAMED step; the test then signals it. No sleep decides when a kill happens.
"""
import time
import uuid

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from core.api import ApiDeps, create_app
from core.api.kafka_publisher import KafkaJobPublisher, ensure_topic
from core.db.session import session_scope
from tests.invariants.test_api_phase_b import env, job_body  # noqa: F401  (the `env` fixture)
from tests.invariants.test_api_phase_b import secret_key as api_secret_key  # noqa: F401
from tests.invariants.test_jobs import factory, secret_key  # noqa: F401  (fixtures)
from tests.invariants.test_worker_consumer import committed_total, produce
from tests.invariants.test_worker_pipeline import row
from tests.worker_procs import Proc, cleanup_all, fast_env, free_port, wait_for
from tests.worker_support import build_world, seed_obs


@pytest.fixture
def topic(kafka_bootstrap):
    name = f"p.{uuid.uuid4().hex[:10]}"
    ensure_topic(kafka_bootstrap, name, 6, 1)
    return name


@pytest.fixture
def procs():
    made = []
    yield made
    cleanup_all(made)


@pytest.fixture
def world(factory, user_db):
    seed_obs(user_db)
    return build_world(factory, user_db)


def group():
    return f"g.{uuid.uuid4().hex[:8]}"


def spawn(procs, db_url, bootstrap, topic, g, **kw):
    ledger = kw.pop("ledger", None)
    p = Proc(fast_env(db_url, bootstrap, topic, 6, **kw.pop("env", {})), group=g, ledger=ledger, **kw)
    procs.append(p)
    return p


def ready(p):
    wait_for(lambda: p.http("/readyz")[0] == 200, f"{p.name} to be ready", timeout=90, diag=p.diag)


def ledger_lines(path):
    try:
        return len(open(path).read().splitlines())
    except FileNotFoundError:
        return 0


# --- concurrency ---------------------------------------------------------------------------------------------------------------
def test_three_workers_twelve_jobs_one_result_and_one_execution_each(db_url, kafka_bootstrap, topic, procs, world, factory, tmp_path):
    g, ledger = group(), str(tmp_path / "ledger")
    ws = [spawn(procs, db_url, kafka_bootstrap, topic, g, dispatcher=False, recovery=False, ledger=ledger, name=f"w{i}") for i in range(3)]
    for w in ws:
        ready(w)                                                      # a stable group: every member joined and steady
    jobs = [world.submit() for _ in range(12)]
    for i, j in enumerate(jobs):
        produce(kafka_bootstrap, topic, [j], partition=i % 6)
    wait_for(lambda: all(row(factory, j).status == "succeeded" for j in jobs), "all twelve jobs", timeout=120,
             diag=lambda: str([row(factory, j).status for j in jobs]))
    for j in jobs:
        r = row(factory, j)
        assert (r.results, r.attempt_count) == (1, 1), (j, r)
    assert ledger_lines(ledger) == 12, "in this stable, failure-free scenario no job may execute twice"
    for w in ws:
        w.term()
    assert [w.wait(40) for w in ws] == [0, 0, 0]


# --- kill -9 at each boundary ---------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("step", ["after_claim", "after_load", "before_query", "after_query", "after_compute", "before_outcome"])
def test_kill_9_at_a_boundary_another_worker_completes_the_job_exactly_once(db_url, kafka_bootstrap, topic, procs, world, factory, step):
    g = group()
    jid = world.submit()
    a = spawn(procs, db_url, kafka_bootstrap, topic, g, hooks={step: {"action": "kill"}}, dispatcher=False, recovery=False, name="A")
    ready(a)
    produce(kafka_bootstrap, topic, [jid])
    assert a.wait(90) == -9, a.diag()                               # SIGKILL at exactly that step
    assert row(factory, jid).status == "running" and row(factory, jid).results == 0
    b = spawn(procs, db_url, kafka_bootstrap, topic, g, dispatcher=False, recovery=True, name="B")   # ONLY the lease path is on
    wait_for(lambda: row(factory, jid).status == "succeeded", "B to recover and finish the job", timeout=120, diag=lambda: b.diag() + str(row(factory, jid)))
    r = row(factory, jid)
    assert (r.attempt_count, r.results) == (2, 1)
    b.term()
    assert b.wait(40) == 0


def test_kill_9_after_the_outcome_is_durable_the_redelivered_message_is_acknowledged_without_re_execution(
        db_url, kafka_bootstrap, topic, procs, world, factory, tmp_path):
    g, ledger = group(), str(tmp_path / "ledger")
    jid = world.submit()
    a = spawn(procs, db_url, kafka_bootstrap, topic, g, hooks={"after_outcome": {"action": "kill"}}, dispatcher=False,
              recovery=False, ledger=ledger, name="A")
    ready(a)
    produce(kafka_bootstrap, topic, [jid])
    assert a.wait(90) == -9
    r = row(factory, jid)
    assert (r.status, r.results, r.attempt_count) == ("succeeded", 1, 1)
    assert committed_total(kafka_bootstrap, topic, g) == 0, "nothing may be acknowledged yet (None: the broker did not answer the read)"
    b = spawn(procs, db_url, kafka_bootstrap, topic, g, dispatcher=False, recovery=False, ledger=ledger, name="B")
    wait_for(lambda: committed_total(kafka_bootstrap, topic, g) == 1, "the message to be acknowledged",
             timeout=90, diag=b.diag)
    r = row(factory, jid)
    assert (r.status, r.results, r.attempt_count) == ("succeeded", 1, 1) and ledger_lines(ledger) == 1
    b.term()
    assert b.wait(40) == 0


def test_kafka_redelivery_does_not_recover_an_owner_whose_lease_is_still_valid_the_lease_path_does(
        db_url, kafka_bootstrap, topic, procs, world, factory):
    """Time is controlled by SQL, not raced: the dead owner's lease is pushed an hour ahead so the redelivered message is
    taken while the lease is VALID (a claim is refused; the message is acknowledged). Then the lease is expired by SQL and
    only the lease path (a recovery loop) can finish the job. (A message redelivered AFTER expiry is reclaimed by the
    consumer itself: that is the approved disposition table, shown in the scripted consumer tests.)"""
    from tests.invariants.test_job_retry_schema import set_lease
    g = group()
    jid = world.submit()
    a = spawn(procs, db_url, kafka_bootstrap, topic, g, hooks={"after_claim": {"action": "kill"}}, dispatcher=False, recovery=False, name="A")
    ready(a)
    produce(kafka_bootstrap, topic, [jid])
    assert a.wait(90) == -9
    set_lease(factory, jid, -3600)                                     # the lease is valid for another hour
    b = spawn(procs, db_url, kafka_bootstrap, topic, g, dispatcher=False, recovery=False, name="B")      # redelivery ONLY
    wait_for(lambda: committed_total(kafka_bootstrap, topic, g) == 1, "B to take and acknowledge the message",
             timeout=90, diag=b.diag)
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.results, r.claimed_by is not None) == ("running", 1, 0, True), \
        "redelivery must not take a job whose owner's lease is valid"
    set_lease(factory, jid, 30)                                        # now the owner's lease has expired
    time.sleep(2.5)                                                    # (B has no recovery loop: one-sided observation, not a bound)
    assert row(factory, jid).status == "running", "with no recovery loop nothing may recover it: the message is already acknowledged"
    c = spawn(procs, db_url, kafka_bootstrap, topic, g, dispatcher=False, recovery=True, name="C")        # now the lease path
    wait_for(lambda: row(factory, jid).status == "succeeded", "the lease path to recover the job", timeout=90, diag=c.diag)
    assert row(factory, jid).attempt_count == 2
    for p in (b, c):
        p.term()
        p.wait(40)


# --- zombie -------------------------------------------------------------------------------------------------------------------------
def test_a_frozen_worker_is_fenced_when_it_wakes_and_stores_nothing(db_url, kafka_bootstrap, topic, procs, world, factory):
    g = group()
    jid = world.submit()
    a = spawn(procs, db_url, kafka_bootstrap, topic, g, hooks={"after_compute": {"action": "hold"}}, dispatcher=False, recovery=False, name="A")
    ready(a)
    produce(kafka_bootstrap, topic, [jid])
    a.wait_reached("after_compute")
    a.stop_signal()                                                   # frozen: no heartbeat, no anything
    b = spawn(procs, db_url, kafka_bootstrap, topic, g, dispatcher=False, recovery=True, name="B")
    wait_for(lambda: row(factory, jid).status == "succeeded", "B to reclaim and finish", timeout=120, diag=lambda: b.diag() + str(row(factory, jid)))
    assert row(factory, jid).attempt_count == 2
    a.release("after_compute")
    a.cont()
    wait_for(lambda: any(e.get("message") == "attempt_finished" for e in a.events()), "the woken worker to finish its attempt",
             timeout=60, diag=a.diag)
    done = [e for e in a.events() if e.get("message") == "attempt_finished"][-1]
    assert done["outcome"] in ("refused", "abandoned_fenced"), done
    r = row(factory, jid)
    assert (r.status, r.results, r.attempt_count) == ("succeeded", 1, 2)       # the zombie stored nothing and changed nothing
    for p in (a, b):
        p.term()
        assert p.wait(40) == 0


# --- graceful shutdown ----------------------------------------------------------------------------------------------------------------
def start_held(procs, db_url, kafka_bootstrap, topic, world, **kw):
    g = group()
    jid = world.submit()
    a = spawn(procs, db_url, kafka_bootstrap, topic, g, hooks={"after_compute": {"action": kw.pop("action", "hold")}},
              dispatcher=False, recovery=False, name="A", **kw)
    ready(a)
    produce(kafka_bootstrap, topic, [jid])
    a.wait_reached("after_compute")
    return g, jid, a


def test_sigterm_with_a_job_that_finishes_within_the_grace_completes_it_and_exits_zero(db_url, kafka_bootstrap, topic, procs, world, factory):
    g, jid, a = start_held(procs, db_url, kafka_bootstrap, topic, world)
    a.term()
    wait_for(lambda: a.http("/readyz")[0] == 503, "draining", diag=a.diag)
    a.release("after_compute")                                         # finishes inside the grace period
    assert a.wait(60) == 0
    r = row(factory, jid)
    assert (r.status, r.results, r.attempt_count) == ("succeeded", 1, 1)
    assert committed_total(kafka_bootstrap, topic, g) == 1, "the finished job's message was acknowledged"


def test_sigterm_past_the_grace_releases_the_job_and_another_worker_completes_it(db_url, kafka_bootstrap, topic, procs, world, factory):
    g, jid, a = start_held(procs, db_url, kafka_bootstrap, topic, world)
    a.term()
    wait_for(lambda: row(factory, jid).failure_code == "worker_shutdown" and row(factory, jid).status == "queued",
             "the fenced release after the grace period", timeout=60, diag=a.diag)
    a.release("after_compute")                                         # the executor now returns: its late offer is refused by the guard
    assert a.wait(60) == 0, a.diag()
    assert row(factory, jid).results == 0 and row(factory, jid).attempt_count == 1
    b = spawn(procs, db_url, kafka_bootstrap, topic, g, dispatcher=False, recovery=False, name="B")
    wait_for(lambda: row(factory, jid).status == "succeeded", "B to take the released job", timeout=90, diag=b.diag)
    r = row(factory, jid)
    assert (r.results, r.attempt_count) == (1, 2)                       # the shutdown cost one attempt (Q25), by design
    b.term()
    assert b.wait(40) == 0


def test_after_a_release_the_executor_starts_no_further_step_and_nothing_is_used_under_it(db_url, kafka_bootstrap, topic, procs, world,
                                                                                            factory, tmp_path):
    """Hold the attempt BEFORE it loads anything, shut the worker down past its grace, then let the executor go: it must
    fail fast (its session factory refuses) and must NOT start the user query (the ledger stays empty)."""
    g, ledger = group(), str(tmp_path / "ledger")
    jid = world.submit()
    a = spawn(procs, db_url, kafka_bootstrap, topic, g, hooks={"after_claim": {"action": "hold"}}, dispatcher=False, recovery=False,
              ledger=ledger, name="A")
    ready(a)
    produce(kafka_bootstrap, topic, [jid])
    a.wait_reached("after_claim")
    a.term()
    wait_for(lambda: row(factory, jid).failure_code == "worker_shutdown", "the release after the grace period", timeout=60, diag=a.diag)
    a.release("after_claim")
    assert a.wait(60) == 0, a.diag()
    assert ledger_lines(ledger) == 0, "the executor started the user query after its claim had been released"
    r = row(factory, jid)
    assert (r.status, r.results) == ("queued", 0)


def test_an_executor_that_never_returns_is_ended_by_the_hard_exit_and_its_job_is_released(db_url, kafka_bootstrap, topic, procs, world, factory):
    g, jid, a = start_held(procs, db_url, kafka_bootstrap, topic, world, action="stubborn")
    a.term()
    assert a.wait(60) == 3, a.diag()                                    # forced exit: the only way to end a thread that will not return
    r = row(factory, jid)
    assert (r.status, r.failure_code, r.results) == ("queued", "worker_shutdown", 0)
    assert any(e.get("message") == "shutdown_forced" for e in a.events())


def test_a_second_signal_exits_at_once_without_a_release(db_url, kafka_bootstrap, topic, procs, world, factory):
    g, jid, a = start_held(procs, db_url, kafka_bootstrap, topic, world)
    a.term()
    wait_for(lambda: a.http("/readyz")[0] == 503, "draining", diag=a.diag)
    a.term()
    assert a.wait(30) == 2, a.diag()
    r = row(factory, jid)
    assert (r.status, r.claimed_by is not None) == ("running", True), "a second signal must not release the claim"


def test_an_idle_worker_leaves_the_group_and_exits_zero_promptly(db_url, kafka_bootstrap, topic, procs):
    a = spawn(procs, db_url, kafka_bootstrap, topic, group(), name="A")
    ready(a)
    a.term()
    assert a.wait(30) == 0
    assert any(e.get("message") == "shutdown_complete" for e in a.events())


# --- retry exhaustion and the poison job ------------------------------------------------------------------------------------------------
def test_a_permanently_unreachable_user_database_ends_after_the_attempt_cap_with_the_last_failure(db_url, kafka_bootstrap, topic, procs,
                                                                                                    factory, user_db, tmp_path):
    seed_obs(user_db)
    w = build_world(factory, user_db, port=free_port())
    jid = w.submit()
    ledger = str(tmp_path / "ledger")
    a = spawn(procs, db_url, kafka_bootstrap, topic, group(), dispatcher=True, recovery=True, ledger=ledger, name="A")
    ready(a)
    produce(kafka_bootstrap, topic, [jid])
    wait_for(lambda: row(factory, jid).status == "failed", "the job to end after its attempts", timeout=120,
             diag=lambda: a.diag() + str(row(factory, jid)))
    r = row(factory, jid)
    assert (r.attempt_count, r.failure_code, r.results) == (3, "connection_failed", 0)
    assert ledger_lines(ledger) == 3
    claimed = [e for e in a.events() if e.get("message") == "job_claimed"]
    assert len(claimed) == 3
    a.term()
    assert a.wait(40) == 0


def test_a_job_that_kills_its_worker_every_time_ends_as_max_attempts_exceeded(db_url, kafka_bootstrap, topic, procs, world, factory):
    g = group()
    jid = world.submit()
    first = True
    for i in range(6):
        p = spawn(procs, db_url, kafka_bootstrap, topic, g, hooks={"after_claim": {"action": "kill"}}, dispatcher=False,
                  recovery=True, name=f"W{i}")
        if first:
            ready(p)
            produce(kafka_bootstrap, topic, [jid])
            first = False
        wait_for(lambda: not p.alive or row(factory, jid).status == "failed", f"W{i} to die or the job to end", timeout=120,
                 diag=lambda: p.diag() + str(row(factory, jid)))
        if row(factory, jid).status == "failed":
            break
    r = row(factory, jid)
    assert (r.status, r.failure_code, r.attempt_count, r.results) == ("failed", "max_attempts_exceeded", 3, 0)
    assert i <= 4, "the loop must end: a poison job cannot restart workers forever"


# --- Q1 end to end ---------------------------------------------------------------------------------------------------------------------
def test_Q1_end_to_end_a_job_the_api_could_not_announce_is_announced_run_and_fetched_through_the_api(
        env, db_url, kafka_bootstrap, topic, procs, user_db, api_secret_key):
    seed_obs(user_db)
    c = env.client

    def ok(r):
        assert r.status_code in (200, 201), r.text
        return r.json()
    conn = ok(c.post("/v1/connections", json={"name": "real", "type": "postgres", "secret": user_db["password"],
                                              "config": {"host": user_db["host"], "port": user_db["port"],
                                                         "database": user_db["database"], "user": user_db["user"]}}))
    metric = ok(c.post("/v1/metrics", json={"name": "m-q1"}))
    mv = ok(c.post(f"/v1/metrics/{metric['id']}/versions", json={
        "sql_template": "SELECT variant, value FROM obs WHERE id <= :n", "metric_type": "continuous",
        "parameters": [{"name": "n", "type": "integer"}]}))
    eng = ok(c.post("/v1/engines", json={"name": "e-q1"}))
    ev = ok(c.post(f"/v1/engines/{eng['id']}/versions", json={"engine_name": "reference"}))
    ids = {"mv": mv["id"], "ev": ev["id"], "conn": conn["id"]}
    dead = KafkaJobPublisher("127.0.0.1:1", topic, timeout_seconds=1.0)          # the API cannot reach Kafka
    api = TestClient(create_app(ApiDeps(session_factory=env.factory, publisher=dead)), raise_server_exceptions=False)
    try:
        r = api.post("/v1/jobs", json=job_body(ids, parameters={"n": 1000000}), headers={"Idempotency-Key": "q1-e2e"})
        assert r.status_code == 202, r.text
        job_id = r.json()["id"]
    finally:
        dead.close(timeout=1)
    assert api.get(f"/v1/jobs/{job_id}").json()["status"] == "queued"
    a = spawn(procs, db_url, kafka_bootstrap, topic, group(), dispatcher=True, recovery=True, name="A")   # the dispatcher is the ONLY announcer
    wait_for(lambda: api.get(f"/v1/jobs/{job_id}").json()["status"] == "succeeded", "the worker to announce, run and store it",
             timeout=120, diag=lambda: a.diag() + str(api.get(f"/v1/jobs/{job_id}").json()))
    res = api.get(f"/v1/jobs/{job_id}/result")
    assert res.status_code == 200 and res.json()["job_id"] == job_id and res.json()["result"]["comparisons"]
    assert any(e.get("message") == "job_announced" for e in a.events())
    a.term()
    assert a.wait(40) == 0


# --- a REAL Kafka outage at process level ------------------------------------------------------------------------------------------
def test_a_real_kafka_outage_makes_the_worker_not_ready_never_not_live_and_it_recovers(db_url, procs, world, factory):
    """A private broker (the shared one must never stop) is stopped under a live worker process: readiness goes 503,
    liveness stays 200 for the whole outage, the process stays up; a job submitted DURING the outage (its announcement
    fails) is announced by the dispatcher and run once the broker is back."""
    from tests.kafka_private import PrivateBroker
    broker = PrivateBroker().start()
    try:
        name = f"o.{uuid.uuid4().hex[:8]}"
        ensure_topic(broker.bootstrap, name, 1, 1)
        p = spawn(procs, db_url, broker.bootstrap, name, group(), dispatcher=True, recovery=True, name="W")
        ready(p)
        broker.stop()
        wait_for(lambda: p.http("/readyz")[0] == 503, "readiness to drop during the Kafka outage", timeout=60, diag=p.diag)
        jid = world.submit()                                          # submitted while Kafka is down
        samples = []
        end = time.monotonic() + 8
        while time.monotonic() < end:
            samples.append(p.http("/healthz")[0])
            time.sleep(0.4)
        assert samples and set(samples) == {200}, f"liveness must stay 200 during a Kafka outage: {samples}"
        assert p.alive
        broker.resume()
        wait_for(lambda: p.http("/readyz")[0] == 200, "readiness to return after the outage", timeout=120, diag=p.diag)
        wait_for(lambda: row(factory, jid).status == "succeeded", "the job submitted during the outage to run", timeout=120,
                 diag=lambda: p.diag() + str(row(factory, jid)))
        assert row(factory, jid).results == 1
        p.term()
        assert p.wait(40) == 0
    finally:
        broker.remove()
