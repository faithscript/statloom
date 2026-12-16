"""Component 6, P7: liveness and readiness (D12, W23). Unit tests of the rules, then REAL worker processes.

Navigation:
  rules (unit)       liveness from beacons and a job past its max runtime; readiness from FRESH evidence only
  http (unit)        fixed generic bodies, 404 elsewhere, no detail
  dispatch bound     a publisher that blocks for its full timeout on every call does not fail liveness
  real process       liveness 200 and readiness 200 normally; Postgres blackholed: readiness 503, liveness 200, and it
                     recovers; draining: readiness 503, liveness 200; a job past max runtime: liveness 503
  startup            bad configuration exits 1 naming the variable; an unreachable Postgres or a schema behind the code
                     leaves a LIVE, not-ready worker that does not subscribe; it exits 0 on SIGTERM
"""
import time
import urllib.request
import uuid

import pytest
from sqlalchemy.engine import make_url

from core.config import WorkerSettings
from core.worker.evidence import Beacons, EvidenceBoard
from core.worker.health import HealthState, serve
from tests.invariants.test_jobs import factory, secret_key  # noqa: F401  (fixtures)
from tests.pg_fault_proxy import PgFaultProxy
from tests.worker_procs import Proc, cleanup_all, fast_env, free_port, wait_for
from tests.worker_support import FakeClock, build_world, seed_obs


# --- the rules ---------------------------------------------------------------------------------------------------------------
def state(clock, **kw):
    s = WorkerSettings()
    b, e = Beacons(clock), EvidenceBoard(clock)
    for n in ("main", "dispatch", "recovery", "probe"):
        b.register(n, s.liveness_stall_seconds)
    return HealthState(s, b, e, clock=clock, **kw), b, e


def test_liveness_fails_only_when_a_loop_stops_stamping_or_a_job_overruns():
    c = FakeClock()
    h, b, e = state(c, attempt_started_at=lambda: started["t"])
    started = {"t": None}
    assert h.liveness()
    c.advance(119)
    assert h.liveness()
    c.advance(2)                                                        # a loop silent for 121 s (> the 120 s default)
    assert not h.liveness()
    for n in ("main", "dispatch", "recovery", "probe"):
        b.stamp(n)
    assert h.liveness()
    started["t"] = c() - 3601                                           # a job past job_max_runtime
    assert not h.liveness()
    started["t"] = c() - 10
    assert h.liveness()


def test_liveness_fails_while_the_fetcher_is_stalled():
    stalled = {"v": False}
    h, _, _ = state(FakeClock(), fetch_stalled=lambda: stalled["v"])
    assert h.liveness()
    stalled["v"] = True
    assert not h.liveness()
    stalled["v"] = False
    assert h.liveness()


def test_liveness_never_depends_on_the_dependencies():
    c = FakeClock()
    h, b, e = state(c)
    e.record("postgres", False)
    e.record("kafka", False)
    assert h.liveness(), "a dependency outage must never fail liveness (restart storms)"
    assert not h.readiness()


def test_readiness_needs_fresh_evidence_for_every_dependency():
    c = FakeClock()
    flags = {"started": True, "draining": False, "fatal": False, "lease": True}
    h, b, e = state(c, started=lambda: flags["started"], draining=lambda: flags["draining"], fatal=lambda: flags["fatal"],
                    attempt_lease_ok=lambda: flags["lease"])
    assert not h.readiness() and h.reason() == "postgres"               # nothing observed yet
    e.record("postgres", True)
    assert not h.readiness() and h.reason() == "kafka"
    e.record("kafka", True)
    assert h.readiness() and h.reason() == "ready"
    c.advance(16)                                                       # the Kafka statistics stopped arriving (a stalled loop)
    assert not h.readiness() and h.reason() == "kafka"
    e.record("kafka", True)
    c.advance(31)                                                       # the probe thread hung: Postgres evidence is stale
    e.record("kafka", True)
    assert not h.readiness() and h.reason() == "postgres"
    e.record("postgres", True)
    assert h.readiness()
    for key, bad, why in (("started", False, "starting"), ("draining", True, "draining"), ("fatal", True, "fatal"),
                          ("lease", False, "lease")):
        flags[key] = bad
        assert not h.readiness() and h.reason() == why, key
        flags.update(started=True, draining=False, fatal=False, lease=True)
    assert h.readiness()


def test_a_recent_failure_is_not_evidence_of_health():
    c = FakeClock()
    h, b, e = state(c)
    e.record("kafka", True)
    e.record("postgres", False)
    assert not h.readiness()


# --- http ----------------------------------------------------------------------------------------------------------------------
def fetch(port, path):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=3) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def test_the_http_endpoints_return_fixed_generic_bodies():
    c = FakeClock()
    h, b, e = state(c)
    server, _ = serve(h, 0, "127.0.0.1")
    port = server.server_address[1]
    try:
        assert fetch(port, "/healthz") == (200, b"ok") and fetch(port, "/readyz") == (503, b"not ready")
        e.record("postgres", True)
        e.record("kafka", True)
        assert fetch(port, "/readyz") == (200, b"ready")
        c.advance(500)
        assert fetch(port, "/healthz") == (503, b"unhealthy")
        assert fetch(port, "/nope")[0] == 404 and fetch(port, "/healthz?x=postgresql://u:p@h/d")[0] == 404
    finally:
        server.shutdown()


# --- real processes ----------------------------------------------------------------------------------------------------------------
@pytest.fixture
def topic(kafka_bootstrap):
    from core.api.kafka_publisher import ensure_topic
    name = f"h.{uuid.uuid4().hex[:10]}"
    ensure_topic(kafka_bootstrap, name, 2, 1)
    return name


@pytest.fixture
def procs():
    made = []
    yield made
    cleanup_all(made)


def test_a_healthy_worker_is_live_and_ready_and_a_draining_one_is_live_but_not_ready(db_url, kafka_bootstrap, topic, procs, user_db,
                                                                                    factory):
    seed_obs(user_db)
    w = build_world(factory, user_db)
    jid = w.submit()
    p = Proc(fast_env(db_url, kafka_bootstrap, topic, 2), hooks={"after_compute": {"action": "hold"}}, group=f"g.{uuid.uuid4().hex[:6]}",
             dispatcher=False, recovery=False)
    procs.append(p)
    wait_for(lambda: p.http("/healthz")[0] == 200, "liveness", diag=p.diag)
    wait_for(lambda: p.http("/readyz") == (200, b"ready"), "readiness (a live broker, a steady group, Postgres)", diag=p.diag)
    from tests.invariants.test_worker_consumer import produce
    produce(kafka_bootstrap, topic, [jid])
    p.wait_reached("after_compute")
    p.term()                                                             # draining with a job in flight
    wait_for(lambda: p.http("/readyz")[0] == 503, "readiness to drop while draining", diag=p.diag)
    assert p.http("/healthz")[0] == 200, "a draining worker is still alive"
    p.release("after_compute")
    assert p.wait(60) == 0


def test_a_job_past_its_maximum_runtime_fails_liveness(db_url, kafka_bootstrap, topic, procs, user_db, factory):
    seed_obs(user_db)
    w = build_world(factory, user_db)
    jid = w.submit()
    p = Proc(fast_env(db_url, kafka_bootstrap, topic, 2, WORKER_JOB_MAX_RUNTIME_SECONDS=6, WORKER_SHUTDOWN_GRACE_SECONDS=1,
                      WORKER_RELEASE_BUDGET_SECONDS=1, WORKER_CLEANUP_BUDGET_SECONDS=1),
             hooks={"after_compute": {"action": "stubborn"}}, group=f"g.{uuid.uuid4().hex[:6]}", dispatcher=False, recovery=False)
    procs.append(p)
    wait_for(lambda: p.http("/readyz")[0] == 200, "ready", diag=p.diag)
    from tests.invariants.test_worker_consumer import produce
    produce(kafka_bootstrap, topic, [jid])
    p.wait_reached("after_compute")
    assert p.http("/healthz")[0] == 200
    wait_for(lambda: p.http("/healthz")[0] == 503, "liveness to fail once the job overran", timeout=40, diag=p.diag)
    p.term()
    assert p.wait(30) == 3, "an executor that never returns must end in a forced exit (code 3)"


def test_postgres_unreachable_makes_the_worker_not_ready_but_never_not_live_and_it_recovers(db_url, kafka_bootstrap, topic, procs):
    u = make_url(db_url)
    proxy = PgFaultProxy(u.host, u.port)
    try:
        p = Proc(fast_env(proxy.url_for(db_url), kafka_bootstrap, topic, 2), group=f"g.{uuid.uuid4().hex[:6]}", dispatcher=False,
                 recovery=False)
        procs.append(p)
        wait_for(lambda: p.http("/readyz")[0] == 200, "ready through the proxy", diag=p.diag)
        proxy.blackhole(True)
        proxy.drop_all()
        wait_for(lambda: p.http("/readyz")[0] == 503, "readiness to fail while Postgres is unreachable", timeout=60, diag=p.diag)
        for _ in range(10):                                              # and liveness stays 200 throughout the outage
            assert p.http("/healthz")[0] == 200, p.diag()
            time.sleep(0.3)
        proxy.blackhole(False)
        proxy.drop_all()
        wait_for(lambda: p.http("/readyz")[0] == 200, "readiness to return after the outage", timeout=60, diag=p.diag)
        p.term()
        assert p.wait(30) == 0
    finally:
        proxy.close()


# --- startup ---------------------------------------------------------------------------------------------------------------------------
def test_bad_configuration_exits_one_naming_the_variable_and_never_the_value(db_url, kafka_bootstrap, topic, procs):
    p = Proc(fast_env(db_url, kafka_bootstrap, topic, 2, WORKER_LEASE_SECONDS="not-a-number-9921"), module="core.worker.main")
    procs.append(p)
    assert p.wait(60) == 1
    out = p.logs()
    assert "WORKER_LEASE_SECONDS" in out and "not-a-number-9921" not in out


def test_an_unreachable_postgres_at_start_leaves_a_live_not_ready_worker_that_does_not_subscribe(kafka_bootstrap, topic, procs, db_url):
    dead = make_url(db_url).set(host="127.0.0.1", port=free_port()).render_as_string(hide_password=False)
    p = Proc(fast_env(dead, kafka_bootstrap, topic, 2), group=f"g.{uuid.uuid4().hex[:6]}")
    procs.append(p)
    wait_for(lambda: p.http("/healthz")[0] == 200, "liveness while Postgres is absent", diag=p.diag)
    time.sleep(4)                                                        # (several back-off rounds; nothing to wait FOR here)
    assert p.alive and p.http("/healthz")[0] == 200 and p.http("/readyz")[0] == 503
    assert "worker_started" not in p.logs(), "the consumer must not subscribe before Postgres has been confirmed"
    p.term()
    assert p.wait(30) == 0


def test_a_schema_behind_the_code_leaves_the_worker_not_ready(fresh_db_url, kafka_bootstrap, topic, procs):
    p = Proc(fast_env(fresh_db_url, kafka_bootstrap, topic, 2), group=f"g.{uuid.uuid4().hex[:6]}")      # never migrated
    procs.append(p)
    wait_for(lambda: p.http("/healthz")[0] == 200, "liveness", diag=p.diag)
    time.sleep(3)
    assert p.http("/readyz")[0] == 503 and "worker_started" not in p.logs()
    p.term()
    assert p.wait(30) == 0
