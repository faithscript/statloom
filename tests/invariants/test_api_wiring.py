"""Component 7: the API built from the environment, against real Postgres and a real Kafka broker.

Navigation:
  happy path          app_from_env wiring: submit commits, then the id is on the topic
  Q1 demonstrated     broker unreachable: 202, job stays queued, failure logged by type (recovery is Component 6)
  fail fast           missing or invalid settings stop startup naming the variable; nothing is left running
  liveness/readiness  database unreachable or behind: the app starts, /readyz is 503, /healthz is 200
  event loop          a slow synchronous publish does not stall other requests
  shutdown            publisher closed (bounded), database engine disposed even if publisher cleanup fails
"""
import asyncio
import inspect
import json
import logging
import socket
import threading
import time
import uuid

import httpx
import pytest
from cryptography.fernet import Fernet
from fastapi.testclient import TestClient
from sqlalchemy import text

from core.api import ApiDeps, create_app
from core.api.main import build_app, shutdown_resources
from core.api.routes import jobs as jobs_routes
from core.config import ConfigError
from core.db.session import get_engine, get_session_factory
from tests.conftest import read_topic
from tests.invariants.test_api_phase_b import job_count, register, submit

PASSWORD = "SUPERSECRETPW-wiring"


def _dead_address() -> str:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{s.getsockname()[1]}"


@pytest.fixture
def wired(monkeypatch, db_url, kafka_bootstrap, jobs_topic, restore_logging):
    """Environment for a fully wired app: migrated Postgres, real broker, a unique topic."""
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("STATLOOM_SECRET_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", kafka_bootstrap)
    monkeypatch.setenv("KAFKA_JOBS_TOPIC", jobs_topic)
    monkeypatch.setenv("PUBLISH_TIMEOUT_SECONDS", "5")
    return monkeypatch


class _Env:
    def __init__(self, client, db_url):
        self.client, self.db_url = client, db_url
        self.engine = get_engine(db_url)
        self.factory = get_session_factory(self.engine)


def _publisher_threads():
    return [t for t in threading.enumerate() if t.name == "kafka-publisher-poll" and t.is_alive()]


# --- happy path ------------------------------------------------------------------------------------
def test_a_submitted_job_is_committed_and_its_id_is_on_the_real_topic(wired, db_url, kafka_bootstrap, jobs_topic):
    app = build_app()
    with TestClient(app) as client:
        assert client.get("/readyz").status_code == 200
        env = _Env(client, db_url)
        ids = register(env)
        r = submit(env, ids)
        assert r.status_code == 202
        job_id = r.json()["id"]
        with env.engine.connect() as c:
            assert c.execute(text("SELECT status FROM job WHERE id = :i"), {"i": job_id}).scalar() == "queued"
    (key, value), = read_topic(kafka_bootstrap, jobs_topic, 1)
    assert key == job_id.encode() and json.loads(value) == {"job_id": job_id}


def test_a_replay_with_the_same_key_publishes_nothing_more(wired, db_url, kafka_bootstrap, jobs_topic):
    with TestClient(build_app()) as client:
        env = _Env(client, db_url)
        ids = register(env)
        first = submit(env, ids, key="same-key")
        again = submit(env, ids, key="same-key")
        assert again.headers["Idempotent-Replayed"] == "true" and again.json()["id"] == first.json()["id"]
    assert len(read_topic(kafka_bootstrap, jobs_topic, 1, settle=2.0)) == 1


# --- Q1, demonstrated and not solved --------------------------------------------------------------
def test_with_an_unreachable_broker_the_job_is_stored_and_still_answered_and_stays_queued(
        wired, db_url, caplog):
    """The dual-write gap, made visible. Recovery is deliberately NOT implemented here (Component 6).
    The broker address is one where nothing listens, so in THIS controlled scenario nothing can have been
    delivered; that is not a claim about every failed publish (an unconfirmed publish can still have been
    stored by the broker)."""
    wired.setenv("KAFKA_BOOTSTRAP_SERVERS", _dead_address())
    wired.setenv("PUBLISH_TIMEOUT_SECONDS", "1")
    caplog.set_level(logging.ERROR)
    with TestClient(build_app()) as client:
        env = _Env(client, db_url)
        ids = register(env)
        t0 = time.monotonic()
        r = submit(env, ids)
        elapsed = time.monotonic() - t0
        assert r.status_code == 202 and r.json()["status"] == "queued"
        assert elapsed < 4.0                                          # bounded by the publish deadline
        with env.engine.connect() as c:
            assert c.execute(text("SELECT status, claimed_by FROM job")).all() == [("queued", None)]
    messages = [rec.getMessage() for rec in caplog.records]
    assert any("publish failed (PublishFailed)" in m and "job stays queued" in m for m in messages)
    # The publish-failure record itself carries only the exception type: no broker address, no payload.
    failure = [rec for rec in caplog.records if "publish failed" in rec.getMessage()]
    assert len(failure) == 1 and "127.0.0.1" not in failure[0].getMessage() and failure[0].exc_info is None
    assert failure[0].job_id == r.json()["id"] and failure[0].request_id


# --- fail fast ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("var", ["DATABASE_URL", "STATLOOM_SECRET_KEY"])
def test_missing_required_settings_stop_startup_and_leave_nothing_running(wired, var):
    before = len(_publisher_threads())
    wired.delenv(var)
    with pytest.raises(ConfigError, match=var):
        build_app()
    assert len(_publisher_threads()) == before


def test_a_bad_key_stops_startup_without_echoing_it(wired):
    wired.setenv("STATLOOM_SECRET_KEY", "not-a-key-canary-8841")
    with pytest.raises(ConfigError) as ei:
        build_app()
    assert "canary-8841" not in str(ei.value) and "STATLOOM_SECRET_KEY" in str(ei.value)


# --- liveness and readiness -----------------------------------------------------------------------
def test_an_unreachable_database_does_not_stop_startup_it_makes_readiness_503(wired):
    wired.setenv("DATABASE_URL", f"postgresql+psycopg://u:{PASSWORD}@127.0.0.1:{_dead_address().split(':')[1]}/db")
    with TestClient(build_app()) as client:
        assert client.get("/healthz").status_code == 200
        r = client.get("/readyz")
        assert r.status_code == 503 and PASSWORD not in r.text and "127.0.0.1" not in r.text


def test_a_database_behind_on_migrations_is_not_ready(wired, pg_admin_url):
    from sqlalchemy import create_engine
    name = f"t_{uuid.uuid4().hex[:12]}"
    admin = create_engine(pg_admin_url, isolation_level="AUTOCOMMIT")
    with admin.connect() as c:
        c.execute(text(f"CREATE DATABASE {name}"))                    # a database no migration has touched
    wired.setenv("DATABASE_URL", pg_admin_url.rsplit("/", 1)[0] + f"/{name}")
    with TestClient(build_app()) as client:
        assert client.get("/healthz").status_code == 200
        r = client.get("/readyz")
        assert r.status_code == 503 and r.json()["error"]["code"] == "schema_mismatch"
    get_engine(pg_admin_url.rsplit("/", 1)[0] + f"/{name}").dispose()
    with admin.connect() as c:
        c.execute(text(f"DROP DATABASE {name} WITH (FORCE)"))
    admin.dispose()


# --- the event loop ---------------------------------------------------------------------------------
class _SlowPublisher:
    def __init__(self, seconds):
        self.seconds, self.calls = seconds, 0

    def publish(self, job_id):
        self.calls += 1
        time.sleep(self.seconds)           # a synchronous, blocking publish


def test_the_job_route_is_a_plain_function_so_it_runs_in_the_thread_pool():
    assert not inspect.iscoroutinefunction(jobs_routes.submit_job_route)


def test_a_slow_publish_does_not_stall_other_requests(db_url, monkeypatch):
    monkeypatch.setenv("STATLOOM_SECRET_KEY", Fernet.generate_key().decode())
    slow = _SlowPublisher(1.5)
    app = create_app(ApiDeps(session_factory=get_session_factory(get_engine(db_url)), publisher=slow))
    env = _Env(TestClient(app), db_url)
    ids = register(env)
    body = {"metric_version_id": ids["mv"], "engine_version_id": ids["ev"], "connection_id": ids["conn"],
            "parameters": {"d": "2024-01-01"}, "engine_params": {}, "control_variant": "control"}

    async def scenario():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as ac:
            submit_task = asyncio.create_task(ac.post("/v1/jobs", json=body, headers={"Idempotency-Key": "slow-1"}))
            await asyncio.sleep(0.3)                                   # the submit is now inside the slow publish
            t0 = time.monotonic()
            health = await ac.get("/healthz")
            health_elapsed = time.monotonic() - t0
            resp = await submit_task
            return health.status_code, health_elapsed, resp.status_code

    health_status, health_elapsed, submit_status = asyncio.run(scenario())
    assert health_status == 200 and submit_status == 202 and slow.calls == 1
    assert health_elapsed < 0.75                                       # not queued behind the 1.5 s publish


# --- shutdown ----------------------------------------------------------------------------------------
class _Recorder:
    def __init__(self, fail=False):
        self.fail, self.closed_with, self.disposed = fail, None, False

    def close(self, timeout):
        self.closed_with = timeout
        if self.fail:
            raise RuntimeError(f"cleanup failed with {PASSWORD}")
        return 3

    def dispose(self):
        self.disposed = True


def test_the_engine_is_disposed_even_when_publisher_cleanup_fails(caplog):
    pub, eng = _Recorder(fail=True), _Recorder()
    caplog.set_level(logging.ERROR)
    assert shutdown_resources(pub, eng, 2.0) == 0
    assert eng.disposed and pub.closed_with == 2.0
    assert PASSWORD not in caplog.text and "RuntimeError" in caplog.text      # the type, never the text


def test_shutdown_reports_the_undelivered_count_and_disposes():
    pub, eng = _Recorder(), _Recorder()
    assert shutdown_resources(pub, eng, 1.0) == 3 and eng.disposed


def test_leaving_the_app_closes_the_publisher_and_stops_its_thread(wired):
    before = len(_publisher_threads())
    app = build_app()
    with TestClient(app):
        assert len(_publisher_threads()) == before + 1
    deadline = time.monotonic() + 5
    while len(_publisher_threads()) > before and time.monotonic() < deadline:
        time.sleep(0.05)
    assert len(_publisher_threads()) == before
