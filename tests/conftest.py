"""Shared test fixtures (real Postgres, never SQLite: triggers and FOR UPDATE are Postgres behavior).

Navigation:
  pg_admin_url   session-wide Postgres: $TEST_PG_URL, else a throwaway local cluster
  fresh_db_url   a brand-new empty database per test (no migrations applied)
  db_url         same, migrated to head
  alembic_cfg    helper to build an Alembic Config pointed at a given URL
  user_db        a seeded "user database" for connector tests (table t, role app_user)
  pg_is_local    True when the throwaway cluster is in use (password-auth tests need it)
"""
import os
import shutil
import socket
import subprocess
import tempfile
import uuid

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text


APP_USER_PASSWORD = "correct-horse-battery"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def pg_admin_url():
    if os.environ.get("TEST_PG_URL"):
        yield os.environ["TEST_PG_URL"]
        return
    if not shutil.which("initdb"):
        pytest.skip("no Postgres available (set TEST_PG_URL or install initdb)")
    data = tempfile.mkdtemp(prefix="statloom_pg_")
    port = _free_port()
    subprocess.run(["initdb", "-D", data, "-U", "postgres", "-A", "trust"],
                   check=True, capture_output=True)
    # `app_user` must present a password over TCP (everyone else stays trust), so
    # connector tests can prove authentication failures are detected and redacted.
    hba = f"{data}/pg_hba.conf"
    with open(hba) as f:
        rules = f.read()
    with open(hba, "w") as f:
        f.write("host all app_user 127.0.0.1/32 scram-sha-256\n" + rules)
    subprocess.run(["pg_ctl", "-D", data, "-o", f"-p {port} -k {data}", "-w", "start",
                    "-l", f"{data}/log"], check=True, capture_output=True)
    try:
        url = f"postgresql+psycopg://postgres@127.0.0.1:{port}/postgres"
        admin = create_engine(url, isolation_level="AUTOCOMMIT")
        with admin.connect() as c:
            c.execute(text(f"CREATE ROLE app_user LOGIN PASSWORD '{APP_USER_PASSWORD}'"))
        admin.dispose()
        yield url
    finally:
        subprocess.run(["pg_ctl", "-D", data, "-m", "immediate", "stop"], capture_output=True)
        shutil.rmtree(data, ignore_errors=True)


def _alembic_cfg(url: str) -> Config:
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", url)
    return cfg


@pytest.fixture
def fresh_db_url(pg_admin_url):
    """An empty database (no migrations applied)."""
    name = f"t_{uuid.uuid4().hex[:12]}"
    admin = create_engine(pg_admin_url, isolation_level="AUTOCOMMIT")
    with admin.connect() as c:
        c.execute(text(f"CREATE DATABASE {name}"))
    url = pg_admin_url.rsplit("/", 1)[0] + f"/{name}"
    yield url
    with admin.connect() as c:
        c.execute(text(f"DROP DATABASE {name} WITH (FORCE)"))
    admin.dispose()


@pytest.fixture
def db_url(fresh_db_url):
    """A database migrated to head."""
    command.upgrade(_alembic_cfg(fresh_db_url), "head")
    return fresh_db_url


@pytest.fixture
def alembic_cfg():
    return _alembic_cfg


@pytest.fixture(scope="session")
def pg_is_local() -> bool:
    return not os.environ.get("TEST_PG_URL")


@pytest.fixture
def user_db(fresh_db_url, pg_is_local):
    """A seeded stand-in for a user's database. `user`/`password` connect as the admin
    (a role that CAN write, so read-only tests prove the connector, not the role)."""
    from sqlalchemy.engine import make_url

    u = make_url(fresh_db_url)
    engine = create_engine(fresh_db_url, isolation_level="AUTOCOMMIT")
    with engine.connect() as c:
        c.execute(text("CREATE TABLE t (id int PRIMARY KEY, name text)"))
        # Row 3's name is a SQL-injection payload, used to prove values are bound.
        c.execute(text("INSERT INTO t VALUES (1, 'alice'), (2, 'bob'), "
                       "(3, '''; DROP TABLE t; --')"))
        if pg_is_local:
            c.execute(text("GRANT ALL ON t TO app_user"))
    yield {"host": u.host, "port": u.port, "database": u.database,
           "user": u.username, "password": u.password or "unused", "engine": engine}
    engine.dispose()


# --- Kafka (Component 7) ------------------------------------------------------------------------
# Real-broker tests need a broker. Resolution order: $KAFKA_TEST_BOOTSTRAP (your own broker), else a
# throwaway container started with Docker from the SAME pinned image the Compose file uses. If neither
# is possible the tests FAIL with instructions (a silent skip would hide missing coverage); set
# STATLOOM_SKIP_KAFKA=1 to skip them explicitly.
import re
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
# Never `localhost`: it resolves to ::1 first, Docker publishes only on IPv4, and every refused IPv6 attempt makes the
# client back off. That produced multi-second first-publish latency and intermittent failures (see Component 7 plan).
KAFKA_TEST_HOST = "127.0.0.1"


def kafka_image() -> str:
    m = re.search(r"image:\s*(apache/kafka:\S+)", (_ROOT / "docker-compose.yml").read_text())
    assert m, "docker-compose.yml has no pinned apache/kafka image"
    return m.group(1)


def _docker_ok() -> bool:
    return bool(shutil.which("docker")) and subprocess.run(
        ["docker", "info"], capture_output=True).returncode == 0


@pytest.fixture(scope="session")
def kafka_bootstrap():
    if os.environ.get("STATLOOM_SKIP_KAFKA") == "1":
        pytest.skip("Kafka tests explicitly skipped (STATLOOM_SKIP_KAFKA=1)")
    if os.environ.get("KAFKA_TEST_BOOTSTRAP"):
        yield os.environ["KAFKA_TEST_BOOTSTRAP"]
        return
    if not _docker_ok():
        pytest.fail("Kafka integration tests need a broker: start Docker, or set KAFKA_TEST_BOOTSTRAP to a "
                    "broker you run, or set STATLOOM_SKIP_KAFKA=1 to skip these tests explicitly.",
                    pytrace=False)
    from confluent_kafka.admin import AdminClient

    port = _free_port()
    name = f"statloom-test-kafka-{uuid.uuid4().hex[:8]}"
    env = {
        "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": f"PLAINTEXT://:{port},CONTROLLER://:9093",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://{KAFKA_TEST_HOST}:{port}",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
        "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
    }
    cmd = ["docker", "run", "-d", "--rm", "--name", name, "-p", f"127.0.0.1:{port}:{port}"]
    for k, v in env.items():
        cmd += ["-e", f"{k}={v}"]
    started = subprocess.run(cmd + [kafka_image()], capture_output=True, text=True)
    if started.returncode != 0:
        pytest.fail(f"could not start the Kafka test container: {started.stderr.strip()[:300]}", pytrace=False)
    bootstrap = f"{KAFKA_TEST_HOST}:{port}"
    try:
        admin = AdminClient({"bootstrap.servers": bootstrap})
        deadline = time.monotonic() + 90
        while True:
            try:
                admin.list_topics(timeout=3)
                break
            except Exception:  # noqa: BLE001  broker still starting
                if time.monotonic() > deadline:
                    pytest.fail("the Kafka test container did not become ready within 90 seconds", pytrace=False)
                time.sleep(1)
        yield bootstrap
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)


@pytest.fixture
def jobs_topic(kafka_bootstrap):
    """A topic unique to this test (so stale messages and parallel runs cannot interfere), 6 partitions."""
    from core.api.kafka_publisher import ensure_topic

    name = f"t.{uuid.uuid4().hex[:12]}"
    ensure_topic(kafka_bootstrap, name, 6, 1)
    return name


def _assign_all(consumer, topic: str) -> None:
    """Read every partition from the beginning WITHOUT joining a consumer group. Group joins add
    seconds of coordinator latency (and create internal topics) that made these tests flaky on a cold broker."""
    from confluent_kafka import OFFSET_BEGINNING, TopicPartition

    meta = consumer.list_topics(topic, timeout=15).topics[topic]
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in meta.partitions])


def read_topic(bootstrap: str, topic: str, expected: int, timeout: float = 20.0, settle: float = 1.0):
    """Read a topic from the beginning with a unique consumer group. Returns [(key_bytes, value_bytes)].
    After `expected` messages arrive, keeps reading for `settle` seconds so EXTRA messages are seen too."""
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"g.{uuid.uuid4().hex[:12]}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    out = []
    try:
        _assign_all(c, topic)
        deadline = time.monotonic() + timeout
        settle_until = None
        while time.monotonic() < deadline:
            msg = c.poll(0.25)
            if msg is not None and msg.error() is None:
                out.append((msg.key(), msg.value()))
            if len(out) >= expected:
                settle_until = settle_until or time.monotonic() + settle
                if time.monotonic() >= settle_until:
                    break
    finally:
        c.close()
    return out


@pytest.fixture
def restore_logging():
    """Tests that call configure_logging (directly or through build_app) change global logging state;
    put it back afterwards so other tests see what they expect."""
    import logging

    root = logging.getLogger()
    saved = (list(root.handlers), root.level)
    names = ["sqlalchemy", "urllib3", "asyncio", "uvicorn", "uvicorn.error", "uvicorn.access"]
    saved_loggers = {n: (logging.getLogger(n).level, list(logging.getLogger(n).handlers),
                         logging.getLogger(n).propagate, logging.getLogger(n).disabled) for n in names}
    yield
    root.handlers[:] = saved[0]
    root.setLevel(saved[1])
    for n, (lvl, hs, prop, dis) in saved_loggers.items():
        lg = logging.getLogger(n)
        lg.setLevel(lvl); lg.handlers[:] = hs; lg.propagate = prop; lg.disabled = dis
