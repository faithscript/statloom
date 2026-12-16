"""core/worker/health.py: liveness and readiness (D12, W23).

Navigation:
  HealthState        compute liveness() and readiness() from beacons, evidence and a few flags (no I/O)
  serve              a tiny stdlib HTTP server: GET /healthz, GET /readyz; fixed generic bodies
  probe_postgres     one timer-driven check (SELECT 1 + schema current) that records evidence; run by the probe thread
  probe_topic        one timer-driven, fresh metadata request for the jobs topic (exists, has partitions); same thread

Liveness (restart me?) is LOCAL and bounded: every loop stamps a beacon around each sub-operation, and each operation has
its own timeout, so a dependency outage makes operations fail but they still return and stamp; only a single operation
that ignores its timeout (a hang), or a job past `job_max_runtime`, fails liveness. It never touches Postgres or Kafka,
so an outage cannot cause a restart storm. One exception reads Kafka evidence from memory: the consumer's fetcher
must keep sending fetch requests while its group is up and steady and a partition is assigned and unpaused; a fetcher
that stops for fetch_stall_seconds under those conditions fails liveness (the librdkafka stall in 09_consumer_stall).
An outage leaves the group not steady, which resets that clock, so it cannot cause a restart storm either. Readiness (send me work / roll out?) is computed at REQUEST time from
timestamped evidence: an observation older than its max age counts as failed, so a hung probe leaves the worker not
ready instead of a stale "ready". Kafka evidence is the client's own statistics (a live broker and a steady group join),
never "subscribe() returned"; a worker with no partitions is ready on that evidence (it has connectivity and membership,
not consumption). Probes never block on a dependency: they read memory. Bodies are fixed strings.

The jobs topic (Component 7 Phase B, amendment A4). The client's statistics cannot show that the topic is missing once
the worker has seen it: after the topic was deleted under a ready worker, librdkafka kept reporting it (leader, active
partitions, a steady group) for as long as we watched, and the worker stayed ready (experiment E2, archived). So a
worker built with `require_topic=True` also needs fresh "topic" evidence, recorded by `probe_topic` from an explicit
metadata request in the probe thread (bounded by its timeout; the handler still only reads memory). A member with no
assigned partitions is unaffected: the topic exists, so it stays ready.
"""
import logging
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable

from sqlalchemy import text

from core.db.session import check_schema_current

log = logging.getLogger("statloom.worker.health")

POSTGRES_MAX_AGE_FACTOR = 3
KAFKA_MAX_AGE_SECONDS = 15.0


class HealthState:
    def __init__(self, settings, beacons, evidence, *, clock=time.monotonic,
                 started: Callable[[], bool] = lambda: True, draining: Callable[[], bool] = lambda: False,
                 fatal: Callable[[], bool] = lambda: False,
                 attempt_started_at: Callable[[], float | None] = lambda: None,
                 attempt_lease_ok: Callable[[], bool] = lambda: True, require_topic: bool = False,
                 fetch_stalled: Callable[[], bool] = lambda: False) -> None:
        self._s, self._beacons, self._evidence, self._clock = settings, beacons, evidence, clock
        self._started, self._draining, self._fatal = started, draining, fatal
        self._attempt_started_at, self._attempt_lease_ok = attempt_started_at, attempt_lease_ok
        self._require_topic = require_topic
        self._fetch_stalled = fetch_stalled

    def _probe_max_age(self) -> float:
        return max(30.0, POSTGRES_MAX_AGE_FACTOR * self._s.readiness_check_seconds)

    def _topic_ok(self) -> bool:
        return not self._require_topic or self._evidence.fresh_ok("topic", self._probe_max_age())

    def liveness(self) -> bool:
        if self._beacons.overdue():
            return False
        began = self._attempt_started_at()
        if began is not None and self._clock() - began > self._s.job_max_runtime_seconds:
            return False                                       # a hung engine: the restart is what actually kills it
        return not self._fetch_stalled()

    def readiness(self) -> bool:
        if not self._started() or self._fatal() or self._draining():
            return False
        if not self._evidence.fresh_ok("postgres", self._probe_max_age()):
            return False
        if not self._evidence.fresh_ok("kafka", KAFKA_MAX_AGE_SECONDS):
            return False
        if not self._topic_ok():
            return False
        return self._attempt_lease_ok()

    def reason(self) -> str:
        """A fixed-vocabulary reason for a log event on a readiness change (never exposed over HTTP)."""
        if not self._started():
            return "starting"
        if self._fatal():
            return "fatal"
        if self._draining():
            return "draining"
        if not self._evidence.fresh_ok("postgres", self._probe_max_age()):
            return "postgres"
        if not self._evidence.fresh_ok("kafka", KAFKA_MAX_AGE_SECONDS):
            return "kafka"
        if not self._topic_ok():
            return "topic"
        return "lease" if not self._attempt_lease_ok() else "ready"


def probe_postgres(engine, evidence) -> bool:
    """SELECT 1 and the schema check through the probe's own engine (its timeouts bound it). Records the evidence."""
    ok = False
    try:
        with engine.connect() as c:
            c.execute(text("SELECT 1"))
        check_schema_current(engine)
        ok = True
    except Exception as e:  # noqa: BLE001  never log the exception text (it can carry a connection string)
        log.warning("postgres_probe_failed", extra={"reason": type(e).__name__.lower()[:60]})
    evidence.record("postgres", ok)
    return ok


def topic_admin_config(bootstrap_servers: str, logger: logging.Logger) -> dict:
    """The configuration of the client `probe_topic` uses. allow.auto.create.topics MUST stay False (see probe_topic)."""
    return {"bootstrap.servers": bootstrap_servers, "allow.auto.create.topics": False, "log_level": 3, "logger": logger}


def probe_topic(admin, topic: str, timeout: float, evidence) -> bool:
    """A FRESH metadata request for the jobs topic (never the client's cache, which keeps a deleted topic). ok when the
    broker answered within `timeout`, the topic exists and it has at least one partition. Records "topic" evidence.
    `admin` must be built with allow.auto.create.topics=false: by default librdkafka's admin/producer clients ask the
    broker to auto-create a topic named in a metadata request, and a broker that allows it would then create the jobs
    topic with its own defaults (observed in experiment A4 on a broker with auto-creation on)."""
    ok = False
    try:
        md = admin.list_topics(topic, timeout=timeout).topics.get(topic)
        ok = md is not None and md.error is None and len(md.partitions) > 0
    except Exception as e:  # noqa: BLE001  the type only; a client error text can name the broker
        log.warning("topic_probe_failed", extra={"reason": type(e).__name__.lower()[:60]})
    finally:
        poll = getattr(admin, "poll", None)
        if poll is not None:
            poll(0)                      # non-blocking: serve the client's queued log lines so they cannot pile up
    evidence.record("topic", ok)
    return ok


class _Handler(BaseHTTPRequestHandler):
    state: HealthState

    def _send(self, ok: bool, yes: bytes, no: bytes) -> None:
        body = yes if ok else no
        self.send_response(200 if ok else 503)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        if self.path == "/healthz":
            self._send(self.state.liveness(), b"ok", b"unhealthy")
        elif self.path == "/readyz":
            self._send(self.state.readiness(), b"ready", b"not ready")
        else:
            body = b"not found"
            self.send_response(404)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def log_message(self, *a):          # no access log: nothing about a request is worth a line
        return


def serve(state: HealthState, port: int, host: str = "0.0.0.0") -> tuple[ThreadingHTTPServer, threading.Thread]:
    handler = type("BoundHandler", (_Handler,), {"state": state})
    server = ThreadingHTTPServer((host, port), handler)
    server.daemon_threads = True
    t = threading.Thread(target=server.serve_forever, name="health", daemon=True)
    t.start()
    return server, t
