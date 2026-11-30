"""Component 7 Phase B, amendment A4: worker readiness requires the jobs topic to exist.

Why: experiment E2 (archived in the private research directory) showed that once a worker has seen the topic,
librdkafka's statistics keep reporting it (leader, active partitions, a steady group) after the topic is deleted, so the
worker stayed READY with no topic. Readiness now also needs fresh "topic" evidence from an explicit, bounded metadata
request made by the probe thread (`probe_topic`); the HTTP handler still only reads memory.

Navigation:
  rules (unit)        not ready with no / failed / stale topic evidence (reason "topic"); ready when fresh; liveness never
                      depends on the topic; the option is off unless asked for (Component 6 HealthState users unchanged)
  probe (unit)        ok only for an answered request naming an existing topic with partitions; an exception or a timeout
                      records False and does not raise; the client's queue is served without blocking
  configuration       the probe's client never asks the broker to auto-create a topic
  real broker         missing at start: not ready, live, nothing created; created: ready; deleted while ready: not ready
                      (reason topic), live; recreated: ready again. A member with no partition is ready.
  auto-create broker  on a broker that ALLOWS auto-creation, a worker probing a missing topic does not create it
"""
import time
import uuid

import pytest
from confluent_kafka.admin import AdminClient

from core.config import WorkerSettings
from core.worker.evidence import Beacons, EvidenceBoard
from core.worker.health import HealthState, probe_topic, topic_admin_config
from tests.invariants.test_jobs import secret_key  # noqa: F401  (fixture: the workers need STATLOOM_SECRET_KEY)
from tests.worker_procs import Proc, cleanup_all, fast_env, wait_for
from tests.worker_support import FakeClock

FAST_READINESS_CHECK = 1.0     # WORKER_READINESS_CHECK_SECONDS in tests.worker_procs.FAST
KAFKA_STATS_INTERVAL = 5.0     # statistics.interval.ms in core.worker.consumer


# --- the rules --------------------------------------------------------------------------------------------------------------
def state(clock, **kw):
    s = WorkerSettings()
    b, e = Beacons(clock), EvidenceBoard(clock)
    for n in ("main", "dispatch", "recovery", "probe"):
        b.register(n, s.liveness_stall_seconds)
    return HealthState(s, b, e, clock=clock, **kw), b, e


def test_readiness_requires_fresh_topic_evidence_when_asked_to():
    c = FakeClock()
    h, b, e = state(c, require_topic=True)
    e.record("postgres", True)
    e.record("kafka", True)
    assert not h.readiness() and h.reason() == "topic"                  # never observed
    e.record("topic", False)
    assert not h.readiness() and h.reason() == "topic"                  # observed missing
    e.record("topic", True)
    assert h.readiness() and h.reason() == "ready"
    c.advance(31)                                                       # a hung probe: topic evidence is stale
    e.record("postgres", True)
    e.record("kafka", True)
    assert not h.readiness() and h.reason() == "topic"
    e.record("topic", True)
    assert h.readiness()


def test_the_topic_never_affects_liveness():
    c = FakeClock()
    h, b, e = state(c, require_topic=True)
    e.record("topic", False)
    assert h.liveness(), "a missing topic is a readiness problem, never a restart"


def test_the_order_of_reasons_reports_the_broker_before_the_topic():
    c = FakeClock()
    h, b, e = state(c, require_topic=True)
    e.record("postgres", True)
    e.record("kafka", False)
    e.record("topic", False)
    assert h.reason() == "kafka"


def test_without_the_option_the_component_6_rules_are_unchanged():
    c = FakeClock()
    h, b, e = state(c)
    e.record("postgres", True)
    e.record("kafka", True)
    assert h.readiness(), "HealthState built without require_topic keeps the Component 6 behaviour"


# --- the probe --------------------------------------------------------------------------------------------------------------
class _Err:
    def name(self):
        return "UNKNOWN_TOPIC_OR_PART"


class _Md:
    def __init__(self, partitions, error=None):
        self.partitions, self.error = partitions, error


class FakeAdmin:
    def __init__(self, answer):
        self.answer, self.calls, self.polls = answer, [], []

    def list_topics(self, topic, timeout):
        self.calls.append((topic, timeout))
        if isinstance(self.answer, Exception):
            raise self.answer
        return type("Meta", (), {"topics": self.answer})()

    def poll(self, t):
        self.polls.append(t)


@pytest.mark.parametrize("answer, ok", [
    ({"jobs": _Md({0: 1, 1: 1})}, True),
    ({"jobs": _Md({}, _Err())}, False),                 # what a broker answers for a missing or deleted topic
    ({"jobs": _Md({})}, False),                         # no partitions
    ({}, False),                                        # absent from the answer
    (RuntimeError("KafkaException: timed out"), False),
])
def test_probe_topic_records_ok_only_for_an_existing_topic_with_partitions(answer, ok):
    e = EvidenceBoard(FakeClock())
    admin = FakeAdmin(answer)
    assert probe_topic(admin, "jobs", 2.5, e) is ok
    assert e.get("topic").ok is ok
    assert admin.calls == [("jobs", 2.5)], "one bounded request for exactly the jobs topic"
    assert admin.polls == [0], "the client's queue is served without blocking, also after a failure"


def test_the_probe_client_never_asks_for_auto_creation():
    import logging
    cfg = topic_admin_config("k:9092", logging.getLogger("x"))
    assert cfg["allow.auto.create.topics"] is False


# --- real broker, real worker process -------------------------------------------------------------------------------------------
@pytest.fixture
def procs(secret_key):  # noqa: F811
    made = []
    yield made
    cleanup_all(made)


def _exists(bootstrap, topic):
    md = AdminClient({"bootstrap.servers": bootstrap, "allow.auto.create.topics": False}).list_topics(topic, timeout=5).topics.get(topic)
    return md is not None and md.error is None and len(md.partitions) > 0


def _reasons(p):
    return [e.get("reason") for e in p.events() if e.get("message") == "readiness_changed"]


def _live_throughout(p, seconds):
    """An absence check: liveness stays 200 for a window (stated by the caller), sampled every 0.5 s."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        assert p.http("/healthz")[0] == 200, p.diag()
        time.sleep(0.5)


def test_a_worker_is_not_ready_without_the_topic_and_follows_it_being_created_deleted_and_recreated(db_url, kafka_bootstrap, procs):
    from core.api.kafka_publisher import ensure_topic
    topic = f"a4.{uuid.uuid4().hex[:10]}"
    p = Proc(fast_env(db_url, kafka_bootstrap, topic, 2), group=f"g.{uuid.uuid4().hex[:6]}", dispatcher=False, recovery=False)
    procs.append(p)
    wait_for(lambda: "worker_started" in p.logs(), "the worker to subscribe", diag=p.diag)
    # Missing at start: an absence check over a window long enough for several topic probes and a statistics report.
    window = 3 * FAST_READINESS_CHECK + KAFKA_STATS_INTERVAL + 2
    end = time.monotonic() + window
    while time.monotonic() < end:
        assert p.http("/readyz")[0] == 503 and p.http("/healthz")[0] == 200, p.diag()
        time.sleep(0.5)
    assert not _exists(kafka_bootstrap, topic), "probing a missing topic must not create it"
    ensure_topic(kafka_bootstrap, topic, 2, 1)
    wait_for(lambda: p.http("/readyz") == (200, b"ready"), "readiness once the topic exists", timeout=60, diag=p.diag)
    # Deleted while ready: Component 6 alone stayed ready here (E2). Now readiness drops, for the stated reason.
    admin = AdminClient({"bootstrap.servers": kafka_bootstrap})           # keep a reference until the future resolves
    admin.delete_topics([topic])[topic].result(30)
    wait_for(lambda: p.http("/readyz")[0] == 503, "readiness to drop after the topic was deleted", timeout=30, diag=p.diag)
    wait_for(lambda: "topic" in _reasons(p), "a readiness_changed event with reason topic", timeout=10, diag=p.diag)
    _live_throughout(p, 3)
    ensure_topic(kafka_bootstrap, topic, 2, 1)
    wait_for(lambda: p.http("/readyz") == (200, b"ready"), "readiness after the topic was recreated", timeout=60, diag=p.diag)
    p.term()
    assert p.wait(30) == 0


def test_a_member_with_no_partition_is_ready(db_url, kafka_bootstrap, procs):
    from core.api.kafka_publisher import ensure_topic
    topic = f"a4n.{uuid.uuid4().hex[:10]}"
    ensure_topic(kafka_bootstrap, topic, 1, 1)                                         # one partition, two members
    group = f"g.{uuid.uuid4().hex[:6]}"
    a = Proc(fast_env(db_url, kafka_bootstrap, topic, 1), group=group, dispatcher=False, recovery=False, name="a")
    b = Proc(fast_env(db_url, kafka_bootstrap, topic, 1), group=group, dispatcher=False, recovery=False, name="b")
    procs.extend([a, b])

    def assigned(p):
        got = [e.get("partition") for e in p.events() if e.get("message") == "assigned"]
        return got[-1] if got else None

    wait_for(lambda: {assigned(a), assigned(b)} == {0, 1}, "one member with the partition and one with none", timeout=90,
             diag=lambda: a.diag() + b.diag())
    for p in (a, b):
        wait_for(lambda: p.http("/readyz") == (200, b"ready"), f"{p.name} ready", timeout=60, diag=p.diag)


def test_a_worker_never_creates_the_topic_on_a_broker_that_allows_auto_creation(db_url, procs):
    from tests.kafka_private import PrivateBroker
    broker = PrivateBroker({"KAFKA_AUTO_CREATE_TOPICS_ENABLE": "true"})
    try:
        broker.start()
        topic = f"a4ac.{uuid.uuid4().hex[:10]}"
        p = Proc(fast_env(db_url, broker.bootstrap, topic, 2), group=f"g.{uuid.uuid4().hex[:6]}", dispatcher=False,
                 recovery=False)
        procs.append(p)
        wait_for(lambda: "worker_started" in p.logs(), "the worker to subscribe", diag=p.diag)
        # several topic probes (one per second) and statistics reports; then the topic must still not exist
        end = time.monotonic() + 3 * FAST_READINESS_CHECK + KAFKA_STATS_INTERVAL + 2
        while time.monotonic() < end:
            assert p.http("/readyz")[0] == 503, p.diag()
            time.sleep(0.5)
        assert not _exists(broker.bootstrap, topic), "the worker's probes (or its consumer) auto-created the jobs topic"
        p.term()
        assert p.wait(30) == 0
    finally:
        broker.remove()


def test_the_probe_bounds_its_request_when_the_broker_is_unreachable():
    import logging
    from tests.worker_procs import free_port
    e = EvidenceBoard()
    admin = AdminClient(topic_admin_config(f"127.0.0.1:{free_port()}", logging.getLogger("statloom.kafka.lib")))
    t0 = time.monotonic()
    assert probe_topic(admin, "jobs", 1.0, e) is False
    assert time.monotonic() - t0 < 5.0, "the metadata request must be bounded by its timeout"
    assert e.get("topic").ok is False
