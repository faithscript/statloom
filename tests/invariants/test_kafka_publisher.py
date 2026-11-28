"""Component 7: the real Kafka publisher against a real broker.

Navigation:
  what goes on the queue      key = job id, value = {"job_id": ...} only
  healthy-broker behavior     observations under a working broker (NOT universal delivery guarantees)
  bounded failure             unreachable broker, missing topic, queue saturation: PublishFailed, never a hang
  isolation                   one shared producer, per-message completion state
  shutdown                    bounded close, undelivered messages counted
  topic setup                 ensure_topic creates, is idempotent, and verifies instead of accepting

Every test uses its own topic and consumer group, so stale messages and other runs cannot interfere.
"PublishFailed" means delivery NOT CONFIRMED; the only test that asserts nothing was delivered uses a
broker address where nothing listens, which is the one scenario where that can be said.
"""
import json
import socket
import threading
import time
import uuid

import pytest
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from core.api.kafka_publisher import KafkaJobPublisher, TopicConfigError, ensure_topic
from core.api.publisher import PublishFailed
from tests.conftest import read_topic


def _dead_address() -> str:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{s.getsockname()[1]}"      # the port is released: nothing listens on it


@pytest.fixture
def publisher(kafka_bootstrap, jobs_topic):
    p = KafkaJobPublisher(kafka_bootstrap, jobs_topic, timeout_seconds=10)
    yield p
    p.close(5)


# --- what goes on the queue (healthy broker) -------------------------------------------------------
def test_a_published_id_arrives_with_the_id_as_key_and_only_the_id_as_value(publisher, kafka_bootstrap, jobs_topic):
    job_id = str(uuid.uuid4())
    publisher.publish(job_id)
    (key, value), = read_topic(kafka_bootstrap, jobs_topic, 1)
    assert key == job_id.encode()
    assert json.loads(value) == {"job_id": job_id}
    assert value == json.dumps({"job_id": job_id}, separators=(",", ":")).encode()   # nothing else


def test_publishing_the_same_id_twice_is_two_messages(publisher, kafka_bootstrap, jobs_topic):
    """At-least-once: the publisher does not deduplicate. A consumer must tolerate the repeat (Component 6)."""
    job_id = str(uuid.uuid4())
    publisher.publish(job_id)
    publisher.publish(job_id)
    assert len(read_topic(kafka_bootstrap, jobs_topic, 2)) == 2


def _read_with_partitions(bootstrap, topic, expected, timeout=30.0):
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"g.{uuid.uuid4().hex[:12]}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    out = []
    try:
        from tests.conftest import _assign_all
        _assign_all(c, topic)
        deadline = time.monotonic() + timeout
        while len(out) < expected and time.monotonic() < deadline:
            msg = c.poll(0.25)
            if msg is not None and msg.error() is None:
                out.append((msg.key().decode(), msg.partition()))
    finally:
        c.close()
    return out


def test_same_key_goes_to_the_same_partition_and_keys_spread_across_partitions(kafka_bootstrap, jobs_topic):
    p = KafkaJobPublisher(kafka_bootstrap, jobs_topic, timeout_seconds=10)
    ids = [str(uuid.uuid4()) for _ in range(40)]
    for i in ids + ids:                                   # every key twice
        p.publish(i)
    p.close(5)
    got = _read_with_partitions(kafka_bootstrap, jobs_topic, 80)
    assert len(got) == 80
    partitions_by_key = {}
    for key, part in got:
        partitions_by_key.setdefault(key, set()).add(part)
    assert all(len(parts) == 1 for parts in partitions_by_key.values())     # a key never moves between partitions
    assert len({next(iter(parts)) for parts in partitions_by_key.values()}) >= 3   # 40 keys over 6 partitions: spread


# --- bounded failure ---------------------------------------------------------------------------------
def test_an_unreachable_broker_fails_within_the_deadline_with_no_detail(jobs_topic):
    dead = _dead_address()
    p = KafkaJobPublisher(dead, jobs_topic, timeout_seconds=1.0)
    t0 = time.monotonic()
    with pytest.raises(PublishFailed) as ei:
        p.publish(str(uuid.uuid4()))
    elapsed = time.monotonic() - t0
    p.close(1)
    assert elapsed < 3.0                                   # bounded (deadline 1s, generous margin)
    assert dead not in str(ei.value) and str(ei.value) == ""   # no host, no payload in the error
    assert p.unconfirmed == 1


def test_a_missing_topic_fails_and_is_not_created(kafka_bootstrap):
    name = f"missing.{uuid.uuid4().hex[:10]}"
    p = KafkaJobPublisher(kafka_bootstrap, name, timeout_seconds=3.0)
    t0 = time.monotonic()
    with pytest.raises(PublishFailed):
        p.publish(str(uuid.uuid4()))
    assert time.monotonic() - t0 < 6.0
    p.close(2)
    meta = AdminClient({"bootstrap.servers": kafka_bootstrap}).list_topics(name, timeout=10).topics.get(name)
    assert meta is None or meta.error is not None           # the broker did not auto-create it


def test_local_queue_saturation_is_bounded_too(jobs_topic):
    """A tiny local queue and a broker that never answers: every publish still returns within the deadline."""
    p = KafkaJobPublisher(_dead_address(), jobs_topic, timeout_seconds=1.0,
                          extra_config={"queue.buffering.max.messages": 1})
    results, started = [], time.monotonic()

    def go():
        try:
            p.publish(str(uuid.uuid4()))
            results.append("ok")
        except PublishFailed:
            results.append("failed")

    threads = [threading.Thread(target=go) for _ in range(8)]
    [t.start() for t in threads]
    [t.join(timeout=10) for t in threads]
    p.close(1)
    assert not any(t.is_alive() for t in threads)
    assert results == ["failed"] * 8
    assert time.monotonic() - started < 5.0


# --- concurrency and isolation ------------------------------------------------------------------------
def test_concurrent_publishes_each_arrive_exactly_once(publisher, kafka_bootstrap, jobs_topic):
    ids = [str(uuid.uuid4()) for _ in range(60)]
    errors = []

    def go(i):
        try:
            publisher.publish(i)
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=go, args=(i,)) for i in ids]
    [t.start() for t in threads]
    [t.join(timeout=30) for t in threads]
    assert not errors
    got = [json.loads(v)["job_id"] for _, v in read_topic(kafka_bootstrap, jobs_topic, 60)]
    assert sorted(got) == sorted(ids)                       # healthy broker: each exactly once


class _SelectiveProducer:
    """Wraps the real producer to give individual publishes different fates: ids starting `lost-` are never
    sent (their delivery callback never fires: a lost acknowledgement), ids starting `bad-` go to a topic that
    does not exist (a real delivery error), everything else is sent normally."""

    def __init__(self, real, missing_topic):
        self.real, self.missing = real, missing_topic

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if key.startswith(b"lost-"):
            return
        if key.startswith(b"bad-"):
            topic = self.missing
        return self.real.produce(topic, key=key, value=value, on_delivery=on_delivery)

    def __getattr__(self, name):
        return getattr(self.real, name)


def test_one_publish_failing_or_hanging_does_not_affect_the_others(kafka_bootstrap, jobs_topic):
    """Establishes APPLICATION-LEVEL independence: each publish has its own completion slot and callback, so one
    publish failing, timing out, or never being acknowledged cannot complete, fail, or delay another publish's
    wait. It does NOT claim anything about Kafka's own producer internals (connection state, idempotent-producer
    sequencing, shared delivery timeout); those are not isolated per message and are not tested here."""
    from confluent_kafka import Producer

    deadline = 3.0
    real = Producer({"bootstrap.servers": kafka_bootstrap, "enable.idempotence": True,
                     "delivery.timeout.ms": int(deadline * 1000)})
    p = KafkaJobPublisher(kafka_bootstrap, jobs_topic, timeout_seconds=deadline,
                          producer=_SelectiveProducer(real, f"missing.{uuid.uuid4().hex[:8]}"))
    ids = ([f"good-{i}" for i in range(15)] + [f"bad-{i}" for i in range(3)] + [f"lost-{i}" for i in range(3)])
    outcome, elapsed = {}, {}

    def go(i):
        t0 = time.monotonic()
        try:
            p.publish(i)
            outcome[i] = "ok"
        except PublishFailed:
            outcome[i] = "failed"
        elapsed[i] = time.monotonic() - t0

    threads = [threading.Thread(target=go, args=(i,)) for i in ids]
    [t.start() for t in threads]
    [t.join(timeout=30) for t in threads]
    p.close(3)
    detail = {i: (outcome.get(i), round(elapsed.get(i, -1), 2)) for i in ids}
    assert all(outcome[i] == "ok" for i in ids if i.startswith("good-")), detail
    assert all(outcome[i] == "failed" for i in ids if not i.startswith("good-")), detail
    # the hung publishes waited for their own deadline; the healthy ones did not wait with them
    assert all(elapsed[i] < deadline for i in ids if i.startswith("good-")), detail
    assert all(elapsed[i] >= deadline * 0.8 for i in ids if i.startswith("lost-")), detail
    assert p.unconfirmed == 6
    got = sorted(json.loads(v)["job_id"] for _, v in read_topic(kafka_bootstrap, jobs_topic, 15))
    assert got == sorted(i for i in ids if i.startswith("good-"))


class _CountingProducer:
    def __init__(self, real):
        self.real, self.flushes = real, 0

    def flush(self, *a, **k):
        self.flushes += 1
        return self.real.flush(*a, **k)

    def __getattr__(self, name):
        return getattr(self.real, name)


def test_a_healthy_publish_produces_no_client_connection_errors(kafka_bootstrap, jobs_topic, caplog):
    """Regression for the intermittent failures of the isolation test. The cause was the broker address, not the
    publisher: advertising `localhost` made the client try ::1 first (refused), back off, and retry, which cost
    seconds on the first publishes. A correctly addressed broker leaves the client's error log empty."""
    import logging
    caplog.set_level(logging.DEBUG, logger="statloom.kafka.lib")
    p = KafkaJobPublisher(kafka_bootstrap, jobs_topic, timeout_seconds=10)
    threads = [threading.Thread(target=p.publish, args=(str(uuid.uuid4()),)) for _ in range(15)]
    [t.start() for t in threads]
    [t.join(timeout=30) for t in threads]
    p.close(5)
    noisy = [r.getMessage() for r in caplog.records if r.name == "statloom.kafka.lib"]
    assert noisy == [], noisy
    assert "localhost" not in kafka_bootstrap


def test_publishing_does_not_flush_the_whole_producer(kafka_bootstrap, jobs_topic):
    """The shared producer is never flushed per request: only close() may flush."""
    from confluent_kafka import Producer

    counting = _CountingProducer(Producer({"bootstrap.servers": kafka_bootstrap, "enable.idempotence": True}))
    p = KafkaJobPublisher(kafka_bootstrap, jobs_topic, timeout_seconds=10, producer=counting)
    for _ in range(5):
        p.publish(str(uuid.uuid4()))
    assert counting.flushes == 0
    p.close(5)
    assert counting.flushes == 1          # close() is the one place that flushes, and only once


# --- shutdown -------------------------------------------------------------------------------------------
def test_close_is_bounded_and_reports_undelivered_messages(jobs_topic):
    p = KafkaJobPublisher(_dead_address(), jobs_topic, timeout_seconds=30.0)     # would wait 30s on its own
    outcome = []

    def go():
        try:
            p.publish(str(uuid.uuid4()))
            outcome.append("ok")
        except PublishFailed:
            outcome.append("failed")

    t = threading.Thread(target=go)
    t.start()
    time.sleep(0.5)                         # let the message reach the local queue
    t0 = time.monotonic()
    undelivered = p.close(timeout=0.5)
    assert time.monotonic() - t0 < 5.0      # bounded
    assert undelivered >= 1                 # reported, not hidden
    t.join(timeout=10)
    assert outcome == ["failed"]            # the waiting caller was released, and told delivery was not confirmed


def test_close_on_a_healthy_broker_reports_zero_and_is_idempotent(kafka_bootstrap, jobs_topic):
    p = KafkaJobPublisher(kafka_bootstrap, jobs_topic, timeout_seconds=10)
    p.publish(str(uuid.uuid4()))
    assert p.close(5) == 0
    assert p.close(5) == 0
    with pytest.raises(PublishFailed):
        p.publish(str(uuid.uuid4()))        # a closed publisher refuses


# --- topic setup ----------------------------------------------------------------------------------------
def test_ensure_topic_creates_then_is_idempotent(kafka_bootstrap):
    name = f"setup.{uuid.uuid4().hex[:10]}"
    ensure_topic(kafka_bootstrap, name, 6, 1)
    ensure_topic(kafka_bootstrap, name, 6, 1)            # second run changes nothing and does not fail
    meta = AdminClient({"bootstrap.servers": kafka_bootstrap}).list_topics(name, timeout=10).topics[name]
    assert len(meta.partitions) == 6


def test_ensure_topic_rejects_an_existing_topic_with_other_partitions(kafka_bootstrap):
    name = f"setup.{uuid.uuid4().hex[:10]}"
    ensure_topic(kafka_bootstrap, name, 3, 1)
    with pytest.raises(TopicConfigError, match="3 partition"):
        ensure_topic(kafka_bootstrap, name, 6, 1)


def test_ensure_topic_rejects_a_compacted_topic(kafka_bootstrap):
    name = f"setup.{uuid.uuid4().hex[:10]}"
    admin = AdminClient({"bootstrap.servers": kafka_bootstrap})
    admin.create_topics([NewTopic(name, num_partitions=6, replication_factor=1,
                                  config={"cleanup.policy": "compact"})])[name].result(timeout=15)
    with pytest.raises(TopicConfigError, match="cleanup.policy"):
        ensure_topic(kafka_bootstrap, name, 6, 1)


def test_ensure_topic_fails_clearly_when_the_topic_cannot_be_created(kafka_bootstrap):
    with pytest.raises(TopicConfigError, match="could not be created"):
        ensure_topic(kafka_bootstrap, f"setup.{uuid.uuid4().hex[:10]}", 6, 3)     # one broker cannot hold 3 replicas
