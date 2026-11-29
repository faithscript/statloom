"""core/api/kafka_publisher.py: the real JobPublisher, on Kafka (Component 7).

Navigation:
  KafkaJobPublisher   shared producer; publish(job_id) blocks until the broker confirms or time runs out
  TopicConfigError    the jobs topic exists but is incompatible with the configuration
  ensure_topic        idempotent topic setup that VERIFIES an existing topic (never on the request path)

What goes on the queue: key = the job id, value = {"job_id": "<id>"} and nothing else (state lives in
Postgres). The producer is idempotent and uses acks=all.

PublishFailed here means "delivery was not confirmed", NOT "the message was not stored". A lost
acknowledgement, a timeout, or a broker that dies after writing can leave the message in Kafka while
the caller sees a failure. Consumers and any recovery for unannounced jobs (Q1) must therefore never
assume that a failed publish left no message; at-least-once delivery plus idempotent persistence
(Component 1) is what makes a duplicate harmless. Only a definitively unreachable broker, in a
controlled test, lets a test assert that nothing was delivered.

Concurrency: ONE producer is shared by all requests. Each publish registers its own completion slot,
produced with its own delivery callback, so concurrent publishes are isolated; there is no per-request
flush. A background thread serves the producer's callbacks. The whole publish call is bounded by the
configured deadline, including waiting for local queue space and waiting for the delivery report.
publish() is synchronous: the API's job route is a plain `def` run in the thread pool, so it never
blocks the event loop.

Shutdown: close() is bounded, counts and reports undelivered messages, and does not claim that a
flush guarantees delivery.
"""
import json
import logging
import threading
import time
from dataclasses import dataclass

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from core.api.publisher import PublishFailed
from core.logging import KAFKA_LIB_LOGGER

log = logging.getLogger("statloom.kafka")


class TopicConfigError(Exception):
    """The jobs topic is missing and cannot be created, or exists with incompatible settings."""


@dataclass
class _Pending:
    done: threading.Event
    error: str | None = None          # a Kafka error NAME (never a payload), or None on success


class KafkaJobPublisher:
    def __init__(self, bootstrap_servers: str, topic: str, timeout_seconds: float = 5.0, *,
                 extra_config: dict | None = None, producer: Producer | None = None):
        self._topic = topic
        self._timeout = float(timeout_seconds)
        self._closed = False
        self._lock = threading.Lock()
        self.unconfirmed = 0           # publishes that returned PublishFailed (delivery not confirmed)
        ms = max(int(self._timeout * 1000), 100)
        config = {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "delivery.timeout.ms": ms,
            "request.timeout.ms": ms,
            "socket.timeout.ms": min(ms, 60000),
            "linger.ms": 0,
            "log_level": 3,            # librdkafka: errors only
            "error_cb": self._on_client_error,
            "logger": logging.getLogger(KAFKA_LIB_LOGGER),
        }
        config.update(extra_config or {})
        self._producer = producer or Producer(config)
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, name="kafka-publisher-poll", daemon=True)
        self._poller.start()

    # -- background thread: serves delivery callbacks for every in-flight publish -------------
    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            self._producer.poll(0.05)

    @staticmethod
    def _on_client_error(err: KafkaError) -> None:
        log.warning("kafka client error %s", err.name())        # the name only, never broker text

    # -- the JobPublisher contract ------------------------------------------------------------
    def publish(self, job_id: str) -> None:
        deadline = time.monotonic() + self._timeout
        if self._closed:
            raise PublishFailed()
        pending = _Pending(done=threading.Event())

        def on_delivery(err: KafkaError | None, _msg) -> None:     # runs on the poll thread
            pending.error = err.name() if err is not None else None
            pending.done.set()

        value = json.dumps({"job_id": job_id}, separators=(",", ":")).encode()
        while True:
            try:
                self._producer.produce(self._topic, key=job_id.encode(), value=value, on_delivery=on_delivery)
                break
            except BufferError:                    # local queue full: wait for room, but only until the deadline
                if time.monotonic() >= deadline:
                    self._count_unconfirmed()
                    raise PublishFailed() from None
                time.sleep(0.01)
            except KafkaException:
                self._count_unconfirmed()
                raise PublishFailed() from None
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not pending.done.wait(timeout=remaining) or pending.error is not None:
            self._count_unconfirmed()
            raise PublishFailed()

    def _count_unconfirmed(self) -> None:
        with self._lock:
            self.unconfirmed += 1

    def close(self, timeout: float = 5.0) -> int:
        """Stop accepting publishes, give queued messages up to `timeout` seconds, then abandon the rest.

        Returns the number of messages whose delivery was NOT confirmed. A flush that finishes is not a
        delivery guarantee under broker failure; the count is the honest report."""
        if self._closed:
            return 0
        self._closed = True
        remaining = 0
        try:
            remaining = self._producer.flush(timeout)
            if remaining:
                self._producer.purge(in_queue=True, in_flight=True)
                self._producer.poll(0)
        finally:
            self._stop.set()
            self._poller.join(timeout=2.0)
        if remaining:
            log.error("publisher closed with %d message(s) not confirmed delivered", remaining)
        return remaining


# -- topic setup ------------------------------------------------------------------------------
def ensure_topic(bootstrap_servers: str, topic: str, partitions: int, replication_factor: int,
                 timeout: float = 15.0) -> None:
    """Create the topic if it is missing; if it exists, verify it. Safe to run repeatedly. After creating it, waits
    (within `timeout`) for the new topic's metadata to propagate before verifying.

    Verified: partition count equals the configured count, the replication factor equals the configured
    one, cleanup.policy is `delete`, and min.insync.replicas does not exceed the replication factor.
    A mismatch raises TopicConfigError (it is never silently accepted or silently altered)."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers, "socket.timeout.ms": int(timeout * 1000)})
    meta = admin.list_topics(topic, timeout=timeout).topics.get(topic)
    exists = meta is not None and (meta.error is None)
    if not exists:
        futures = admin.create_topics([NewTopic(topic, num_partitions=partitions,
                                                replication_factor=replication_factor,
                                                config={"cleanup.policy": "delete"})], operation_timeout=timeout)
        try:
            futures[topic].result(timeout=timeout)
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:      # lost a creation race: fall through and verify
                raise TopicConfigError(f"topic {topic!r} could not be created ({e.args[0].name()})") from None
        # A successful create can return before the new topic's metadata has propagated: a metadata read right after it
        # said UNKNOWN_TOPIC_OR_PART in 22 of 150 measured creations, and the topic was always readable within 100 ms.
        # Wait for it (bounded by the same timeout) instead of failing (found by the Component 6 stability runs).
        deadline = time.monotonic() + timeout
        while True:
            meta = admin.list_topics(topic, timeout=timeout).topics.get(topic)
            if (meta is not None and meta.error is None) or time.monotonic() >= deadline:
                break
            time.sleep(0.1)
    if meta is None or meta.error is not None:
        raise TopicConfigError(f"topic {topic!r} is not available")
    actual_partitions = len(meta.partitions)
    actual_rf = len(next(iter(meta.partitions.values())).replicas) if meta.partitions else 0
    if actual_partitions != partitions:
        raise TopicConfigError(f"topic {topic!r} has {actual_partitions} partition(s), expected {partitions}")
    if actual_rf != replication_factor:
        raise TopicConfigError(f"topic {topic!r} has replication factor {actual_rf}, expected {replication_factor}")
    resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
    configs = admin.describe_configs([resource])[resource].result(timeout=timeout)
    policy = configs["cleanup.policy"].value if "cleanup.policy" in configs else None
    if policy != "delete":
        raise TopicConfigError(f"topic {topic!r} has cleanup.policy={policy!r}, expected 'delete'")
    isr = configs["min.insync.replicas"].value if "min.insync.replicas" in configs else "1"
    if int(isr) > replication_factor:
        raise TopicConfigError(f"topic {topic!r} requires min.insync.replicas={isr}, above its replication factor")
