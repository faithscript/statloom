"""tests/kafka_private.py: a PRIVATE single-broker Kafka container that a test may stop and start (test code only).

The session-wide broker (`kafka_bootstrap` in conftest.py) is shared by every Kafka test and is started with `--rm`, so it
must never be stopped. A test that needs a real Kafka OUTAGE uses this instead: same pinned image, same settings, its own
port and container, created without `--rm` so `stop()` / `start()` keep its data and its host port.

Navigation:
  PrivateBroker.start()     run the container and wait until a metadata request succeeds
  PrivateBroker.stop()      docker stop (an outage: connections refused, nothing answers)
  PrivateBroker.resume()    docker start, then wait until it answers again
  PrivateBroker.remove()    docker rm -f (always call it, e.g. from a fixture's finally)
"""
import subprocess
import time
import uuid

from tests.conftest import KAFKA_TEST_HOST, _free_port, kafka_image


class PrivateBroker:
    def __init__(self, extra_env: dict | None = None) -> None:
        self.extra_env = dict(extra_env or {})        # e.g. {"KAFKA_AUTO_CREATE_TOPICS_ENABLE": "true"} (Phase B, A4)
        self.port = _free_port()
        self.name = f"statloom-private-kafka-{uuid.uuid4().hex[:8]}"
        self.bootstrap = f"{KAFKA_TEST_HOST}:{self.port}"

    def start(self) -> "PrivateBroker":
        p = self.port
        env = {
            "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
            "KAFKA_LISTENERS": f"PLAINTEXT://:{p},CONTROLLER://:9093",
            "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://{KAFKA_TEST_HOST}:{p}",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
            "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093", "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
            "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
        }
        env.update(self.extra_env)
        cmd = ["docker", "run", "-d", "--name", self.name, "-p", f"127.0.0.1:{p}:{p}"]
        for k, v in env.items():
            cmd += ["-e", f"{k}={v}"]
        r = subprocess.run(cmd + [kafka_image()], capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError(f"could not start a private Kafka container: {r.stderr.strip()[:300]}")
        self.wait_ready()
        return self

    def wait_ready(self, timeout: float = 120.0) -> None:
        from confluent_kafka.admin import AdminClient
        admin = AdminClient({"bootstrap.servers": self.bootstrap})
        end = time.monotonic() + timeout
        while True:
            try:
                admin.list_topics(timeout=3)
                return
            except Exception:  # noqa: BLE001  still starting
                if time.monotonic() > end:
                    raise RuntimeError("the private Kafka container did not become ready")
                time.sleep(1)

    def stop(self) -> None:
        subprocess.run(["docker", "stop", "-t", "0", self.name], capture_output=True)

    def resume(self) -> None:
        subprocess.run(["docker", "start", self.name], capture_output=True)
        self.wait_ready()

    def remove(self) -> None:
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)
