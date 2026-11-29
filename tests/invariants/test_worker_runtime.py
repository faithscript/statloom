"""Component 6, P7: the runtime assembled IN-PROCESS (real PostgreSQL and Kafka), for what a subprocess cannot show cleanly.

Navigation:
  guarded factory   after shutdown a session factory refuses new sessions (the executor then fails fast)
  watchdog          if CLEANUP itself hangs, the hard-exit watchdog ends the process (the explicit forced-exit path is
                    covered by the process tests with a stubborn executor)
  independence      a publisher blocked forever does not stop lease recovery: the dispatch and recovery loops are separate
"""
import json
import threading
import time
import uuid
from dataclasses import replace

import pytest
from sqlalchemy import text

from core.api.kafka_publisher import ensure_topic
from core.config import KafkaSettings, load_worker_settings
from core.db.session import session_scope
from core.services.job_state import claim
from core.worker.pipeline import ShuttingDown
from core.worker.runtime import GuardedFactory, Worker
from tests.invariants.test_job_retry_schema import set_lease
from tests.invariants.test_jobs import factory, secret_key  # noqa: F401  (fixtures)
from tests.invariants.test_worker_pipeline import row
from tests.worker_procs import FAST, free_port, wait_for
from tests.worker_support import build_world, seed_obs


@pytest.fixture
def settings(monkeypatch):
    for k, v in FAST.items():
        monkeypatch.setenv(k, v)
    s = load_worker_settings(1.0)
    return replace(s, health_port=free_port())


@pytest.fixture
def topic(kafka_bootstrap):
    name = f"rt.{uuid.uuid4().hex[:10]}"
    ensure_topic(kafka_bootstrap, name, 2, 1)
    return name


class Publisher:
    """publish() never completes (a Kafka that does not answer) or close() never returns, as configured."""
    def __init__(self, block_publish=False, block_close=False):
        self.block_publish, self.block_close = block_publish, block_close
        self.entered, self.release = threading.Event(), threading.Event()

    def publish(self, job_id):
        if self.block_publish:
            self.entered.set()
            self.release.wait(120)
            from core.api.publisher import PublishFailed
            raise PublishFailed()

    def close(self, timeout=5.0):
        if self.block_close:
            self.release.wait(120)
        return 0


def test_a_guarded_factory_refuses_new_sessions_once_shutdown_has_begun():
    made = []
    f = GuardedFactory(lambda: made.append(1) or object())
    f()
    f.shutdown()
    with pytest.raises(ShuttingDown):
        f()
    assert made == [1]


def run_worker(w):
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("code", w.run()), daemon=True)
    t.start()
    return t, out


def test_the_watchdog_ends_the_process_when_the_shutdown_sequence_itself_hangs(db_url, kafka_bootstrap, topic, settings):
    """A hang that no cleanup deadline can bound: the MAIN thread blocks inside the shutdown sequence. The watchdog, armed
    at start and timed from the REQUEST, still ends the process at the hard deadline and names where it was stuck (not
    'executor_did_not_return': the executor is idle). (A hung cleanup STEP no longer forces an exit at all: it runs in a
    helper thread under the shared cleanup deadline; see test_worker_remediation A6.)"""
    import io
    from core.logging import configure_logging
    buf = io.StringIO()
    configure_logging("INFO", stream=buf)
    codes = []
    block = threading.Event()
    w = Worker(database_url=db_url, kafka=KafkaSettings(bootstrap_servers=kafka_bootstrap, topic=topic, partitions=2),
               settings=settings, group_id=f"g.{uuid.uuid4().hex[:6]}", install_signals=False, enable_dispatcher=False,
               enable_recovery=False, health_host="127.0.0.1", exit_fn=lambda c: codes.append(c))
    t, out = run_worker(w)
    try:
        wait_for(lambda: w.health.readiness(), "the worker to be ready", timeout=90)
        w.consumer.begin_drain = lambda: block.wait(120)               # the shutdown sequence hangs on its first step
        t0 = time.monotonic()
        w.request_shutdown()
        wait_for(lambda: codes, "the watchdog to end the process", timeout=settings.hard_exit_after_seconds + 15)
        took = time.monotonic() - t0
        assert codes[0] == 3
        assert settings.hard_exit_after_seconds - 1.0 <= took <= settings.hard_exit_after_seconds + 2.0, took
        forced = [json.loads(l) for l in buf.getvalue().splitlines() if '"shutdown_forced"' in l]
        assert forced and forced[-1]["reason"] != "executor_did_not_return", forced
    finally:
        block.set()
        t.join(30)


def test_a_publisher_that_never_answers_does_not_stop_lease_recovery(db_url, kafka_bootstrap, topic, settings, factory, user_db):
    seed_obs(user_db)
    world = build_world(factory, user_db)
    announce_me = [world.submit(), world.submit()]                      # two announce candidates: one blocks the dispatcher, one waits
    pub = Publisher(block_publish=True)
    w = Worker(database_url=db_url, kafka=KafkaSettings(bootstrap_servers=kafka_bootstrap, topic=topic, partitions=2),
               settings=settings, group_id=f"g.{uuid.uuid4().hex[:6]}", install_signals=False, enable_dispatcher=True,
               enable_recovery=True, publisher=pub, health_host="127.0.0.1", exit_fn=lambda c: None)
    t, out = run_worker(w)
    try:
        assert pub.entered.wait(90), "the dispatcher never reached the publisher"
        time.sleep(3.5)                                                 # (a recovery pass that shares the dispatcher's thread would now be stuck too)
        jid = world.submit()                                            # the owner "dies" only NOW, with the publisher already blocked
        with session_scope(factory) as s:
            claim(s, jid, "dead-worker", 60)
        set_lease(factory, jid, 30)
        wait_for(lambda: row(factory, jid).status == "succeeded", "recovery to reclaim and finish the job while the publisher is blocked",
                 timeout=90, diag=lambda: str(row(factory, jid)))
        r = row(factory, jid)
        assert (r.attempt_count, r.results) == (2, 1) and w.beacons.age("dispatch") < settings.liveness_stall_seconds
    finally:
        w.request_shutdown()
        pub.release.set()
        t.join(60)
