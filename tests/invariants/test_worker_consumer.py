"""Component 6, P6 (part 2): the consumer against a REAL Kafka broker, real PostgreSQL, the real executor and pipeline.

Dispatcher and recovery are NOT running in any test here, so a wrong offset shows up as a stuck or repeated job and
cannot be repaired behind the test's back. Every test reads the group's COMMITTED offset from the broker.

Navigation:
  offsets after outcome   a job held mid-run has not moved the committed offset; finishing it does
  dispositions            terminal, delayed, unknown and malformed messages advance the offset without running anything
  head of the line        a malformed message does not stop the valid ones behind it
  duplicates              a duplicate message for a finished job does not execute again
  pause                   while a job runs, the next message on the partition is not claimed
  rebalance               a second consumer joins mid-job: one result per job, and committed offsets never go backwards
  database outage         the SAME message is held (not skipped, not acknowledged) and processed once the database returns
"""
import json
import threading
import time
import uuid

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from core.api.kafka_publisher import ensure_topic
from core.config import WorkerSettings
from core.db.session import session_scope
from core.services.job_state import requeue
from core.worker.consumer import JobConsumer
from core.worker.executor import AttemptExecutor
from core.worker.pipeline import PipelineDeps
from core.worker.slot import WorkSlot
from dataclasses import replace
from tests.invariants.test_job_retry_schema import fail_it
from tests.invariants.test_jobs import factory, secret_key  # noqa: F401  (fixtures)
from tests.invariants.test_worker_pipeline import Counting, Hooks, row
from tests.pg_fault_proxy import PgFaultProxy
from tests.worker_support import build_world, seed_obs


@pytest.fixture
def world(factory, user_db):
    seed_obs(user_db)
    return build_world(factory, user_db)


def produce(bootstrap, topic, values, partition=0):
    p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})
    for v in values:
        p.produce(topic, value=v if isinstance(v, bytes) else json.dumps({"job_id": str(v)}).encode(),
                  key=b"k", partition=partition)
    assert p.flush(20) == 0


def committed_offsets(bootstrap, topic, group, partitions=(0,)):
    """The group's committed offsets, read by a separate INSPECTION consumer in one request: {partition: offset}, with
    "nothing committed" as 0. Returns None when the broker did not answer the inspection read in time: that says nothing
    about the worker, so a polling condition treats it as "not known yet" (and reads again before its deadline), while a
    direct assertion fails loudly on it. (Earlier this helper raised from inside polling conditions and used one consumer
    per partition; under load a coordinator timeout then aborted a test although the worker had done nothing wrong.)"""
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": group, "enable.auto.commit": False})
    try:
        got = c.committed([TopicPartition(topic, p) for p in partitions], timeout=10)
    except KafkaException:
        return None
    finally:
        c.close()
    return {tp.partition: max(tp.offset, 0) for tp in got}


def committed(bootstrap, topic, group, partition=0):
    offs = committed_offsets(bootstrap, topic, group, (partition,))
    return None if offs is None else offs[partition]


def committed_total(bootstrap, topic, group, partitions=6):
    offs = committed_offsets(bootstrap, topic, group, tuple(range(partitions)))
    return None if offs is None else sum(offs.values())


def wait_for(cond, what, timeout=60.0, diag=lambda: ""):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return
        time.sleep(0.05)
    pytest.fail(f"timed out waiting for {what}. {diag()}")


class Running:
    """One in-process worker: executor + consumer loop on a thread. Dispatcher and recovery are not started."""
    def __init__(self, bootstrap, topic, group, factory, *, hooks=None, worker="w1", settings=None, conn_factory=None,
                 consumer_factory=None):
        self.stop = threading.Event()
        self.slot = WorkSlot()
        self.connector = Counting()
        self.settings = settings or WorkerSettings()
        deps = PipelineDeps(factory=factory, keeper_factory=factory, settings=self.settings, hooks=hooks or Hooks(),
                            connector_factory=self.connector, start_keeper=True, stop_event=self.stop)
        self.executor = AttemptExecutor(deps)
        self.consumer = JobConsumer(bootstrap_servers=bootstrap, topic=topic, group_id=group, settings=self.settings,
                                    factory=factory, slot=self.slot, executor=self.executor, worker=worker,
                                    stop_event=self.stop, poll_timeout=0.2,
                                    **({"consumer_factory": consumer_factory} if consumer_factory else {}))
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        self.consumer.start()
        try:
            self.consumer.run()
        finally:
            self.consumer.flush_commits(5)
            self.consumer.close()

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *a):
        self.stop.set()
        self.thread.join(30)
        self.executor.stop()
        assert not self.thread.is_alive(), "the consumer thread did not stop"


@pytest.fixture
def topic(kafka_bootstrap):
    name = f"c.{uuid.uuid4().hex[:10]}"
    ensure_topic(kafka_bootstrap, name, 1, 1)
    return name


def group():
    return f"g.{uuid.uuid4().hex[:10]}"


# --- offsets after the outcome --------------------------------------------------------------------------------------------
def test_the_committed_offset_has_not_moved_while_a_job_runs_and_moves_when_it_finishes(kafka_bootstrap, topic, world, factory):
    jid = world.submit()
    gate, held = threading.Event(), threading.Event()
    hooks = Hooks(after_compute=lambda att: (held.set(), gate.wait(60)))
    g = group()
    produce(kafka_bootstrap, topic, [jid])
    with Running(kafka_bootstrap, topic, g, factory, hooks=hooks) as w:
        wait_for(held.is_set, "the job to reach the held step", diag=lambda: f"state={w.consumer.state}")
        assert row(factory, jid).status == "running"
        time.sleep(1.5)                                                         # (a chance for a wrong early commit to show)
        assert committed(kafka_bootstrap, topic, g) == 0, "the offset moved before the outcome was durable"
        gate.set()
        wait_for(lambda: committed(kafka_bootstrap, topic, g) == 1, "the commit after the outcome",
                 diag=lambda: f"job={row(factory, jid)} state={w.consumer.state}")
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.results) == ("succeeded", 1, 1)


# --- dispositions ------------------------------------------------------------------------------------------------------------
def test_non_runnable_messages_advance_the_offset_without_running_anything(kafka_bootstrap, topic, world, factory):
    terminal = world.submit()
    fail_it(factory, terminal, "x")
    delayed = world.submit()
    fail_it(factory, delayed, "x")
    with session_scope(factory) as s:
        requeue(s, delayed, 600)
    g = group()
    produce(kafka_bootstrap, topic, [terminal, delayed, uuid.uuid4(), b"{garbage", b"", b'{"job_id": 5}'])
    with Running(kafka_bootstrap, topic, g, factory) as w:
        wait_for(lambda: committed(kafka_bootstrap, topic, g) == 6, "all six messages acknowledged",
                 diag=lambda: f"committed={committed(kafka_bootstrap, topic, g)} state={w.consumer.state}")
        assert w.connector.opened == 0
    assert row(factory, delayed).status == "queued" and row(factory, terminal).status == "failed"


def test_a_malformed_message_between_two_valid_ones_does_not_stop_the_partition(kafka_bootstrap, topic, world, factory):
    a, b = world.submit(), world.submit()
    g = group()
    produce(kafka_bootstrap, topic, [a, b"\xff\xfe not json", b])
    with Running(kafka_bootstrap, topic, g, factory) as w:
        wait_for(lambda: committed(kafka_bootstrap, topic, g) == 3, "all three acknowledged",
                 diag=lambda: f"a={row(factory, a)} b={row(factory, b)} state={w.consumer.state}")
    assert row(factory, a).status == "succeeded" and row(factory, b).status == "succeeded"


def test_a_duplicate_message_for_a_finished_job_does_not_execute_it_again(kafka_bootstrap, topic, world, factory):
    jid = world.submit()
    g = group()
    produce(kafka_bootstrap, topic, [jid, jid, jid])
    with Running(kafka_bootstrap, topic, g, factory) as w:
        wait_for(lambda: committed(kafka_bootstrap, topic, g) == 3, "all duplicates acknowledged")
        assert w.connector.opened == 1, "a duplicate message ran the job again"
    r = row(factory, jid)
    assert (r.status, r.attempt_count, r.results) == ("succeeded", 1, 1)


# --- pause ---------------------------------------------------------------------------------------------------------------------
def test_while_one_job_runs_the_next_message_on_the_partition_is_not_claimed(kafka_bootstrap, topic, world, factory):
    first, second = world.submit(), world.submit()
    gate, held = threading.Event(), threading.Event()
    hooks = Hooks(after_compute=lambda att: (held.set(), gate.wait(60)) if att.job_id == first else None)
    g = group()
    produce(kafka_bootstrap, topic, [first, second])
    with Running(kafka_bootstrap, topic, g, factory, hooks=hooks):
        wait_for(held.is_set, "the first job to be held")
        time.sleep(2.0)                                                         # the second message has had every chance
        assert row(factory, second).status == "queued" and row(factory, second).attempt_count == 0
        gate.set()
        wait_for(lambda: committed(kafka_bootstrap, topic, g) == 2, "both jobs done",
                 diag=lambda: f"first={row(factory, first)} second={row(factory, second)}")
    assert row(factory, first).results == 1 and row(factory, second).results == 1


# --- rebalance -------------------------------------------------------------------------------------------------------------------
def test_a_second_consumer_joining_mid_job_changes_nothing_that_matters(kafka_bootstrap, world, factory):
    name = f"r.{uuid.uuid4().hex[:10]}"
    ensure_topic(kafka_bootstrap, name, 2, 1)
    g = group()
    jobs = [world.submit() for _ in range(6)]
    gate, held = threading.Event(), threading.Event()
    hooks = Hooks(after_compute=lambda att: (held.set(), gate.wait(90)) if att.job_id == jobs[0] else None)
    for i, j in enumerate(jobs):
        produce(kafka_bootstrap, name, [j], partition=i % 2)
    samples = {0: [], 1: []}

    def sample():
        offs = committed_offsets(kafka_bootstrap, name, g, (0, 1))
        if offs is not None:                                            # an unanswered inspection read proves nothing either way
            for p in (0, 1):
                samples[p].append(offs[p])
    with Running(kafka_bootstrap, name, g, factory, hooks=hooks, worker="w1") as w1:
        wait_for(held.is_set, "the first job to be held")
        with Running(kafka_bootstrap, name, g, factory, worker="w2") as w2:      # joins: a rebalance happens while w1 is mid-job
            time.sleep(3)
            sample()
            gate.set()
            wait_for(lambda: all(row(factory, j).status == "succeeded" for j in jobs), "every job to finish",
                     timeout=120, diag=lambda: str([row(factory, j).status for j in jobs]))
            for _ in range(3):
                sample()
                time.sleep(0.5)
            wait_for(lambda: committed_offsets(kafka_bootstrap, name, g, (0, 1)) == {0: 3, 1: 3},
                     "both partitions fully acknowledged", timeout=60,
                     diag=lambda: f"samples={samples} gen1={w1.consumer.tracker.generation} gen2={w2.consumer.tracker.generation}")
    for j in jobs:
        r = row(factory, j)
        assert r.results == 1 and r.status == "succeeded", (j, r)
    for p, seq in samples.items():
        assert seq == sorted(seq), f"the committed offset of partition {p} went backwards: {seq}"


# --- database outage -------------------------------------------------------------------------------------------------------------------
def test_when_the_database_is_unreachable_the_same_message_is_held_and_processed_after_it_returns(kafka_bootstrap, topic, world,
                                                                                                    factory, db_url):
    jid = world.submit()
    u = make_url(db_url)
    proxy = PgFaultProxy(u.host, u.port)
    engine = create_engine(proxy.url_for(db_url), connect_args={"options": "-c timezone=UTC -c statement_timeout=1500",
                                                                 "connect_timeout": 1}, pool_pre_ping=True)
    pf = sessionmaker(engine, expire_on_commit=False, autoflush=False)
    g = group()
    settings = replace(WorkerSettings(), reconcile_budget_seconds=2.0)
    proxy.blackhole(True)
    try:
        with Running(kafka_bootstrap, topic, g, pf, settings=settings) as w:
            produce(kafka_bootstrap, topic, [jid])
            wait_for(lambda: w.consumer.state.value == "held_db", "the consumer to hold the message",
                     diag=lambda: f"state={w.consumer.state}")
            assert committed(kafka_bootstrap, topic, g) == 0, "the message was acknowledged although the database was down"
            assert row(factory, jid).status == "queued"
            proxy.blackhole(False)
            proxy.drop_all()
            wait_for(lambda: row(factory, jid).status == "succeeded", "the held message to be processed", timeout=120,
                     diag=lambda: f"state={w.consumer.state} row={row(factory, jid)}")
            wait_for(lambda: committed(kafka_bootstrap, topic, g) == 1, "the commit after the outcome")
        r = row(factory, jid)
        assert (r.attempt_count, r.results) == (1, 1), "the held message must not have cost extra attempts"
    finally:
        engine.dispose()
        proxy.close()


def test_a_fetcher_that_stops_behind_the_consumers_back_is_reported_stalled(kafka_bootstrap, topic, factory):
    settings = replace(WorkerSettings(), fetch_stall_seconds=6)
    with Running(kafka_bootstrap, topic, group(), factory, settings=settings) as w:
        raw = w.consumer._consumer
        wait_for(lambda: bool(raw.assignment()), "the assignment")
        time.sleep(16)
        assert not w.consumer.fetch_progress.stalled(), "an idle, healthy consumer was reported stalled"
        raw.pause(raw.assignment())
        wait_for(w.consumer.fetch_progress.stalled, "the stall to be reported", timeout=30)
