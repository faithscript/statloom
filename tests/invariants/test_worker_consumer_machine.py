"""Component 6, P6 (part 1): the consumer state machine against a SCRIPTED Kafka client and real PostgreSQL.

The scripted client (tests/fake_kafka.py) follows measured librdkafka semantics: a paused partition delivers nothing, a
seek repositions delivery, a new assignment starts at the committed offset, offsets may have gaps, and every
asynchronous commit is answered exactly once, possibly late (in issue order unless a test releases answers out of order,
as experiment X3 showed a real client can). No test re-delivers a message by hand: a
returned message comes back only through seek + a valid resume, exactly as on a real broker. (An earlier version of
this file re-delivered rewound messages manually and therefore could not see a partition left paused for good: review
finding A1.) Part 2 (test_worker_consumer.py) checks the claims that depend on the real client.

Navigation:
  dispositions      each non-runnable job state is acknowledged by a successful READ; none runs
  runnable          claim, pause, hand over; the offset moves only when the attempt ends with a durable disposition
  rewinds           slot held by recovery, draining, non-acknowledged results: seek back, resume when allowed, never commit
  gaps              a gap is re-read once, then accepted; offsets are not assumed gapless
  generations       a revoke / reassign mid-job: the late completion never commits
  commit errors     stale, transient (bounded retry), partition-level, request-level, raised, fatal
  database          an unreadable state holds the SAME message and does not acknowledge it
  logs              nothing of a payload is logged
"""
import io
import json
import uuid

import pytest
from confluent_kafka import KafkaError, KafkaException
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from core.config import WorkerSettings
from core.db.session import session_scope
from core.logging import configure_logging
from core.services.job_state import claim, requeue
from core.worker.consumer import JobConsumer, State, classify_commit_error
from core.worker.pipeline import AttemptResult, Result
from core.worker.slot import WorkSlot
from tests.fake_kafka import FakeKafka, Msg
from tests.invariants.test_job_retry_schema import fail_it, set_lease
from tests.invariants.test_jobs import factory, graph, new_job, secret_key  # noqa: F401  (fixtures)
from tests.worker_support import FakeClock

TOPIC = "jobs.test"
CANARY = "CANARY-PAYLOAD-5d2b"


def job_msg(partition, offset, job_id):
    return Msg(partition, offset, json.dumps({"job_id": str(job_id)}).encode())


class FakeExecutor:
    """Captures submitted attempts; the test decides how and when each one ends."""
    def __init__(self):
        self.submitted, self.running = [], False

    def submit(self, attempt, on_done):
        self.submitted.append((attempt, on_done))
        self.running = True

    def finish(self, outcome, index=-1):
        attempt, on_done = self.submitted[index]
        self.running = False
        on_done(outcome)


def make_rig(factory, graph, partitions=(0,), settings=None):
    clock = FakeClock()
    fk, ex, slot = FakeKafka({}), FakeExecutor(), WorkSlot()

    def mk(cfg):
        fk.config = cfg
        return fk
    c = JobConsumer(bootstrap_servers="127.0.0.1:1", topic=TOPIC, group_id="g", settings=settings or WorkerSettings(),
                    factory=factory, slot=slot, executor=ex, worker="w1", clock=clock,
                    sleep=lambda s: clock.advance(max(s, 0.01)), consumer_factory=mk, rng=__import__("random").Random(1))
    c.start()
    fk.assign(*partitions)
    c.step(0)                                                                      # delivers the assignment
    return type("Rig", (), dict(c=c, fk=fk, ex=ex, slot=slot, clock=clock, factory=factory, graph=graph))


@pytest.fixture
def rig(factory, graph):
    return make_rig(factory, graph)


def test_consumer_rebootstraps_well_before_the_poll_interval(rig):
    assert rig.fk.config["metadata.recovery.rebootstrap.trigger.ms"] == 30_000
    assert rig.fk.config["metadata.recovery.rebootstrap.trigger.ms"] < rig.fk.config["max.poll.interval.ms"]


def test_consumer_state_is_logged_at_debug_at_most_every_30_seconds(rig, caplog):
    import logging
    caplog.set_level(logging.DEBUG, logger="statloom.worker.consumer")
    rig.c._state_logged_at = float("-inf")
    pump(rig, 3)
    rig.clock.advance(31)
    pump(rig)
    states = [r for r in caplog.records if r.getMessage() == "consumer_state"]
    assert len(states) == 2 and states[0].reason == "fetching" and states[0].partition == 0


def stats(fetches, cgrp="up", join="steady"):
    return json.dumps({"brokers": {"k:9092/1": {"state": "UP", "nodeid": 1, "req": {"Fetch": fetches}}},
                       "cgrp": {"state": cgrp, "join_state": join}})


def test_a_steady_consumer_that_stops_fetching_reports_a_stall_once(rig, caplog):
    import logging
    caplog.set_level(logging.WARNING, logger="statloom.worker.consumer")
    on_stats = rig.fk.config["stats_cb"]
    on_stats(stats(4))
    rig.clock.advance(119)
    on_stats(stats(4))
    assert not rig.c.fetch_progress.stalled()
    rig.clock.advance(1)
    on_stats(stats(4))
    rig.clock.advance(5)
    on_stats(stats(4))
    assert rig.c.fetch_progress.stalled()
    stalls = [r for r in caplog.records if r.getMessage() == "consumer_fetch_stalled"]
    assert len(stalls) == 1 and stalls[0].partition == 1 and stalls[0].duration_ms == 120_000
    on_stats(stats(5))
    assert not rig.c.fetch_progress.stalled()


@pytest.mark.parametrize("cgrp, join, busy, assigned", [
    ("query-coord", "steady", False, True), ("up", "wait-join", False, True), ("up", "steady", True, True),
    ("up", "steady", False, False),
])
def test_no_stall_is_counted_when_fetches_are_not_expected(rig, cgrp, join, busy, assigned):
    if busy:
        assert rig.slot.try_acquire("consumer")
        pump(rig)
    if not assigned:
        rig.fk.revoke()
        pump(rig)
    on_stats = rig.fk.config["stats_cb"]
    for _ in range(40):
        on_stats(stats(4, cgrp, join))
        rig.clock.advance(5)
    assert not rig.c.fetch_progress.stalled()


def pump(rig, n=1):
    for _ in range(n):
        rig.c.step(0)


def status(factory, jid):
    with session_scope(factory) as s:
        return tuple(s.execute(text("SELECT status, claimed_by, attempt_count FROM job WHERE id=:i"), {"i": jid}).one())


def ok(result=Result.SUCCEEDED):
    return AttemptResult(result)


# --- the error classifier ----------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("err, kind", [
    (KafkaError(KafkaError.ILLEGAL_GENERATION), "stale"), (KafkaError(KafkaError.UNKNOWN_MEMBER_ID), "stale"),
    (KafkaError(KafkaError.REBALANCE_IN_PROGRESS), "stale"),
    (KafkaError(KafkaError.REQUEST_TIMED_OUT), "transient"), (KafkaError(KafkaError.COORDINATOR_NOT_AVAILABLE), "transient"),
    (KafkaError(KafkaError.NOT_COORDINATOR), "transient"), (KafkaError(KafkaError._TRANSPORT), "transient"),
    (KafkaError(KafkaError._WAIT_COORD), "transient"),
    (KafkaError(KafkaError._TRANSPORT, fatal=True), "fatal"),
    (KafkaError(KafkaError.OFFSET_OUT_OF_RANGE), "other"),
])
def test_commit_errors_are_classified(err, kind):
    assert classify_commit_error(err) == kind


# --- dispositions: acknowledged by a successful READ, never run -------------------------------------------------------------------
def test_every_non_runnable_job_state_is_acknowledged_without_running_anything(rig):
    f, g = rig.factory, rig.graph
    terminal = new_job(f, g); fail_it(f, terminal, "x")
    live = new_job(f, g)
    with session_scope(f) as s:
        claim(s, live, "other", 600)
    delayed = new_job(f, g); fail_it(f, delayed, "x")
    with session_scope(f) as s:
        requeue(s, delayed, 600)
    unknown = uuid.uuid4()
    succeeded = new_job(f, g)                                          # a finished job: its duplicate message must never run it again
    with session_scope(f) as s:
        a = claim(s, succeeded, "x", 60).attempt_count
        from core.services.result_store import complete_job
        complete_job(s, succeeded, "x", a, {"contract_version": 1, "comparisons": []})
    for off, jid in enumerate([terminal, live, delayed, unknown, succeeded]):
        rig.fk.deliver(job_msg(0, off, jid))
    pump(rig, 12)
    assert rig.ex.submitted == [] and not rig.slot.busy, "a non-runnable job was handed to the executor"
    assert rig.c.committed == {0: 5} and rig.fk.commits[-1] == (0, 5)
    assert status(f, live) == ("running", "other", 1) and status(f, delayed)[0] == "queued"     # nothing was touched


def test_malformed_payloads_are_acknowledged_and_never_block_the_partition(rig):
    f, g = rig.factory, rig.graph
    jid = new_job(f, g)
    rig.fk.deliver(Msg(0, 0, b"{not json"))
    rig.fk.deliver(Msg(0, 1, f'{{"job_id":"{CANARY}"}}'.encode()))
    rig.fk.deliver(Msg(0, 2, b""))
    rig.fk.deliver(job_msg(0, 3, jid))
    pump(rig, 10)
    assert rig.c.committed == {0: 3}                                               # 0, 1, 2 skipped and acknowledged
    assert len(rig.ex.submitted) == 1 and rig.ex.submitted[0][0].job_id == jid     # and the valid job behind them ran


def test_a_payload_is_never_logged(rig):
    buf = io.StringIO()
    configure_logging("DEBUG", stream=buf)
    rig.fk.deliver(Msg(0, 0, f'{{"job_id":"{CANARY}","x":"{CANARY}"}}'.encode()))
    rig.fk.deliver(Msg(0, 1, CANARY.encode()))
    pump(rig, 6)
    out = buf.getvalue()
    assert "message_skipped" in out and CANARY not in out


def test_a_job_whose_lease_expired_is_reclaimed_and_run_and_one_at_its_cap_is_failed_and_acknowledged(rig):
    f, g = rig.factory, rig.graph
    expired = new_job(f, g)
    with session_scope(f) as s:
        claim(s, expired, "dead", 60)
    set_lease(f, expired, 30)
    capped = new_job(f, g, max_attempts=1)
    with session_scope(f) as s:
        claim(s, capped, "dead", 60)
    set_lease(f, capped, 30)
    rig.fk.deliver(job_msg(0, 0, capped))
    rig.fk.deliver(job_msg(0, 1, expired))
    pump(rig, 8)
    assert status(f, capped)[0] == "failed" and rig.c.committed.get(0) == 1        # failed at the cap, acknowledged, no slot used
    assert len(rig.ex.submitted) == 1
    att = rig.ex.submitted[0][0]
    assert (att.job_id, att.attempt, att.worker) == (expired, 2, "w1")


# --- runnable: the offset moves only after the outcome --------------------------------------------------------------------------------
def test_a_runnable_job_is_claimed_everything_is_paused_and_nothing_is_committed_until_it_ends(rig):
    f, g = rig.factory, rig.graph
    jid, nxt = new_job(f, g), new_job(f, g)
    rig.fk.deliver(job_msg(0, 0, jid))
    rig.fk.deliver(job_msg(0, 1, nxt))
    pump(rig, 3)
    assert status(f, jid) == ("running", "w1", 1) and rig.c.state is State.PROCESSING and rig.slot.owner == "consumer"
    assert rig.fk.paused == {0} and rig.fk.commits == [] and rig.c.committed == {}
    assert status(f, nxt)[0] == "queued", "the next message must not be taken while a job runs"
    rig.ex.finish(ok())
    pump(rig, 4)
    assert rig.fk.commits[0] == (0, 1), "the finished job's offset is committed"
    assert status(f, nxt) == ("running", "w1", 1), "after the first job, the partition resumes and the next message is taken"


@pytest.mark.parametrize("result, committed", [
    (Result.SUCCEEDED, True), (Result.FAILED, True), (Result.RETRY_SCHEDULED, True), (Result.ABANDONED_FENCED, True),
    (Result.REFUSED, True), (Result.SUPERSEDED, True),
    (Result.RELEASED, False), (Result.ABANDONED, False), (Result.SHUTDOWN_RELEASED, False), (Result.UNRESOLVED, False)])
def test_only_a_durable_known_disposition_is_acknowledged(rig, result, committed):
    jid = new_job(rig.factory, rig.graph)
    rig.fk.deliver(job_msg(0, 7, jid))
    pump(rig, 2)
    rig.ex.finish(AttemptResult(result))
    pump(rig, 3)
    assert (rig.fk.commits[:1] == [(0, 8)]) is committed
    if not committed:
        assert (0, 7) in rig.fk.seeks, "an unacknowledged message must be returned to the log position it came from"
        assert rig.fk.commits == []


def test_an_attempt_that_raised_returns_the_message_and_holds(rig):
    jid = new_job(rig.factory, rig.graph)
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 2)
    rig.ex.finish(RuntimeError("boom"))
    pump(rig, 2)
    assert rig.fk.commits == [] and (0, 0) in rig.fk.seeks and rig.c.state is State.HELD_DB


# --- rewinds -----------------------------------------------------------------------------------------------------------------------------
def test_a_message_delivered_while_recovery_holds_the_slot_is_returned_and_processed_after_it_ends(rig):
    jid = new_job(rig.factory, rig.graph)
    assert rig.slot.try_acquire("recovery")
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 2)
    assert rig.c.state is State.HELD_RECOVERY
    assert status(rig.factory, jid)[0] == "queued", "the consumer must not claim while recovery holds the slot"
    assert rig.fk.commits == [] and 0 in rig.fk.paused
    rig.slot.release("recovery")
    pump(rig, 3)                                                                   # resumed: the SAME message comes back by itself
    assert status(rig.factory, jid) == ("running", "w1", 1) and len(rig.ex.submitted) == 1
    rig.ex.finish(ok())
    pump(rig, 3)
    assert rig.c.committed == {0: 1}


def test_a_message_that_slips_in_for_a_newly_assigned_partition_while_busy_is_returned(factory, graph):
    """After a rebalance the new partitions are fetchable until the consumer re-pauses them: a message can arrive first."""
    rig = make_rig(factory, graph)
    jid = new_job(rig.factory, rig.graph)
    rig.slot.try_acquire("recovery")
    rig.fk.revoke()
    rig.fk.assign(0, 1)
    rig.fk.deliver(job_msg(1, 5, jid))
    pump(rig, 2)                                                                   # revoke, then assign: re-pause must follow
    assert rig.fk.paused == {0, 1}, "newly assigned partitions must be paused when the slot is busy"
    assert status(rig.factory, jid)[0] == "queued" and rig.fk.commits == []
    rig.slot.release("recovery")
    pump(rig, 3)
    assert status(rig.factory, jid) == ("running", "w1", 1)


def test_draining_takes_no_new_message_but_keeps_polling(rig):
    jid = new_job(rig.factory, rig.graph)
    rig.c.begin_drain()
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 3)
    assert rig.c.state is State.DRAINING and status(rig.factory, jid)[0] == "queued"
    assert rig.fk.paused == {0} and rig.fk.commits == []


# --- gaps ----------------------------------------------------------------------------------------------------------------------------------
def test_a_gap_is_re_read_once_and_then_accepted_because_offsets_are_not_gapless(rig):
    f, g = rig.factory, rig.graph
    a, b = new_job(f, g), new_job(f, g)
    rig.fk.group_committed[0] = 10
    rig.fk.revoke()
    rig.fk.assign(0)
    rig.fk.deliver(job_msg(0, 10, a))
    rig.fk.deliver(job_msg(0, 15, b))                                              # 11..14 do not exist (a real log can have gaps)
    pump(rig, 4)
    rig.ex.finish(ok())
    pump(rig, 6)
    assert (0, 11) in rig.fk.seeks, "the gap must be re-read before it is accepted"
    assert len(rig.ex.submitted) == 2                                              # the seek found 15 again: accepted and run
    rig.ex.finish(ok())
    pump(rig, 3)
    assert rig.c.committed == {0: 16}


# --- generations ------------------------------------------------------------------------------------------------------------------------------
def test_a_completion_from_an_earlier_assignment_never_commits_even_if_the_partition_returns(rig):
    jid = new_job(rig.factory, rig.graph)
    rig.fk.deliver(job_msg(0, 3, jid))
    pump(rig, 2)
    rig.fk.revoke()
    rig.fk.assign(0)                                                               # the SAME partition comes back
    pump(rig, 2)
    rig.ex.finish(ok())                                                            # the job finishes in the old generation
    pump(rig, 1)
    assert rig.fk.commits == [], "a completion from an earlier generation must not commit"


# --- commit errors -----------------------------------------------------------------------------------------------------------------------------
def finish_one(rig, off=0, answers=False):
    rig.fk.auto_answer = answers
    jid = new_job(rig.factory, rig.graph)
    rig.fk.deliver(job_msg(0, off, jid))
    pump(rig, 2)
    rig.ex.finish(ok())
    pump(rig, 2)


def test_a_stale_group_commit_error_is_not_retried(rig):
    finish_one(rig)
    rig.fk.answer_next(partition_error=KafkaError(KafkaError.ILLEGAL_GENERATION))
    pump(rig, 6)
    assert rig.fk.commits == [(0, 1)] and rig.c.committed == {} and rig.c.pending_commits == {}
    assert rig.c.fatal is False, "a stale-group commit error is routine (a rebalance), not a reason to stop"


def test_a_transient_commit_error_is_retried_a_bounded_number_of_times(rig):
    finish_one(rig)
    for _ in range(10):
        rig.fk.answer_next(partition_error=KafkaError(KafkaError.REQUEST_TIMED_OUT))
        pump(rig, 3)
    assert len(rig.fk.commits) == 6, "the first attempt plus MAX_COMMIT_RETRIES (5), then it stops"      # bounded
    assert rig.c.committed == {} and rig.c.pending_commits == {}


def test_a_transient_error_followed_by_success_commits(rig):
    finish_one(rig, 0)
    rig.fk.answer_next(partition_error=KafkaError(KafkaError._TRANSPORT))
    pump(rig, 2)
    assert rig.fk.commits == [(0, 1), (0, 1)]                                      # retried
    rig.fk.answer_next()
    pump(rig, 2)
    assert rig.c.committed == {0: 1}


def test_a_partition_level_error_in_a_successful_looking_request_is_not_ignored(rig):
    finish_one(rig)
    rig.fk.answer_next(error=None, partition_error=KafkaError(KafkaError.NOT_COORDINATOR))
    pump(rig, 2)
    assert rig.c.committed == {} and len(rig.fk.commits) == 2, "a partition-level failure must be seen and retried"


def test_a_request_level_error_is_applied_to_its_partitions(rig):
    finish_one(rig)
    rig.fk.answer_next(error=KafkaError(KafkaError._WAIT_COORD))                    # experiment X1: request error, partition error None
    pump(rig, 2)
    assert rig.c.committed == {} and len(rig.fk.commits) == 2


def test_a_commit_call_that_raises_is_handled(rig):
    rig.fk.commit_raise = KafkaException(KafkaError(KafkaError._WAIT_COORD))
    finish_one(rig, answers=True)
    assert rig.c.committed == {} and rig.c.pending_commits == {0: 1}              # kept for another try, nothing crashed
    rig.fk.commit_raise = None
    pump(rig, 3)
    assert rig.fk.commits == [(0, 1)] and rig.c.committed == {0: 1}


def test_a_fatal_client_error_stops_the_consumer(rig):
    finish_one(rig)
    rig.fk.answer_next(partition_error=KafkaError(KafkaError._TRANSPORT, fatal=True))
    pump(rig, 2)
    assert rig.c.fatal is True


def test_the_commit_never_blocks_the_main_thread(rig):
    finish_one(rig, answers=True)
    assert rig.fk.commits == [(0, 1)]                                              # FakeKafka.commit asserts asynchronous=True


# --- database ------------------------------------------------------------------------------------------------------------------------------------
def test_an_unreadable_database_holds_the_same_message_and_does_not_acknowledge_it(rig, factory, graph):
    jid = new_job(factory, graph)

    class Down:
        def __call__(self):
            raise OperationalError("SELECT", None, Exception("connection refused"), connection_invalidated=True)
    healthy = rig.c._factory
    rig.c._factory = Down()
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 2)
    assert rig.c.state is State.HELD_DB and (0, 0) in rig.fk.seeks and rig.fk.commits == [] and not rig.slot.busy
    assert status(factory, jid)[0] == "queued"
    rig.c._factory = healthy                                                       # the database returns, but the hold has not elapsed
    pump(rig, 3)
    assert (rig.c.state is State.HELD_DB) and rig.ex.submitted == [], "no retry before the back-off has elapsed"
    rig.clock.advance(60)
    pump(rig, 4)                                                                   # resumes; the rewound message comes again by itself
    assert len(rig.ex.submitted) == 1 and status(factory, jid) == ("running", "w1", 1)
    rig.ex.finish(ok())
    pump(rig, 3)
    assert rig.c.committed == {0: 1}


# --- ignoring what is not ours -------------------------------------------------------------------------------------------------------------------------
def test_messages_for_unowned_partitions_and_finished_offsets_are_ignored(rig):
    jid = new_job(rig.factory, rig.graph)
    rig.fk.deliver(job_msg(9, 0, jid))                                             # a partition we do not own
    pump(rig, 2)
    assert rig.ex.submitted == [] and rig.fk.commits == [] and rig.fk.seeks == []
    rig.fk.deliver(job_msg(0, 0, jid))
    pump(rig, 2)
    rig.ex.finish(ok())
    pump(rig, 3)
    rig.fk.redeliver_from(0, 0)                                                    # a redelivery of finished work
    pump(rig, 3)
    assert len(rig.ex.submitted) == 1 and rig.fk.commits == [(0, 1)]
