"""Component 6, P3: the attempt guard, the work slot, the progress beacons and the evidence board (pure).

Navigation:
  guard      exactly one outcome per attempt, under heavy contention; waiting for the winner
  slot       one attempt in flight per process; the right party releases
  beacons    a loop that stops stamping is reported; an idle loop can be excluded
  evidence   an observation counts only while ok AND recent; stats parsing
"""
import threading

import pytest

from core.worker.evidence import Beacons, EvidenceBoard, FetchProgress, KafkaEvidence, parse_kafka_stats
from tests.worker_support import FakeClock
from core.worker.guard import AttemptGuard, GuardState
from core.worker.slot import WorkSlot


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, s):
        self.t += s


# --- guard ------------------------------------------------------------------------------------------
def test_only_one_of_many_contenders_wins_and_the_rest_do_nothing():
    for round_ in range(200):
        g = AttemptGuard()
        kinds = ["complete", "fail", "release", "abandon"] * 8
        barrier = threading.Barrier(len(kinds))
        wins = []

        def contend(kind):
            barrier.wait()
            if g.begin_outcome(kind):
                wins.append(kind)
        ts = [threading.Thread(target=contend, args=(k,)) for k in kinds]
        [t.start() for t in ts]
        [t.join() for t in ts]
        assert len(wins) == 1, (round_, wins)
        assert g.state is GuardState.OUTCOME and g.kind == wins[0]


def test_the_lifecycle_and_waiting_for_the_winner():
    g = AttemptGuard()
    assert g.is_active() and g.kind is None
    assert g.begin_outcome("release") and not g.is_active()
    assert not g.begin_outcome("complete")                   # too late: the release won
    assert g.wait_done(0.05) is False                        # the winner has not finished
    t = threading.Timer(0.05, g.finish)
    t.start()
    assert g.wait_done(5) is True and g.state is GuardState.DONE
    t.join()
    assert not g.begin_outcome("fail")                       # DONE stays done


def test_misuse_is_loud():
    g = AttemptGuard()
    with pytest.raises(RuntimeError):
        g.finish()                                           # finishing an outcome nobody began
    with pytest.raises(ValueError):
        g.begin_outcome("explode")


# --- slot ---------------------------------------------------------------------------------------------
def test_the_slot_admits_one_holder_and_only_the_holder_may_release():
    s = WorkSlot()
    assert not s.busy and s.try_acquire("consumer") and s.busy and s.owner == "consumer"
    assert not s.try_acquire("recovery") and not s.try_acquire("consumer")      # not reentrant
    with pytest.raises(RuntimeError):
        s.release("recovery")
    s.release("consumer")
    assert s.try_acquire("recovery") and s.owner == "recovery"


def test_the_slot_under_contention_has_exactly_one_winner_per_round():
    s = WorkSlot()
    for _ in range(100):
        barrier = threading.Barrier(16)
        wins = []

        def go(i):
            barrier.wait()
            if s.try_acquire(f"p{i}"):
                wins.append(i)
        ts = [threading.Thread(target=go, args=(i,)) for i in range(16)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        assert len(wins) == 1
        s.release(f"p{wins[0]}")


# --- beacons --------------------------------------------------------------------------------------------
def test_a_loop_that_stops_stamping_is_reported_overdue_and_recovers_when_it_stamps():
    c = FakeClock()
    b = Beacons(c)
    b.register("main", 60)
    b.register("dispatch", 120)
    assert b.overdue() == []
    c.advance(61)
    assert b.overdue() == ["main"]
    b.stamp("main")
    c.advance(60)
    assert b.overdue() == ["dispatch"]                                # main is 60 s old (not over); dispatch is 121 s old
    b.stamp("dispatch")
    assert b.overdue() == []
    with pytest.raises(KeyError):
        b.stamp("unknown")


def test_an_idle_loop_can_be_suspended_and_resumes_with_a_fresh_stamp():
    c = FakeClock()
    b = Beacons(c)
    b.register("keeper", 50)
    b.suspend("keeper")
    c.advance(10_000)
    assert b.overdue() == []                                          # no attempt running: not judged
    b.resume("keeper")
    assert b.overdue() == []                                          # resuming stamps it
    c.advance(51)
    assert b.overdue() == ["keeper"]


# --- evidence -----------------------------------------------------------------------------------------------
def test_evidence_counts_only_while_ok_and_recent():
    c = FakeClock()
    e = EvidenceBoard(c)
    assert not e.fresh_ok("postgres", 30)                              # never observed
    e.record("postgres", True)
    assert e.fresh_ok("postgres", 30)
    c.advance(31)
    assert not e.fresh_ok("postgres", 30)                              # a hung probe thread leaves stale evidence: not ready
    e.record("postgres", False)
    assert not e.fresh_ok("postgres", 30)                              # a recent FAILURE is not evidence of health
    e.record("postgres", True)
    assert e.fresh_ok("postgres", 30) and e.get("postgres").ok


def test_kafka_stats_are_reduced_to_connectivity_and_membership():
    stats = ('{"brokers": {"127.0.0.1:9094/1": {"state": "UP", "nodeid": 1}, "bootstrap": {"state": "UP", "nodeid": -1}},'
             ' "cgrp": {"state": "up", "join_state": "steady"}}')
    ev = parse_kafka_stats(stats)
    assert ev == KafkaEvidence(1, "up", "steady") and ev.connected_and_steady        # the bootstrap pseudo-broker is not counted
    assert not parse_kafka_stats('{"brokers": {"b": {"state": "DOWN", "nodeid": 1}}, "cgrp": {"join_state": "steady"}}').connected_and_steady
    assert not parse_kafka_stats('{"brokers": {"b": {"state": "UP", "nodeid": 1}}, "cgrp": {"join_state": "wait-join"}}').connected_and_steady
    assert not parse_kafka_stats('{"brokers": {"b": {"state": "UP", "nodeid": 1}}}').connected_and_steady          # no group yet
    assert parse_kafka_stats("{not json") is None and parse_kafka_stats(b"") is None
    assert parse_kafka_stats("[]") is None


def test_kafka_stats_count_fetch_requests_on_real_brokers_only():
    stats = ('{"brokers": {"k:9092/1": {"state": "UP", "nodeid": 1, "req": {"Fetch": 7, "Heartbeat": 3}},'
             ' "k:9092/2": {"state": "DOWN", "nodeid": 2, "req": {"Fetch": 5}},'
             ' "bootstrap": {"state": "UP", "nodeid": -1, "req": {"Fetch": 100}}},'
             ' "cgrp": {"state": "up", "join_state": "steady"}}')
    ev = parse_kafka_stats(stats)
    assert ev.fetch_requests == 12 and ev.group_steady
    assert not parse_kafka_stats('{"cgrp": {"state": "query-coord", "join_state": "steady"}}').group_steady
    assert not parse_kafka_stats('{"cgrp": {"state": "up", "join_state": "wait-join"}}').group_steady
    assert parse_kafka_stats('{"brokers": {"b": {"state": "UP", "nodeid": 1}}}').fetch_requests == 0


def test_fetch_progress_stalls_only_while_expecting_fetches_that_do_not_come():
    c = FakeClock()
    f = FetchProgress(60, c)
    assert not f.observe(10, True) and not f.stalled()
    c.advance(59)
    assert not f.observe(10, True) and not f.stalled()
    c.advance(1)
    assert f.observe(10, True) and f.stalled()
    c.advance(5)
    assert not f.observe(10, True) and f.stalled()
    assert not f.observe(11, True) and not f.stalled()
    c.advance(61)
    assert f.stalled()
    assert not f.observe(11, False) and not f.stalled()
    c.advance(120)
    assert not f.observe(11, False) and not f.stalled()
    assert not f.observe(11, True)
    c.advance(59)
    assert not f.stalled()
    assert not f.observe(3, True)
    c.advance(59)
    assert not f.stalled()
