"""tests/fake_kafka.py: a scripted Kafka consumer client with REAL pause / seek / position semantics (test code only).

Why this exists: an earlier fake delivered scripted messages whatever the pause state, so tests "re-delivered" rewound
messages by hand and could not see a partition left paused for good (review finding A1). This model follows what the
P6 and remediation experiments measured on librdkafka:
  * each partition is a sparse log {offset: message}; offsets need not be contiguous (transactional control records and
    compaction leave gaps; seeking into a gap delivers the next EXISTING offset)
  * a partition has a fetch position; poll() delivers the next existing message at or after it, from an ASSIGNED and
    UNPAUSED partition only, and advances the position
  * pause() stops delivery at once (nothing already fetched leaks out); resume() continues from the position
  * seek() moves the position (paused or not); delivery restarts exactly there
  * a new assignment starts at the group's committed offset (0 if none) and is NOT paused (pausing inside on_assign
    has no effect on the real client, so the fake ignores nothing here: on_assign simply runs inside poll)
  * every asynchronous commit is answered exactly once through on_commit inside poll(); automatic answers come in issue
    order (the normal path, experiment X1). A test can hold answers back (`auto_answer=False`, a slow or unreachable
    coordinator) and release them OUT of order with `answer_at` (experiment X3: a retried or deferred request is answered
    after later ones). Like librdkafka, an answer is a copy of the request's partition list, metadata (the consumer's
    correlation token) included; `answer_at(..., strip_metadata=True)` models a client that stops copying it, and
    `answer_forged` delivers an answer that matches no request (unknown or inconsistent token)
Scripted control events (assign / revoke / held commit answers) are processed one per poll(), before messages.
`inject_stale(msg)` delivers a message out of order on the next poll, to model a stale delivery (finding B2).
"""
from collections import deque


class Msg:
    def __init__(self, partition, offset, value, error=None):
        self._p, self._o, self._v, self._e = partition, offset, value, error

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def value(self):
        return self._v

    def key(self):
        return b"k"

    def error(self):
        return self._e


class TP:
    """Duck-typed TopicPartition (the real one has a read-only .error)."""
    def __init__(self, partition, offset=-1001, error=None, topic="t", metadata=None):
        self.partition, self.offset, self.error, self.topic, self.metadata = partition, offset, error, topic, metadata


class FakeKafka:
    def __init__(self, config):
        self.config = config
        self.logs: dict[int, dict[int, Msg]] = {}
        self.position: dict[int, int] = {}
        self.group_committed: dict[int, int] = {}       # what the "broker" has stored for the group
        self.assigned: list[int] = []
        self.paused: set[int] = set()
        self.events = deque()
        self.stale = deque()
        self.seeks, self.commits, self.pause_calls, self.resume_calls = [], [], [], []
        self.answers = deque()                          # [(topic, partition, offset, metadata)] per held request, issue order
        self.sent_metadata = []                         # the metadata of every commit request, in issue order
        self.auto_answer = True
        self.commit_raise = None
        self.on_assign = self.on_revoke = self.on_lost = None
        self.closed = False
        self.polls = 0
        self.topic = "t"

    # --- scripting ----------------------------------------------------------------------------------------
    def deliver(self, msg: Msg) -> None:
        """Append a message to its partition's log (at the message's own offset)."""
        self.logs.setdefault(msg.partition(), {})[msg.offset()] = msg

    def assign(self, *parts):
        self.events.append(("assign", list(parts)))

    def revoke(self):
        self.events.append(("revoke", None))

    def answer_next(self, error=None, partition_error=None):
        """Release the oldest held commit answer (auto_answer=False), optionally as a failure."""
        self.events.append(("answer", (0, error, partition_error, False)))

    def answer_at(self, index, error=None, partition_error=None, strip_metadata=False):
        """Release the held answer at `index` (0 oldest, -1 newest): answers out of issue order (experiment X3)."""
        self.events.append(("answer", (index, error, partition_error, strip_metadata)))

    def answer_forged(self, partition, offset, metadata, topic=None, error=None, partition_error=None):
        """Deliver an answer that is not the copy of any held request (no held answer is consumed)."""
        self.events.append(("forged", (partition, offset, metadata, topic, error, partition_error)))

    def inject_stale(self, msg: Msg) -> None:
        self.stale.append(msg)

    def redeliver_from(self, partition: int, offset: int) -> None:
        """Model the broker redelivering from `offset` (e.g. after a restart): test-driven repositioning."""
        self.position[partition] = offset

    # --- the client interface -----------------------------------------------------------------------------
    def subscribe(self, topics, on_assign=None, on_revoke=None, on_lost=None):
        self.on_assign, self.on_revoke, self.on_lost = on_assign, on_revoke, on_lost

    def poll(self, timeout):
        self.polls += 1
        if self.events:
            kind, arg = self.events.popleft()
            if kind == "assign":
                self.assigned, self.paused = list(arg), set()
                for p in arg:
                    self.position[p] = self.group_committed.get(p, 0)
                self.on_assign(self, [TP(p) for p in arg])
            elif kind == "revoke":
                parts = [TP(p) for p in self.assigned]
                self.assigned, self.paused = [], set()
                self.on_revoke(self, parts)
            elif kind == "answer":
                self._answer(*arg)
            elif kind == "forged":
                p, o, md, topic, error, perr = arg
                self.config["on_commit"](error, [TP(p, o, perr, topic=topic or self.topic, metadata=md)])
            return None
        if self.auto_answer and self.answers:
            self._answer(0, None, None, False)
            return None
        if self.stale:
            return self.stale.popleft()
        for p in sorted(self.assigned):
            if p in self.paused:
                continue
            pos = self.position.get(p, 0)
            nxt = [o for o in self.logs.get(p, {}) if o >= pos]
            if nxt:
                o = min(nxt)
                self.position[p] = o + 1
                return self.logs[p][o]
        return None

    def _answer(self, index, error, partition_error, strip_metadata):
        if not self.answers:
            return
        parts = self.answers[index]
        del self.answers[index]
        out = [TP(p, o, partition_error, topic=t, metadata=None if strip_metadata else md) for t, p, o, md in parts]
        if error is None and partition_error is None:
            for _t, p, o, _md in parts:
                self.group_committed[p] = o
        self.config["on_commit"](error, out)

    def assignment(self):
        return [TP(p) for p in self.assigned]

    def pause(self, parts):
        self.pause_calls.append(sorted(t.partition for t in parts))
        self.paused |= {t.partition for t in parts}

    def resume(self, parts):
        self.resume_calls.append(sorted(t.partition for t in parts))
        self.paused -= {t.partition for t in parts}

    def seek(self, tp):
        self.seeks.append((tp.partition, tp.offset))
        self.position[tp.partition] = tp.offset

    def commit(self, offsets=None, asynchronous=True):
        assert asynchronous is True, "the worker must not make a blocking commit"
        if self.commit_raise is not None:
            raise self.commit_raise
        self.topic = offsets[0].topic
        self.commits.extend((t.partition, t.offset) for t in offsets)
        self.sent_metadata.extend(t.metadata for t in offsets)
        self.answers.append([(t.topic, t.partition, t.offset, t.metadata) for t in offsets])

    def close(self):
        self.closed = True
