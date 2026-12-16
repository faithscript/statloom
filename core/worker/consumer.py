"""core/worker/consumer.py: the Kafka consumer state machine (D5, D6; W11 to W14, W28 to W30).

Navigation:
  State             STARTING, FETCHING, PROCESSING, HELD_RECOVERY, HELD_DB, DRAINING
  JobConsumer       step() = one loop iteration; run() loops; every Kafka call is made from the thread that runs it
  classify_commit_error   stale-group / transient / fatal / other, from a Kafka error
  CONSUMER_GROUP    "statloom-workers"

What it does with a message (details in v1/component6.md):
  1. not owned -> ignore; already finished -> ignore
  2. slot busy / held / draining -> REWIND (seek back, pause that partition): never drop, never commit
  3. an earlier delivered offset is unfinished, or a gap -> seek back; offsets are NOT assumed gapless
  4. malformed -> skip, acknowledge (the one approved acknowledgement that is not a durable job state)
  5. claim (reconciled). Not claimable -> acknowledge by the job's state. Unknown, or Statloom's database / pool failed
     -> hold the SAME message and retry with back-off
  6. claimed -> pause everything, hand the attempt to the executor thread
  7. the attempt ends -> main thread acknowledges (if the disposition is durable and known) or rewinds
  An unexpected exception in the handler is a hold with back-off: it NEVER justifies acknowledging (finding A2).
Pauses (finding A1): the consumer records every partition it pauses; on every step it resumes the ones nothing requires
to be paused any more (a rewind while not busy is resumed at once; while busy or held, when that ends). A new
assignment starts unpaused and the record is cleared, so every pause has a resume or an assignment-removal path.
Commits (findings A8/B1; experiments X1, X3): auto-commit and auto-store are off; a commit names offset+1 for an
eligible receipt only, one partition per request. Commits are ASYNCHRONOUS and never block one another. Answers are NOT
guaranteed to arrive in issue order: librdkafka resends a request after a retriable error (and defers one while the
coordinator is away) while later requests proceed, and experiment X3 saw the first of two requests answered after the
second. So every request carries a TOKEN in its offset metadata ("sl:<instance>:<seq>", unique for this consumer's
lifetime: the sequence never resets), which the client copies into the answer. An answer is matched by token and must
name the same topic, partition and offset as the recorded request; an answer with a missing, unknown or inconsistent
token decides nothing (a fatal error is still obeyed) and adds nothing to the bookkeeping. At most
MAX_RECORDED_REQUESTS outstanding requests are remembered (the oldest is forgotten: its answer then decides nothing).
An answer for an earlier generation never decides the current generation's bookkeeping; a missing answer blocks
nothing. Every offset ever sent was eligible in the generation that sent it, so no answer, in any order, can make the
consumer acknowledge past unprocessed work. The client can still deliver retried requests to the broker after newer
ones, so the group's stored offset for a partition can move BACKWARDS under errors; that only causes redelivery, which
the disposition table acknowledges without running the job again.
Never logs a payload, only reason codes, partition, offset, generation, and ids (never the token).
"""
import logging
import queue
import random
import threading
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from core.services.job_state import reclaim_expired
from core.worker.evidence import EvidenceBoard, FetchProgress, parse_kafka_stats
from core.worker.executor import AttemptExecutor
from core.worker.messages import MalformedMessage, parse_message
from core.worker.partitions import Kind, PartitionTracker, Receipt
from core.worker.pipeline import Attempt, AttemptResult, Result
from core.worker.reconcile import ClaimKind, claim_reconciled, observe_job
from core.worker.slot import WorkSlot

log = logging.getLogger("statloom.worker.consumer")

CONSUMER_GROUP = "statloom-workers"
MAX_COMMIT_RETRIES = 5
MAX_RECORDED_REQUESTS = 1000          # outstanding commit requests remembered for matching answers (oldest forgotten)
STALE_GROUP = {"ILLEGAL_GENERATION", "UNKNOWN_MEMBER_ID", "REBALANCE_IN_PROGRESS", "FENCED_INSTANCE_ID", "_ASSIGNMENT_LOST"}
TRANSIENT = {"REQUEST_TIMED_OUT", "COORDINATOR_NOT_AVAILABLE", "NOT_COORDINATOR", "COORDINATOR_LOAD_IN_PROGRESS",
             "_TRANSPORT", "_TIMED_OUT", "_WAIT_COORD", "_ALL_BROKERS_DOWN", "_DESTROY"}


STATE_LOG_SECONDS = 30.0


class State(Enum):
    STARTING = "starting"
    FETCHING = "fetching"
    PROCESSING = "processing"
    HELD_RECOVERY = "held_recovery"
    HELD_DB = "held_db"
    DRAINING = "draining"


def classify_commit_error(err) -> str:
    """'fatal' | 'stale' | 'transient' | 'other' for a KafkaError (or anything with name() and fatal())."""
    try:
        if err.fatal():
            return "fatal"
    except Exception:  # noqa: BLE001
        pass
    name = err.name() if hasattr(err, "name") else str(err)
    if name in STALE_GROUP:
        return "stale"
    if name in TRANSIENT:
        return "transient"
    return "other"


@dataclass
class _Completion:
    receipt: Receipt
    outcome: Any                      # AttemptResult or an exception


@dataclass(frozen=True)
class _Request:
    token: str                           # sent as the offset metadata; the client copies it into the answer
    generation: int
    partition: int
    offset: int


class JobConsumer:
    def __init__(self, *, bootstrap_servers: str, topic: str, group_id: str = CONSUMER_GROUP, settings, factory,
                 slot: WorkSlot, executor: AttemptExecutor, worker: str, evidence: EvidenceBoard | None = None,
                 beacon: Callable[[], None] | None = None, stop_event: threading.Event | None = None,
                 clock=time.monotonic, sleep=time.sleep, rng: random.Random | None = None,
                 consumer_factory: Callable[[dict], Any] = Consumer, extra_config: dict | None = None,
                 poll_timeout: float = 1.0) -> None:
        self._topic, self._s, self._factory = topic, settings, factory
        self._poll_timeout = poll_timeout
        self._slot, self._executor, self._worker = slot, executor, worker
        self._evidence = evidence
        self.fetch_progress = FetchProgress(settings.fetch_stall_seconds, clock)
        self._beacon = beacon or (lambda: None)
        self._stop = stop_event or threading.Event()
        self._clock, self._sleep, self._rng = clock, sleep, rng or random.Random()
        self._tracker = PartitionTracker()
        self._done: "queue.Queue[_Completion]" = queue.Queue()
        self._pending: dict[int, int] = {}            # partition -> offset to commit, not yet sent
        self._sent: dict[int, int] = {}               # partition -> highest offset sent in the current generation
        self._requests: "OrderedDict[str, _Request]" = OrderedDict()   # token -> outstanding request, oldest first
        self._token_prefix = f"sl:{uuid.uuid4().hex[:8]}:"
        self._seq = 0                                 # never reset: tokens are unique for this consumer's lifetime
        self.unmatched_answers = 0                    # answers that decided nothing (missing/unknown/inconsistent token)
        self.forgotten_requests = 0                   # requests dropped from the record at the cap
        self._retries: dict[int, int] = {}
        self.committed: dict[int, int] = {}           # partition -> highest offset the broker confirmed (this generation)
        self._paused_parts: set[int] = set()          # partitions this consumer has paused (the client's pause state)
        self._draining = False
        self._hold_until = 0.0
        self._state_logged_at = float("-inf")
        self._hold_failures = 0
        self._started = False
        self.fatal = False
        self.messages_seen = 0
        config = {
            "bootstrap.servers": bootstrap_servers, "group.id": group_id,
            "enable.auto.commit": False, "enable.auto.offset.store": False, "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "range", "max.poll.interval.ms": 300_000, "session.timeout.ms": 30_000,
            "statistics.interval.ms": 5_000, "log_level": 3,
            "metadata.recovery.rebootstrap.trigger.ms": 30_000,
            "on_commit": self._on_commit, "stats_cb": self._on_stats, "error_cb": self._on_error,
            "logger": logging.getLogger("statloom.kafka.lib"),
        }
        config.update(extra_config or {})
        self._config = config
        self._consumer = consumer_factory(config)

    # --- lifecycle ------------------------------------------------------------------------------------
    def start(self) -> None:
        self._consumer.subscribe([self._topic], on_assign=self._on_assign, on_revoke=self._on_revoke, on_lost=self._on_lost)
        self._started = True

    def begin_drain(self) -> None:
        """Stop taking messages; keep polling (paused) so the group is not abandoned mid-drain."""
        self._draining = True

    def close(self) -> None:
        self._consumer.close()

    def run(self) -> None:
        while not self._stop.is_set() and not self.fatal:
            self.step(self._poll_timeout)

    # --- introspection ----------------------------------------------------------------------------------
    @property
    def state(self) -> State:
        if not self._started:
            return State.STARTING
        if self._draining:
            return State.DRAINING
        if self._clock() < self._hold_until:
            return State.HELD_DB
        owner = self._slot.owner
        if owner == "consumer":
            return State.PROCESSING
        if owner is not None:
            return State.HELD_RECOVERY
        return State.FETCHING

    @property
    def tracker(self) -> PartitionTracker:
        return self._tracker

    @property
    def pending_commits(self) -> dict[int, int]:
        return dict(self._pending)

    @property
    def inflight_commits(self) -> dict[int, int]:
        """Unanswered requests of the CURRENT generation: partition -> highest offset."""
        out: dict[int, int] = {}
        for r in self._requests.values():
            if r.generation == self._tracker.generation:
                out[r.partition] = max(out.get(r.partition, r.offset), r.offset)
        return out

    @property
    def recorded_requests(self) -> int:
        """Outstanding commit requests remembered for matching answers (at most MAX_RECORDED_REQUESTS)."""
        return len(self._requests)

    @property
    def paused_partitions(self) -> set[int]:
        return set(self._paused_parts)

    def _want_paused(self) -> bool:
        return self._draining or self._slot.busy or self._clock() < self._hold_until

    # --- one iteration -----------------------------------------------------------------------------------
    def step(self, poll_timeout: float = 1.0) -> None:
        self._beacon()
        self._log_state()
        self._drain_completions()
        self._sync_pause()
        self._issue_commits()
        msg = self._consumer.poll(poll_timeout)          # callbacks (assign, revoke, commit, stats, error) run in here
        self._sync_pause()                               # e.g. newly assigned partitions while busy: pause them NOW
        if msg is None:
            return
        if msg.error() is not None:
            self._handle_error(msg.error())
            return
        self.messages_seen += 1
        p, o = msg.partition(), msg.offset()
        try:
            self._handle_message(msg)
        except Exception as e:  # noqa: BLE001  never a reason to acknowledge: hold, return the message, retry later
            log.error("handler_error", extra={"partition": p, "offset": o, "reason": type(e).__name__.lower()[:60]})
            self._begin_hold()
            self._rewind(p, o)

    def _log_state(self) -> None:
        now = self._clock()
        if now - self._state_logged_at >= STATE_LOG_SECONDS and log.isEnabledFor(logging.DEBUG):
            self._state_logged_at = now
            log.debug("consumer_state", extra={"reason": self.state.value, "partition": len(self._paused_parts),
                                               "generation": self._tracker.generation})

    def _sync_pause(self) -> None:
        """Make the client's pause state match what is required: everything paused while busy, held or draining;
        otherwise nothing (every pause this consumer issued, including a rewind's, is resumed here)."""
        assigned = {tp.partition for tp in self._consumer.assignment()}
        self._paused_parts &= assigned                   # a partition no longer assigned is no longer ours to resume
        if self._want_paused():
            todo = assigned - self._paused_parts
            if todo:
                self._consumer.pause([TopicPartition(self._topic, q) for q in sorted(todo)])
                self._paused_parts |= todo
        elif self._paused_parts:
            todo = sorted(self._paused_parts)
            self._consumer.resume([TopicPartition(self._topic, q) for q in todo])
            self._paused_parts.clear()

    def _pause_one(self, partition: int) -> None:
        self._consumer.pause([TopicPartition(self._topic, partition)])
        self._paused_parts.add(partition)

    # --- messages ------------------------------------------------------------------------------------------
    def _handle_message(self, msg) -> None:
        p, o = msg.partition(), msg.offset()
        d = self._tracker.classify(p, o)
        if d.kind is Kind.NOT_OWNED or d.kind is Kind.ALREADY_DONE:
            log.debug("message_ignored", extra={"partition": p, "offset": o, "reason": d.kind.value,
                                                 "generation": self._tracker.generation})
            return
        if self._want_paused():                           # slot busy, held, or draining: not now
            self._rewind(p, o)
            return
        if d.kind is Kind.REWIND:
            log.warning("offset_rewind", extra={"partition": p, "offset": d.seek_to, "generation": self._tracker.generation})
            self._seek(p, d.seek_to)
            return
        if d.kind is Kind.ACCEPT_AFTER_GAP:
            log.warning("offset_gap", extra={"partition": p, "offset": o, "generation": self._tracker.generation,
                                              "reason": "gap_accepted"})
        value = msg.value()
        try:
            job_id = parse_message(value)
        except MalformedMessage as e:
            log.warning("message_skipped", extra={"partition": p, "offset": o, "reason": e.reason,
                                                   "generation": self._tracker.generation})
            self._ack(self._tracker.receipt(p, o))
            return
        if not self._slot.try_acquire("consumer"):        # recovery took the slot between the check and now
            self._rewind(p, o)
            return
        receipt = self._tracker.receipt(p, o)
        handed_over = False
        try:
            handed_over = self._claim_and_dispatch(job_id, receipt)
        finally:
            if not handed_over:
                self._slot.release("consumer")

    def _claim_and_dispatch(self, job_id: uuid.UUID, receipt: Receipt) -> bool:
        s = self._s
        observe = lambda: observe_job(self._factory, job_id)               # noqa: E731
        common = dict(budget_seconds=s.reconcile_budget_seconds, clock=self._clock, sleep=self._sleep, observe=observe,
                      stop=self._stop, progress=self._beacon)
        res = claim_reconciled(self._factory, job_id, self._worker, s.lease_seconds, **common)
        if res.kind is ClaimKind.UNRESOLVED:
            self._hold(receipt)                                            # the database could not tell us: same message, later
            return False
        if res.kind is ClaimKind.NOT_CLAIMABLE:
            obs = res.obs
            if obs is not None and obs.status == "running" and obs.lease_expired:
                res = claim_reconciled(self._factory, job_id, self._worker, s.lease_seconds, claim_fn=reclaim_expired,
                                       reclaim=True, **common)
                if res.kind is ClaimKind.UNRESOLVED:
                    self._hold(receipt)
                    return False
            if res.kind is ClaimKind.NOT_CLAIMABLE:
                # not runnable: the job is terminal, delayed, owned under a live lease, unknown, or lost to another worker.
                # The disposition is durable and KNOWN (we just read it): acknowledge.
                obs = res.obs
                log.info("message_skipped", extra={"job_id": str(job_id), "partition": receipt.partition,
                                                    "offset": receipt.offset, "reason": _skip_reason(obs),
                                                    "generation": receipt.generation})
                self._hold_failures = 0
                self._ack(receipt)
                return False
        # CLAIMED or ADOPTED
        self._hold_failures = 0
        if res.job_status == "failed":                                      # a reclaim found the job at its cap and failed it
            self._ack(receipt)
            return False
        log.info("job_claimed", extra={"job_id": str(job_id), "worker": self._worker, "attempt": res.attempt,
                                       "partition": receipt.partition, "offset": receipt.offset,
                                       "generation": receipt.generation, "outcome": res.kind.value})
        attempt = Attempt(job_id, self._worker, res.attempt, res.max_attempts, res.first_sent_at, ref=receipt)
        self._executor.submit(attempt, lambda outcome, r=receipt: self._done.put(_Completion(r, outcome)))
        self._sync_pause()                                                  # the slot is now busy: pause everything
        return True

    # --- completions ------------------------------------------------------------------------------------------
    def _drain_completions(self) -> None:
        while True:
            try:
                c = self._done.get_nowait()
            except queue.Empty:
                return
            self._slot.release("consumer")
            r = c.receipt
            outcome = c.outcome
            if isinstance(outcome, AttemptResult) and outcome.ack:
                self._ack(r)
                continue
            # not acknowledged (abandoned, released, shutdown-released, unresolved, or an exception): return the message
            result = outcome.result if isinstance(outcome, AttemptResult) else None
            log.info("message_returned", extra={"partition": r.partition, "offset": r.offset, "generation": r.generation,
                                                "outcome": result.value if result else "error"})
            hold = result in (None, Result.ABANDONED, Result.UNRESOLVED)
            self._rewind_receipt(r, hold=hold)

    # --- rewinding ------------------------------------------------------------------------------------------------
    def _seek(self, partition: int, offset: int) -> None:
        self._consumer.seek(TopicPartition(self._topic, partition, offset))

    def _rewind(self, partition: int, offset: int, held: bool = False) -> None:
        """Return a message we cannot process now: seek back to it and pause its partition (recorded, so the next
        step resumes it as soon as nothing requires the pause). Never commits."""
        self._seek(partition, offset)
        self._pause_one(partition)
        log.info("message_returned", extra={"partition": partition, "offset": offset,
                                            "generation": self._tracker.generation, "reason": "held" if held else "busy"})

    def _rewind_receipt(self, r: Receipt, hold: bool) -> None:
        if r.generation != self._tracker.generation or r.partition not in self._tracker.owned:
            return                                                       # the new owner of the partition reads it
        if hold:
            self._begin_hold()
        self._seek(r.partition, r.offset)
        self._pause_one(r.partition)

    def _hold(self, receipt: Receipt) -> None:
        self._begin_hold()
        self._rewind(receipt.partition, receipt.offset, held=True)

    def _begin_hold(self) -> None:
        self._hold_failures += 1
        delay = min(30.0, 1.0 * 2 ** min(self._hold_failures - 1, 5)) * (0.8 + 0.4 * self._rng.random())
        self._hold_until = self._clock() + delay
        log.warning("db_hold", extra={"delay_ms": int(delay * 1000), "generation": self._tracker.generation})

    # --- acknowledging and committing --------------------------------------------------------------------------------
    def _ack(self, receipt: Receipt) -> None:
        off = self._tracker.complete(receipt)
        if off is None:
            log.info("commit_skipped_ineligible", extra={"partition": receipt.partition, "offset": receipt.offset,
                                                           "generation": receipt.generation})
            return
        self._pending[receipt.partition] = max(self._pending.get(receipt.partition, 0), off)
        self._issue_commits()

    def _issue_commits(self) -> None:
        """Send every pending commit at once: a request never waits for an earlier one's answer (finding B1)."""
        for p, off in list(self._pending.items()):
            del self._pending[p]
            self._seq += 1
            token = f"{self._token_prefix}{self._seq}"
            try:
                self._consumer.commit(offsets=[TopicPartition(self._topic, p, off, metadata=token)], asynchronous=True)
            except KafkaException as e:
                self._commit_failed(p, off, e.args[0])
                continue
            self._remember(_Request(token, self._tracker.generation, p, off))
            self._sent[p] = max(self._sent.get(p, -1), off)

    def _remember(self, req: _Request) -> None:
        self._requests[req.token] = req
        while len(self._requests) > MAX_RECORDED_REQUESTS:
            _, old = self._requests.popitem(last=False)              # its answer, if it ever comes, decides nothing
            self.forgotten_requests += 1
            log.warning("commit_request_forgotten", extra={"partition": old.partition, "offset": old.offset,
                                                           "generation": old.generation})

    def _on_commit(self, err, partitions) -> None:
        """Runs inside poll(): the answer to ONE request, in ANY order (experiment X3), matched by its token."""
        tps = list(partitions or ())
        if not tps:
            self._unmatched("no_partitions", None, err)
            return
        for tp in tps:
            e = tp.error or err
            token = getattr(tp, "metadata", None)
            req = self._requests.get(token) if token else None
            if req is None:
                self._unmatched("unknown_token" if token else "missing_token", tp, e)
                continue
            if (tp.topic, tp.partition, tp.offset) != (self._topic, req.partition, req.offset):
                self._unmatched("inconsistent_token", tp, e)                 # not evidence about the recorded request
                continue
            del self._requests[token]
            if req.generation != self._tracker.generation:                  # an earlier generation's answer: decides nothing
                if e is not None and classify_commit_error(e) == "fatal":
                    self.fatal = True
                continue
            if e is None:
                self.committed[req.partition] = max(self.committed.get(req.partition, 0), req.offset)
                self._retries.pop(req.partition, None)
            else:
                self._commit_failed(req.partition, req.offset, e)

    def _unmatched(self, reason: str, tp, err) -> None:
        """An answer that cannot be tied to exactly one recorded request: it decides nothing, except a fatal error."""
        self.unmatched_answers += 1
        extra: dict = {"reason": reason, "outcome": classify_commit_error(err) if err is not None else "ok"}
        if tp is not None:
            extra.update(partition=tp.partition, offset=tp.offset)
        log.warning("commit_answer_unmatched", extra=extra)
        if err is not None and classify_commit_error(err) == "fatal":
            self.fatal = True

    def _commit_failed(self, p: int, off: int, err) -> None:
        kind = classify_commit_error(err)
        name = err.name().lower() if hasattr(err, "name") else "unknown"
        log.warning("commit_failed", extra={"partition": p, "offset": off, "reason": name[:60], "outcome": kind,
                                            "generation": self._tracker.generation})
        if kind == "fatal":
            self.fatal = True
        elif kind == "transient":
            n = self._retries[p] = self._retries.get(p, 0) + 1
            if n <= MAX_COMMIT_RETRIES and off >= self._sent.get(p, -1):   # (a newer request already covers an older one)
                self._pending[p] = max(self._pending.get(p, 0), off)
        # stale and other: do not retry; the message is redelivered and acknowledged without work

    def flush_commits(self, timeout: float) -> bool:
        """Best effort at shutdown: send what is pending and poll until the current generation's requests are answered."""
        end = self._clock() + timeout
        while (self._pending or self.inflight_commits) and self._clock() < end:
            self._issue_commits()
            self._consumer.poll(0.1)
        return not (self._pending or self.inflight_commits)

    # --- callbacks (run inside poll, on this thread) --------------------------------------------------------------------
    def _new_generation(self) -> None:
        self._pending.clear()
        self._sent.clear()
        self._retries.clear()
        self.committed.clear()
        self._paused_parts.clear()                                              # a new assignment starts unpaused

    def _on_assign(self, consumer, partitions) -> None:
        self._tracker.on_assign([p.partition for p in partitions])
        self._new_generation()
        log.info("assigned", extra={"generation": self._tracker.generation, "partition": len(partitions)})

    def _on_revoke(self, consumer, partitions) -> None:
        self._tracker.on_revoke(None)                                           # eager: everything is revoked
        self._new_generation()
        log.info("revoked", extra={"generation": self._tracker.generation})

    def _on_lost(self, consumer, partitions) -> None:
        self._on_revoke(consumer, partitions)

    def _on_stats(self, raw) -> None:
        ev = parse_kafka_stats(raw)
        if self._evidence is not None:
            self._evidence.record("kafka", bool(ev and ev.connected_and_steady))
        if ev is None:
            return
        fetching = {tp.partition for tp in self._consumer.assignment()} - self._paused_parts
        if self.fetch_progress.observe(ev.fetch_requests, ev.group_steady and bool(fetching)):
            log.warning("consumer_fetch_stalled", extra={"partition": len(fetching), "generation": self._tracker.generation,
                                                         "duration_ms": int(self.fetch_progress.stalled_seconds() * 1000)})

    def _on_error(self, err) -> None:
        try:
            if err.fatal():
                self.fatal = True
        except Exception:  # noqa: BLE001
            pass
        log.warning("kafka_client_error", extra={"reason": err.name().lower()[:60]})

    def _handle_error(self, err) -> None:
        if err.code() == KafkaError._PARTITION_EOF:
            return
        if err.fatal():
            self.fatal = True
        log.warning("kafka_error", extra={"reason": err.name().lower()[:60]})


def _skip_reason(obs) -> str:
    if obs is None:
        return "unknown_job"
    if obs.status in ("succeeded", "failed"):
        return "terminal"
    if obs.status == "queued":
        return "not_available" if not obs.available else "not_claimable"
    return "owned"
