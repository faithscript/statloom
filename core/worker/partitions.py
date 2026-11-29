"""core/worker/partitions.py: which offsets this consumer may commit (W28, W29, W30). Pure: no Kafka here.

Navigation:
  PartitionTracker   assignment generation, ownership, delivered-but-unfinished offsets, the eligible commit offset
  Decision           what to do with a message that just arrived (accept, ignore, rewind, ...)
  Receipt            (partition, offset, generation) recorded when a message is accepted

Rules:
  * Every assignment change (assign, revoke, lost) increments the generation. A message accepted in an older
    generation can no longer be committed, even if the partition has come back to this consumer.
  * Every offset DELIVERED in the current generation is remembered until it is completed. No offset is accepted, and
    no offset is completed, while an EARLIER delivered offset of the same partition is still unfinished: the consumer
    is sent back to the earliest one instead (review findings B2/C3). So no acknowledgement can advance past a message
    that was delivered but not processed, whatever path delivered the later one (a rewind, a stale delivery, a gap).
  * Offsets are NOT assumed to be contiguous (transactional control records and compaction leave real gaps; experiment
    X2): after the last finished offset o, a delivery of o' > o + 1 is re-read once (rewind to o + 1); if the same gap
    comes back the missing offsets do not exist, and o' is accepted. A gap is never accepted over an offset that was
    itself delivered: delivery proves existence.
  * The FIRST message of a generation defines the start (the group's committed position decides it).
  * A message at or before the last finished offset is a redelivery of finished work: ignored, never committed again.
Accepted risk (documented): an offset that was delivered and then deleted by retention before it could be processed would
keep sending the consumer back to it until the next assignment change. All calls come from the consumer's main thread.
"""
from dataclasses import dataclass
from enum import Enum


class Kind(Enum):
    ACCEPT = "accept"                 # process it
    ACCEPT_AFTER_GAP = "gap_accepted"  # process it; the skipped offsets do not exist (report offset_gap)
    NOT_OWNED = "not_owned"           # partition not assigned to us: ignore (the new owner reads it)
    ALREADY_DONE = "already_done"     # finished in this generation: ignore, do not commit again
    REWIND = "rewind"                 # seek to Decision.seek_to and do not process this message now


@dataclass(frozen=True)
class Decision:
    kind: Kind
    seek_to: int | None = None


@dataclass(frozen=True)
class Receipt:
    partition: int
    offset: int
    generation: int


class PartitionTracker:
    def __init__(self) -> None:
        self.generation = 0
        self.owned: set[int] = set()
        self._last_done: dict[int, int] = {}
        self._gap_seen: dict[int, int] = {}      # partition -> the expected offset we already rewound to once
        self._delivered: dict[int, set[int]] = {}  # partition -> offsets delivered in this generation, not yet finished
        self._accepted: dict[int, set[int]] = {}   # partition -> offsets classify() ACCEPTED in this generation, not yet finished

    # --- assignment callbacks ---------------------------------------------------------------
    def on_assign(self, partitions) -> None:
        self.generation += 1
        self.owned = set(partitions)
        self._last_done.clear()
        self._gap_seen.clear()
        self._delivered.clear()
        self._accepted.clear()

    def on_revoke(self, partitions=None) -> None:
        """Revoked or lost. `partitions=None` means everything (eager rebalancing revokes all)."""
        self.generation += 1
        gone = set(self.owned) if partitions is None else set(partitions)
        self.owned -= gone
        for p in gone:
            self._last_done.pop(p, None)
            self._gap_seen.pop(p, None)
            self._delivered.pop(p, None)
            self._accepted.pop(p, None)

    # --- messages -----------------------------------------------------------------------------
    def classify(self, partition: int, offset: int) -> Decision:
        if partition not in self.owned:
            return Decision(Kind.NOT_OWNED)
        last = self._last_done.get(partition)
        if last is not None and offset <= last:
            return Decision(Kind.ALREADY_DONE)
        delivered = self._delivered.setdefault(partition, set())
        delivered.add(offset)
        earliest = min(delivered)
        if earliest < offset:                      # an earlier delivered offset is unfinished: go back to it first
            return Decision(Kind.REWIND, seek_to=earliest)
        if last is None:                           # the first message of the generation defines the start
            return self._accept(partition, offset, Kind.ACCEPT)
        expected = last + 1
        if offset == expected:
            return self._accept(partition, offset, Kind.ACCEPT)
        if self._gap_seen.get(partition) == expected:      # the same gap again: those offsets do not exist
            return self._accept(partition, offset, Kind.ACCEPT_AFTER_GAP)
        self._gap_seen[partition] = expected
        return Decision(Kind.REWIND, seek_to=expected)

    def _accept(self, partition: int, offset: int, kind: Kind) -> Decision:
        self._accepted.setdefault(partition, set()).add(offset)
        return Decision(kind)

    def receipt(self, partition: int, offset: int) -> Receipt:
        return Receipt(partition, offset, self.generation)

    def complete(self, receipt: Receipt) -> int | None:
        """The message's disposition is durable. Returns the offset to commit (receipt.offset + 1), or None if this
        receipt is not eligible: an older generation, a partition no longer ours, an offset classify() did not ACCEPT in
        this generation (so its contiguity with the last finished offset was never established), or an EARLIER
        delivered offset still unfinished (findings B2 / C3)."""
        p = receipt.partition
        if receipt.generation != self.generation or p not in self.owned:
            return None
        last = self._last_done.get(p)
        if last is not None and receipt.offset <= last:
            return None                                       # never moves backwards, never commits twice
        delivered = self._delivered.get(p, set())
        if receipt.offset not in self._accepted.get(p, set()):
            return None                                       # classify() never accepted it: contiguity not established
        if receipt.offset not in delivered or min(delivered) < receipt.offset:
            return None                                       # would advance past a delivered-but-unprocessed offset
        self._delivered[p] = {d for d in delivered if d > receipt.offset}
        self._accepted[p] = {a for a in self._accepted.get(p, set()) if a > receipt.offset}
        self._last_done[p] = receipt.offset
        self._gap_seen.pop(p, None)
        return receipt.offset + 1
