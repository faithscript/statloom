"""core/worker/slot.py: the work slot: one attempt in flight per process (D4, W12).

Navigation:
  WorkSlot   a non-reentrant gate; try_acquire never blocks; release must match a held slot

The consumer path (a message's job) and the recovery path (reclaim-and-run) both need the slot. Whoever
holds it runs the attempt; the other declines (the consumer rewinds its message, recovery waits).
`owner` names the holder for diagnostics only.
"""
import threading


class WorkSlot:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._owner: str | None = None

    def try_acquire(self, owner: str) -> bool:
        with self._lock:
            if self._owner is not None:
                return False
            self._owner = owner
            return True

    def release(self, owner: str) -> None:
        with self._lock:
            if self._owner != owner:
                raise RuntimeError("release by a party that does not hold the slot")
            self._owner = None

    @property
    def owner(self) -> str | None:
        with self._lock:
            return self._owner

    @property
    def busy(self) -> bool:
        return self.owner is not None
