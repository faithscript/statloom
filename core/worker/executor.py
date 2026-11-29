"""core/worker/executor.py: the executor thread: runs ONE attempt at a time (D4, W32).

Navigation:
  AttemptExecutor.submit    queue an attempt with a completion callback; the caller already holds the work slot
  AttemptExecutor.join      wait for the thread (used by shutdown, bounded by the caller)
  AttemptExecutor.running   is an attempt in progress?

Python cannot kill a running thread, so nothing here pretends to: shutdown waits, releases through the AttemptGuard, and
as a last resort ends the PROCESS (runtime.py). The executor never disposes anything it uses: the attempt owns its
sessions, connector and decrypted secret for its duration (pipeline.run_attempt), and shutdown must not close them under
it. `on_done(result_or_exception)` is called on this thread when the attempt ends, whatever happened; an exception from
run_attempt is passed to it instead of being raised, so the thread survives and the slot is always released by the caller.
"""
import logging
import queue
import threading
import time
from typing import Callable

from core.worker.pipeline import Attempt, AttemptResult, PipelineDeps, run_attempt

log = logging.getLogger("statloom.worker.executor")


class ExecutorStopped(RuntimeError):
    """submit() after stop(): the attempt would never run (finding A4). The caller must hand the job back instead."""


class AttemptExecutor:
    def __init__(self, deps: PipelineDeps, name: str = "executor", on_start=None, on_end=None) -> None:
        self._deps = deps
        self._on_start, self._on_end = on_start, on_end
        self.current: Attempt | None = None                 # the attempt in progress (the shutdown path releases through its guard)
        self.current_started_at: float | None = None        # monotonic (liveness: a job past job_max_runtime)
        self._q: "queue.Queue[tuple[Attempt, Callable] | None]" = queue.Queue()
        self._stopped = False
        self._submit_lock = threading.Lock()
        self._running = threading.Event()
        self._thread = threading.Thread(target=self._loop, name=name, daemon=True)
        self._thread.start()

    @property
    def running(self) -> bool:
        return self._running.is_set()

    @property
    def alive(self) -> bool:
        return self._thread.is_alive()

    def submit(self, attempt: Attempt, on_done: Callable[[AttemptResult | BaseException], None]) -> None:
        with self._submit_lock:
            if self._stopped:
                raise ExecutorStopped()
            self._q.put((attempt, on_done))

    def _loop(self) -> None:
        while True:
            item = self._q.get()
            if item is None:
                return
            attempt, on_done = item
            self._running.set()
            self.current, self.current_started_at = attempt, time.monotonic()
            if self._on_start:
                self._on_start()
            try:
                outcome: AttemptResult | BaseException = run_attempt(attempt, self._deps)
            except BaseException as e:  # noqa: BLE001  never let the thread die with the slot held
                outcome = e
            finally:
                self.current, self.current_started_at = None, None
                self._running.clear()
                if self._on_end:
                    self._on_end()
            try:
                on_done(outcome)
            except Exception as e:  # noqa: BLE001
                log.error("completion_callback_failed", extra={"reason": type(e).__name__.lower()[:60]})

    def stop(self) -> None:
        """Ask the thread to exit after the current attempt (it never interrupts one). Later submits raise."""
        with self._submit_lock:
            self._stopped = True
            self._q.put(None)

    def join(self, timeout: float) -> bool:
        self._thread.join(timeout)
        return not self._thread.is_alive()
