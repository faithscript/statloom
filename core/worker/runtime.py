"""core/worker/runtime.py: assemble the worker, run its threads, and shut it down (D2, D10, D12; W22, W23, W32).

Navigation:
  GuardedFactory   a session factory that raises ShuttingDown once shutdown has begun (the executor then fails fast)
  make_engine      a small Postgres engine with explicit timeouts and keepalives, one per role
  Worker           run() -> exit code; request_shutdown() is the first-signal path

Threads: the CALLER's thread runs the consumer loop (every Kafka consumer call); the executor runs attempts; each attempt
has a lease keeper; the dispatch loop (Postgres + Kafka), the recovery loop (Postgres only), the probe loop, the health
server and the hard-exit watchdog each have their own thread. Engines are per role so a busy executor cannot starve a
heartbeat of a connection. Every loop stamps its liveness beacon around each operation and in 1 s slices while idle.

Shutdown is a ladder with ONE deadline measured from the moment shutdown was REQUESTED (finding A3): the signal handler
only records the time and sets an event (no blocking work), and the watchdog, armed when the worker starts, enforces
`requested_at + grace + release + cleanup` even if the main thread is still blocked in an operation.
  1 stop taking work    the consumer drains (polls, paused); recovery and the dispatcher refuse new work at once; a recovery
                        reclaim already in flight is quiesced and handed back, never stranded (finding A4)
  2 cooperative drain   the in-flight attempt may finish until requested_at + shutdown_grace
  3 fenced release      if it has not: win the AttemptGuard and write fail(worker_shutdown) + requeue(0), fenced; if the
                        executor began its own outcome first, wait for it instead
  4 bounded cleanup     stop loops, close the publisher, flush commits, leave the group: every step shares ONE cleanup
                        deadline (finding A6); a blocking close runs in a helper thread and is abandoned at the deadline
  5 forced exit         the watchdog calls os._exit(3) at the hard deadline, logging the stage it was stuck in (e.g.
                        executor_did_not_return); a SECOND signal calls os._exit(2) at once
Exit codes: 0 clean, 1 startup/configuration or a fatal client error, 2 second signal, 3 forced.
Nothing is disposed while something may still use it: engines are disposed only after the executor THREAD has exited
and every loop thread, every abandoned cleanup helper and every lease keeper thread has ended. A keeper's stop() joins
for at most 5 s while one heartbeat can block for connect + statement timeout, so a keeper can outlive its attempt; it
stays tracked until it has actually ended (only ended threads are forgotten). If anything tracked is still alive at
the end of the ladder, disposal is skipped and the pools are left to process exit (shutdown stays bounded). A
GuardedFactory makes the executor's next database access fail fast; the guard refuses its writes after a release; a
submit to a stopped executor is refused and the job is handed back instead.
A native extension holding the GIL beyond the deadline stops every Python thread, the signal handler and the watchdog
included: only the orchestrator's SIGKILL ends it (not guaranteed against; not tested).
"""
import logging
import os
import random
import signal
import sys
import threading
import time

from confluent_kafka.admin import AdminClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from core.api.kafka_publisher import KafkaJobPublisher
from core.logging import KAFKA_LIB_LOGGER
from core.connectors import create_connector
from core.worker.consumer import CONSUMER_GROUP, JobConsumer
from core.worker.dispatcher import Dispatcher
from core.worker.evidence import Beacons, EvidenceBoard
from core.worker.executor import AttemptExecutor, ExecutorStopped
from core.worker.health import HealthState, probe_postgres, probe_topic, serve, topic_admin_config
from core.worker.ids import new_worker_id
from core.worker.outcomes import write_release
from core.worker.pipeline import PipelineDeps, StepHooks
from core.worker.reconcile import ShuttingDown, observe_job, run_outcome
from core.worker.recovery import Recovery
from core.worker.slot import WorkSlot

log = logging.getLogger("statloom.worker")


class GuardedFactory:
    def __init__(self, factory) -> None:
        self._factory = factory
        self._down = threading.Event()

    def __call__(self):
        if self._down.is_set():
            raise ShuttingDown()
        return self._factory()

    def shutdown(self) -> None:
        self._down.set()


def make_engine(url: str, s, *, pool_size: int, application_name: str, statement_timeout: float):
    args = {"options": f"-c timezone=UTC -c statement_timeout={int(statement_timeout * 1000)}",
            "connect_timeout": max(1, int(s.pg_connect_timeout_seconds + 0.999)), "application_name": application_name,
            "keepalives": 1, "keepalives_idle": 10, "keepalives_interval": 5, "keepalives_count": 3}
    if sys.platform.startswith("linux"):
        args["tcp_user_timeout"] = int((s.pg_connect_timeout_seconds + statement_timeout) * 1000)   # not available on macOS
    return create_engine(url, connect_args=args, pool_size=pool_size, max_overflow=0, pool_pre_ping=True,
                         pool_timeout=s.pg_connect_timeout_seconds)


class Worker:
    def __init__(self, *, database_url: str, kafka, settings, group_id: str = CONSUMER_GROUP, hooks: StepHooks | None = None,
                 connector_factory=create_connector, enable_dispatcher: bool = True, enable_recovery: bool = True,
                 worker_id: str | None = None, install_signals: bool = True, health_host: str = "0.0.0.0",
                 exit_fn=os._exit, publisher=None) -> None:
        self.s, self.kafka, self.group_id = settings, kafka, group_id
        self.worker = worker_id or new_worker_id()
        self._install_signals, self._exit = install_signals, exit_fn
        self.health_host = health_host
        self.shutdown_event = threading.Event()        # first signal (or request_shutdown): stop taking work
        self.bg_stop = threading.Event()               # end the loop threads (set during cleanup)
        self._cleanup_done = threading.Event()
        self._shutdown_requested_at: float | None = None
        self._stage = "running"
        self._signals_seen = 0
        self._threads: list[threading.Thread] = []
        self._helpers: list[threading.Thread] = []
        self._keepers: list[threading.Thread] = []    # lease keeper threads, kept until each has actually ended
        self._keepers_lock = threading.Lock()
        self._clock = time.monotonic
        self.exit_code: int | None = None
        s = settings
        self.engines = {
            "main": make_engine(database_url, s, pool_size=3, application_name="statloom-worker-main", statement_timeout=s.pg_outcome_statement_timeout_seconds),
            "recovery": make_engine(database_url, s, pool_size=2, application_name="statloom-worker-recovery", statement_timeout=s.pg_outcome_statement_timeout_seconds),
            "dispatch": make_engine(database_url, s, pool_size=1, application_name="statloom-worker-dispatch", statement_timeout=s.pg_outcome_statement_timeout_seconds),
            "keeper": make_engine(database_url, s, pool_size=1, application_name="statloom-worker-keeper", statement_timeout=s.pg_statement_timeout_seconds),
            "probe": make_engine(database_url, s, pool_size=1, application_name="statloom-worker-probe", statement_timeout=s.pg_statement_timeout_seconds),
        }
        mk = lambda name: sessionmaker(self.engines[name], expire_on_commit=False, autoflush=False)   # noqa: E731
        self.main_f, self.recovery_f = GuardedFactory(mk("main")), GuardedFactory(mk("recovery"))
        self.dispatch_f, self.keeper_f = GuardedFactory(mk("dispatch")), GuardedFactory(mk("keeper"))
        self.release_f = mk("main")                    # NOT guarded: the shutdown release must be able to write
        self.beacons, self.evidence, self.slot = Beacons(), EvidenceBoard(), WorkSlot()
        for name in ("main", "dispatch", "recovery", "probe", "keeper"):
            self.beacons.register(name, s.liveness_stall_seconds)
        self.beacons.suspend("keeper")
        deps = PipelineDeps(factory=self.main_f, keeper_factory=self.keeper_f, settings=s, hooks=hooks or StepHooks(),
                            connector_factory=connector_factory, stop_event=self.shutdown_event, start_keeper=True,
                            beacon=lambda: self.beacons.stamp("keeper"), track_thread=self._track_keeper)
        self.executor = AttemptExecutor(deps, on_start=lambda: self.beacons.resume("keeper"),
                                        on_end=lambda: self.beacons.suspend("keeper"))
        self.consumer = JobConsumer(bootstrap_servers=kafka.bootstrap_servers, topic=kafka.topic, group_id=group_id, settings=s,
                                    factory=self.main_f, slot=self.slot, executor=self.executor, worker=self.worker,
                                    evidence=self.evidence, beacon=lambda: self.beacons.stamp("main"),
                                    stop_event=self.shutdown_event, poll_timeout=1.0,
                                    extra_config=_consumer_debug_config(kafka.consumer_debug))
        self.publisher = publisher
        self.dispatcher = self.recovery = None
        if enable_dispatcher:
            self.publisher = self.publisher or KafkaJobPublisher(kafka.bootstrap_servers, kafka.topic, kafka.publish_timeout_seconds)
            self.dispatcher = Dispatcher(self.dispatch_f, self.publisher, s, beacon=lambda: self.beacons.stamp("dispatch"),
                                         stop_event=self.shutdown_event)
        if enable_recovery:
            self.recovery = Recovery(self.recovery_f, self.slot, s, self.worker, self._recovery_runner,
                                     beacon=lambda: self.beacons.stamp("recovery"), stop_event=self.shutdown_event,
                                     release=self._release_attempt)
        # Readiness also needs the jobs topic to exist (Phase B, A4): a fresh metadata request from the probe thread,
        # through a client used by nothing else, that must never ask the broker to auto-create the topic.
        self.topic_admin = AdminClient(topic_admin_config(kafka.bootstrap_servers, logging.getLogger(KAFKA_LIB_LOGGER)))
        self.health = HealthState(s, self.beacons, self.evidence,
                                  started=lambda: self.consumer.state.value != "starting",
                                  draining=self.shutdown_event.is_set, fatal=lambda: self.consumer.fatal,
                                  attempt_started_at=lambda: self.executor.current_started_at,
                                  attempt_lease_ok=self._lease_ok, require_topic=True)
        self._health_server = None
        self._last_ready: tuple[bool, str] | None = None

    # --- helpers ------------------------------------------------------------------------------------------------
    def _track_keeper(self, thread: threading.Thread | None) -> None:
        """Called on the executor thread when an attempt starts its keeper. Forgets only keepers that have ended."""
        if thread is None:
            return
        with self._keepers_lock:
            self._keepers = [k for k in self._keepers if k.is_alive()]
            self._keepers.append(thread)

    def _live_keepers(self) -> list[threading.Thread]:
        with self._keepers_lock:
            return [k for k in self._keepers if k.is_alive()]

    def _recovery_runner(self, attempt, release) -> None:
        try:
            self.executor.submit(attempt, lambda outcome: release())
        except ExecutorStopped:                              # never strand a reclaimed job: hand it back
            self._release_attempt(attempt)
            release()

    def _release_attempt(self, att) -> None:
        """Fenced fail(worker_shutdown) + requeue(0) for an attempt this worker will not run (unguarded factory)."""
        try:
            res = run_outcome(lambda: write_release(self.release_f, att.job_id, self.worker, att.attempt, "worker_shutdown"),
                              lambda: observe_job(self.release_f, att.job_id), self.worker, att.attempt,
                              budget_seconds=self.s.release_budget_seconds)
            log.info("shutdown_release", extra={"job_id": str(att.job_id), "worker": self.worker, "attempt": att.attempt,
                                                "outcome": res.kind.value})
        except Exception as e:  # noqa: BLE001
            log.error("shutdown_release_failed", extra={"reason": type(e).__name__.lower()[:60]})

    def _lease_ok(self) -> bool:
        att = self.executor.current
        k = att.keeper if att is not None else None
        return k is None or not k.state.is_lost

    @property
    def health_port(self) -> int | None:
        return None if self._health_server is None else self._health_server.server_address[1]

    # --- signals -----------------------------------------------------------------------------------------------
    def _mark_shutdown(self) -> None:
        """Record WHEN shutdown was requested and tell every loop. Safe in a signal handler: no blocking, no I/O."""
        if self._shutdown_requested_at is None:
            self._shutdown_requested_at = time.monotonic()
        self.shutdown_event.set()

    def request_shutdown(self) -> None:
        self._mark_shutdown()

    def _on_signal(self, signum, frame) -> None:
        self._signals_seen += 1
        if self._signals_seen >= 2:
            self._exit(2)                                    # a second signal: stop at once, no release
            return
        self._mark_shutdown()

    # --- loops ------------------------------------------------------------------------------------------------
    def _loop(self, name: str, once, delay) -> None:
        while not self.bg_stop.is_set():
            self.beacons.stamp(name)
            try:
                once()
            except Exception as e:  # noqa: BLE001  a loop never dies; it logs the type and tries again
                log.error("loop_error", extra={"reason": type(e).__name__.lower()[:60], "outcome": name})
            self.beacons.stamp(name)
            end = self._clock() + delay()
            while True:                                      # idle in 1 s slices, stamping: idle is alive
                left = end - self._clock()
                if left <= 0:
                    break
                if self.bg_stop.wait(min(1.0, left)):
                    return
                self.beacons.stamp(name)

    def _start_loop(self, name, once, delay) -> None:
        t = threading.Thread(target=self._loop, args=(name, once, delay), name=name, daemon=True)
        t.start()
        self._threads.append(t)

    def _probe_once(self) -> None:
        probe_postgres(self.engines["probe"], self.evidence)
        self.beacons.stamp("probe")
        probe_topic(self.topic_admin, self.kafka.topic, self.kafka.publish_timeout_seconds, self.evidence)

    def _log_readiness(self) -> None:
        now = (self.health.readiness(), self.health.reason())
        if now != self._last_ready:
            self._last_ready = now
            log.info("readiness_changed", extra={"reason": now[1], "outcome": "ready" if now[0] else "not_ready"})

    # --- run ------------------------------------------------------------------------------------------------------
    def run(self) -> int:
        threading.Thread(target=self._watchdog, name="hard-exit", daemon=True).start()   # armed from the start
        if self._install_signals:
            signal.signal(signal.SIGTERM, self._on_signal)
            signal.signal(signal.SIGINT, self._on_signal)
        self._health_server, _ = serve(self.health, self.s.health_port, self._health_host)
        self._start_loop("probe", self._probe_once, lambda: self.s.readiness_check_seconds)
        if self.dispatcher:
            self._start_loop("dispatch", self.dispatcher.run_once, self.dispatcher.next_delay)
        if self.recovery:
            self._start_loop("recovery", self.recovery.run_once, self.recovery.next_delay)
        # startup: an absent Postgres (or a schema behind the code) leaves a LIVE, not-ready worker retrying with back-off
        delay = 1.0
        while not self.shutdown_event.is_set():
            self.beacons.stamp("main")
            if probe_postgres(self.engines["probe"], self.evidence):
                break
            self.shutdown_event.wait(delay * (0.8 + 0.4 * random.random()))
            delay = min(30.0, delay * 2)
        if not self.shutdown_event.is_set():
            self.consumer.start()
            log.info("worker_started", extra={"worker": self.worker})
            while not self.shutdown_event.is_set() and not self.consumer.fatal:
                self.consumer.step(1.0)
                self._log_readiness()
        return self._shutdown()

    @property
    def _health_host(self) -> str:
        return getattr(self, "health_host", "0.0.0.0")

    # --- the shutdown ladder ---------------------------------------------------------------------------------------------
    def _left(self, deadline: float) -> float:
        return max(0.0, deadline - self._clock())

    def _bounded(self, fn, deadline: float, stage: str) -> None:
        """Run a blocking cleanup call in a helper thread; abandon it (still running) at the shared deadline."""
        t = threading.Thread(target=fn, name=f"cleanup-{stage}", daemon=True)
        t.start()
        t.join(self._left(deadline))
        if t.is_alive():
            self._helpers.append(t)
            log.warning("cleanup_step_timed_out", extra={"reason": stage})

    def _shutdown(self) -> int:
        s = self.s
        fatal = self.consumer.fatal
        self._mark_shutdown()                                # (a fatal client error ends the loop without a signal)
        t0 = self._shutdown_requested_at
        grace_end = t0 + s.shutdown_grace_seconds
        release_end = grace_end + s.release_budget_seconds
        hard = t0 + s.hard_exit_after_seconds
        cleanup_end = hard - 1.0                             # the last second is for the health server and the exit
        log.info("shutdown_begin", extra={"worker": self.worker, "outcome": "fatal" if fatal else "signal"})
        started = self.consumer.state.value != "starting"
        if started:
            self.consumer.begin_drain()
        # 1. recovery refuses new work (shutdown_event); a reclaim already in flight finishes and is handed back
        if self.recovery is not None:
            self._stage = "quiesce_recovery"
            if not self.recovery.quiesce(self._left(release_end)):
                log.warning("cleanup_step_timed_out", extra={"reason": "quiesce_recovery"})
        # 2. cooperative drain: keep polling (paused) so the group is not abandoned; completions are acknowledged here
        self._stage = "drain"
        while started and not fatal and (self.executor.running or self.slot.busy) and self._clock() < grace_end:
            self.consumer.step(0.2)
        # 3. fenced release (or wait for an outcome the executor already began)
        self._stage = "release"
        att = self.executor.current
        if self.executor.running and att is not None:
            if att.guard.begin_outcome("release"):
                try:
                    self._release_attempt(att)
                finally:
                    att.guard.finish()
            else:
                att.guard.wait_done(self._left(release_end))
        for f in (self.main_f, self.recovery_f, self.dispatch_f, self.keeper_f):
            f.shutdown()                                     # the executor's next database access now fails fast
        # 4. bounded cleanup: ONE shared deadline
        self._stage = "stop_loops"
        self.bg_stop.set()
        for t in self._threads:
            t.join(min(2.0, self._left(cleanup_end)))
        if self.publisher is not None:
            self._stage = "close_publisher"
            self._bounded(lambda: self.publisher.close(min(5.0, self._left(cleanup_end))), cleanup_end, "close_publisher")
        if started:
            self._stage = "flush_commits"
            try:
                self.consumer.flush_commits(min(s.commit_budget_seconds, self._left(cleanup_end)))
            except Exception as e:  # noqa: BLE001
                log.error("cleanup_error", extra={"reason": type(e).__name__.lower()[:60]})
            self._stage = "close_consumer"
            self._bounded(self.consumer.close, cleanup_end, "close_consumer")
        if self._health_server is not None:
            self._stage = "stop_health"
            self._bounded(self._health_server.shutdown, hard - 0.5, "stop_health")
        # the executor: wait for it up to the hard deadline; do not dispose anything under it
        self._stage = "wait_executor"
        while self.executor.running and self._clock() < hard - 0.5:
            time.sleep(0.05)
        if self.executor.running:
            return self._force()
        self.executor.stop()
        self.executor.join(min(1.0, self._left(hard - 0.5)))   # no attempt (hence no new keeper) can start after this
        still = [t.name for t in self._threads + self._helpers + self._live_keepers() if t.is_alive()]
        if still or self.executor.alive:
            log.warning("dispose_skipped", extra={"reason": "background_threads_alive"})   # leave the pools to process exit
        else:
            for e in self.engines.values():
                e.dispose()
        self._stage = "done"
        self._cleanup_done.set()
        log.info("shutdown_complete", extra={"worker": self.worker, "outcome": "clean"})
        self.exit_code = 1 if fatal else 0
        return self.exit_code

    def _force(self) -> int:
        reason = "executor_did_not_return" if self.executor.running else f"deadline_in_{self._stage}"
        log.error("shutdown_forced", extra={"worker": self.worker, "outcome": "forced", "reason": reason[:60]})
        self._flush()
        self.exit_code = 3
        self._exit(3)                                        # ends the process: the only way to end a thread that will not return
        return 3

    def _watchdog(self) -> None:
        self.shutdown_event.wait()
        while self._shutdown_requested_at is None:           # set just before the event; tiny window
            time.sleep(0.01)
        left = self._shutdown_requested_at + self.s.hard_exit_after_seconds - self._clock()
        if not self._cleanup_done.wait(max(0.0, left)):
            self._force()

    @staticmethod
    def _flush() -> None:
        for h in logging.getLogger().handlers:
            try:
                h.flush()
            except Exception:  # noqa: BLE001
                pass


def _consumer_debug_config(contexts: str) -> dict:
    """KAFKA_CONSUMER_DEBUG: librdkafka's debug output for the consumer only (it arrives at DEBUG on the library's
    logger, which is lowered to DEBUG so LOG_LEVEL does not drop it). Empty: nothing changes."""
    if not contexts:
        return {}
    logging.getLogger(KAFKA_LIB_LOGGER).setLevel(logging.DEBUG)
    return {"debug": contexts, "log_level": 7}
