"""core/config.py: the one place that reads and validates deployment settings (Component 7).

Navigation:
  ConfigError         a setting is missing or invalid; names the variable, never a value
  KafkaSettings       the Kafka-related settings (enough for topic setup, which needs no database)
  Settings            frozen, validated settings; repr masks the database URL
  load_kafka_settings read and validate only the Kafka settings
  load_settings       read the environment once and validate everything (fail at startup, not at first use)

Settings read here: DATABASE_URL (must be a postgresql+psycopg URL), KAFKA_BOOTSTRAP_SERVERS,
KAFKA_JOBS_TOPIC, KAFKA_JOBS_PARTITIONS, KAFKA_REPLICATION_FACTOR, PUBLISH_TIMEOUT_SECONDS,
KAFKA_CONSUMER_DEBUG, MAX_BODY_BYTES, LOG_LEVEL. STATLOOM_SECRET_KEY is
validated here too (through core.security.check_secret_key) but is still read by core.security, so
the existing encryption code and tests are untouched. core.db and core.security do not import this
module; this module passes explicit values (for example the database URL) to them.

Invariants: DATABASE_URL (it can embed a password) and the encryption key are sensitive: they never
appear in an error message, repr, or log line. A bad setting stops the process with a message that
names the variable only.
"""
import os
import re
from dataclasses import dataclass, field

from sqlalchemy.engine import make_url

from core.security import SecretsConfigError, check_secret_key

_TOPIC = re.compile(r"[A-Za-z0-9._-]{1,200}\Z")
_HOSTPORT = re.compile(r"[A-Za-z0-9._-]+:[0-9]{1,5}\Z")
_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
# librdkafka debug contexts the worker's consumer may enable (diagnostics only; none of them logs message payloads)
_CONSUMER_DEBUG = {"cgrp", "consumer", "broker", "topic"}
_DRIVER = "postgresql+psycopg"      # the driver the project installs; a bare postgresql:// would select psycopg2


class ConfigError(Exception):
    """A setting is missing or invalid. The message names the variable, never its value."""


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str = "127.0.0.1:9094"
    topic: str = "statloom.jobs"
    partitions: int = 6
    replication_factor: int = 1
    publish_timeout_seconds: float = 5.0
    consumer_debug: str = ""          # librdkafka `debug` contexts for the worker's consumer; empty = off


@dataclass(frozen=True)
class Settings:
    database_url: str = field(repr=False)
    kafka: KafkaSettings = field(default_factory=KafkaSettings)
    max_body_bytes: int = 1024 * 1024
    log_level: str = "INFO"

    def __repr__(self) -> str:
        return (f"Settings(database_url=<masked>, kafka={self.kafka!r}, "
                f"max_body_bytes={self.max_body_bytes}, log_level={self.log_level!r})")

    __str__ = __repr__


def _number(name: str, raw: str, cast, low, high):
    try:
        value = cast(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number") from None
    if not (low <= value <= high) or value != value:      # value != value rejects NaN
        raise ConfigError(f"{name} must be between {low} and {high}")
    return value


def load_kafka_settings() -> KafkaSettings:
    env = os.environ
    servers = env.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9094").strip()
    if not servers or not all(_HOSTPORT.match(s.strip()) for s in servers.split(",")):
        raise ConfigError("KAFKA_BOOTSTRAP_SERVERS must be a comma-separated list of host:port")
    topic = env.get("KAFKA_JOBS_TOPIC", "statloom.jobs").strip()
    if not _TOPIC.match(topic):
        raise ConfigError("KAFKA_JOBS_TOPIC may contain only letters, digits, '.', '_' and '-'")
    return KafkaSettings(
        bootstrap_servers=servers,
        topic=topic,
        partitions=_number("KAFKA_JOBS_PARTITIONS", env.get("KAFKA_JOBS_PARTITIONS", "6"), int, 1, 1000),
        replication_factor=_number("KAFKA_REPLICATION_FACTOR", env.get("KAFKA_REPLICATION_FACTOR", "1"), int, 1, 10),
        publish_timeout_seconds=_number("PUBLISH_TIMEOUT_SECONDS", env.get("PUBLISH_TIMEOUT_SECONDS", "5"), float, 0.1, 60.0),
        consumer_debug=_consumer_debug(env.get("KAFKA_CONSUMER_DEBUG", "")),
    )


def _consumer_debug(raw: str) -> str:
    contexts = [c.strip().lower() for c in raw.split(",") if c.strip()]
    if any(c not in _CONSUMER_DEBUG for c in contexts):
        raise ConfigError("KAFKA_CONSUMER_DEBUG must be a comma-separated subset of " + ", ".join(sorted(_CONSUMER_DEBUG)))
    return ",".join(dict.fromkeys(contexts))


def load_settings() -> Settings:
    env = os.environ
    url = env.get("DATABASE_URL", "").strip()
    if not url:
        raise ConfigError("DATABASE_URL is not set")
    try:
        parsed = make_url(url)
    except Exception:  # noqa: BLE001  the parser's message can contain the URL; never echo it
        raise ConfigError("DATABASE_URL is not a valid database URL") from None
    if parsed.drivername != _DRIVER or not parsed.host or not parsed.database:
        raise ConfigError("DATABASE_URL must be a postgresql+psycopg URL with a host and a database name")
    level = env.get("LOG_LEVEL", "INFO").strip().upper()
    if level not in _LEVELS:
        raise ConfigError("LOG_LEVEL must be one of " + ", ".join(sorted(_LEVELS)))
    settings = Settings(
        database_url=url,
        kafka=load_kafka_settings(),
        max_body_bytes=_number("MAX_BODY_BYTES", env.get("MAX_BODY_BYTES", str(1024 * 1024)), int, 1, 64 * 1024 * 1024),
        log_level=level,
    )
    try:
        check_secret_key()
    except SecretsConfigError as e:
        raise ConfigError(str(e)) from None     # that message names the variable, never the key
    return settings


# --- Component 6: the worker -------------------------------------------------------------------
@dataclass(frozen=True)
class WorkerSettings:
    """Worker timing and capacity. Every default is an initial estimate, not a measured optimum."""
    lease_seconds: float = 60.0
    heartbeat_seconds: float = 15.0
    pg_connect_timeout_seconds: float = 5.0
    pg_statement_timeout_seconds: float = 5.0          # heartbeat, probe, recovery reads
    pg_outcome_statement_timeout_seconds: float = 10.0  # claim, outcome, reconcile writes
    recovery_interval_seconds: float = 15.0
    recovery_batch: int = 10
    recovery_cycle_budget_seconds: float = 20.0
    dispatch_interval_seconds: float = 10.0
    dispatch_batch: int = 50
    dispatch_cycle_budget_seconds: float = 15.0
    first_announce_grace_seconds: float = 30.0
    republish_after_seconds: float = 60.0
    republish_cap_seconds: float = 900.0
    retry_base_seconds: float = 10.0
    retry_cap_seconds: float = 300.0
    commit_budget_seconds: float = 10.0
    reconcile_budget_seconds: float = 60.0
    shutdown_grace_seconds: float = 30.0
    release_budget_seconds: float = 15.0
    cleanup_budget_seconds: float = 10.0
    job_max_runtime_seconds: float = 3600.0
    liveness_stall_seconds: float = 120.0
    readiness_check_seconds: float = 10.0
    health_port: int = 8081
    query_timeout_seconds: float = 30.0
    max_rows: int = 100_000

    @property
    def hard_exit_after_seconds(self) -> float:
        """Shutdown begins; if the process is still alive this long after, it is ended (exit code 3)."""
        return self.shutdown_grace_seconds + self.release_budget_seconds + self.cleanup_budget_seconds

    def loop_bounds(self, publish_timeout_seconds: float) -> dict[str, float]:
        """The longest interval between two stamps of each loop's liveness beacon, derived from the timeouts.

        Every loop stamps its beacon before each database operation, around each back-off sleep (also inside
        reconciliation loops) and in 1 s slices while idle, so a bound is ONE operation plus ONE back-off sleep, never a
        whole reconciliation budget or an idle interval (review finding A3; the previous formula ignored reconciliation
        and the idle wait). A transaction here has at most two statements (claim: UPDATE + read back; a reclaim at the
        cap: two UPDATEs; an announcement: pick + mark), each bounded by the statement timeout."""
        tx2 = self.pg_connect_timeout_seconds + 2 * self.pg_outcome_statement_timeout_seconds
        read = self.pg_connect_timeout_seconds + self.pg_statement_timeout_seconds
        nap = RECONCILE_BACKOFF_CAP_SECONDS
        return {
            "main": 1.0 + tx2 + nap,                         # one poll, one transaction, one back-off sleep
            "keeper": self.heartbeat_seconds + read,         # one interval, one single-statement heartbeat
            "dispatch": tx2 + publish_timeout_seconds,       # one pick-and-mark, one bounded publish
            "recovery": tx2 + nap,
            "probe": 2 * read + 1.0 + publish_timeout_seconds,   # + the jobs-topic metadata request (Phase B, A4)
        }


RECONCILE_BACKOFF_CAP_SECONDS = 5.0     # must equal core.worker.reconcile.BACKOFF_CAP_SECONDS (a test checks)


_WORKER_ENV = {   # field -> (variable, cast, low, high)
    "lease_seconds": ("WORKER_LEASE_SECONDS", float, 3.0, 3600.0),
    "heartbeat_seconds": ("WORKER_HEARTBEAT_SECONDS", float, 0.5, 1200.0),
    "pg_connect_timeout_seconds": ("WORKER_PG_CONNECT_TIMEOUT_SECONDS", float, 0.5, 60.0),
    "pg_statement_timeout_seconds": ("WORKER_PG_STATEMENT_TIMEOUT_SECONDS", float, 0.5, 60.0),
    "pg_outcome_statement_timeout_seconds": ("WORKER_PG_OUTCOME_STATEMENT_TIMEOUT_SECONDS", float, 0.5, 120.0),
    "recovery_interval_seconds": ("WORKER_RECOVERY_INTERVAL_SECONDS", float, 0.1, 3600.0),
    "recovery_batch": ("WORKER_RECOVERY_BATCH", int, 1, 1000),
    "recovery_cycle_budget_seconds": ("WORKER_RECOVERY_CYCLE_BUDGET_SECONDS", float, 1.0, 600.0),
    "dispatch_interval_seconds": ("WORKER_DISPATCH_INTERVAL_SECONDS", float, 0.1, 3600.0),
    "dispatch_batch": ("WORKER_DISPATCH_BATCH", int, 1, 10_000),
    "dispatch_cycle_budget_seconds": ("WORKER_DISPATCH_CYCLE_BUDGET_SECONDS", float, 1.0, 600.0),
    "first_announce_grace_seconds": ("WORKER_FIRST_ANNOUNCE_GRACE_SECONDS", float, 0.0, 3600.0),
    "republish_after_seconds": ("WORKER_REPUBLISH_AFTER_SECONDS", float, 0.0, 86_400.0),
    "republish_cap_seconds": ("WORKER_REPUBLISH_CAP_SECONDS", float, 0.0, 86_400.0),
    "retry_base_seconds": ("WORKER_RETRY_BASE_SECONDS", float, 0.001, 3600.0),
    "retry_cap_seconds": ("WORKER_RETRY_CAP_SECONDS", float, 0.001, 3600.0),
    "commit_budget_seconds": ("WORKER_COMMIT_BUDGET_SECONDS", float, 0.5, 120.0),
    "reconcile_budget_seconds": ("WORKER_RECONCILE_BUDGET_SECONDS", float, 0.5, 3600.0),
    "shutdown_grace_seconds": ("WORKER_SHUTDOWN_GRACE_SECONDS", float, 0.0, 3600.0),
    "release_budget_seconds": ("WORKER_RELEASE_BUDGET_SECONDS", float, 0.5, 300.0),
    "cleanup_budget_seconds": ("WORKER_CLEANUP_BUDGET_SECONDS", float, 0.5, 300.0),
    "job_max_runtime_seconds": ("WORKER_JOB_MAX_RUNTIME_SECONDS", float, 1.0, 604_800.0),
    "liveness_stall_seconds": ("WORKER_LIVENESS_STALL_SECONDS", float, 1.0, 3600.0),
    "readiness_check_seconds": ("WORKER_READINESS_CHECK_SECONDS", float, 0.1, 600.0),
    "health_port": ("WORKER_HEALTH_PORT", int, 1, 65535),
    "query_timeout_seconds": ("WORKER_QUERY_TIMEOUT_SECONDS", float, 0.1, 3600.0),
    "max_rows": ("WORKER_MAX_ROWS", int, 1, 10_000_000),
}


def validate_worker_settings(w: WorkerSettings, publish_timeout_seconds: float = 5.0) -> WorkerSettings:
    """The arithmetic that must hold for the worker's guarantees. Messages name settings, never values."""
    if w.heartbeat_seconds > w.lease_seconds / 3:
        raise ConfigError("WORKER_HEARTBEAT_SECONDS must be at most one third of WORKER_LEASE_SECONDS")
    if w.pg_connect_timeout_seconds + w.pg_statement_timeout_seconds >= w.heartbeat_seconds:
        raise ConfigError("WORKER_PG_CONNECT_TIMEOUT_SECONDS plus WORKER_PG_STATEMENT_TIMEOUT_SECONDS must be "
                          "less than WORKER_HEARTBEAT_SECONDS (a heartbeat must finish before the next is due)")
    if not 0 < w.retry_base_seconds <= w.retry_cap_seconds <= 3600:
        raise ConfigError("WORKER_RETRY_BASE_SECONDS must be positive and at most WORKER_RETRY_CAP_SECONDS, "
                          "which must be at most 3600")
    if w.republish_after_seconds > w.republish_cap_seconds:
        raise ConfigError("WORKER_REPUBLISH_AFTER_SECONDS must be at most WORKER_REPUBLISH_CAP_SECONDS")
    worst = max(w.loop_bounds(publish_timeout_seconds).values())
    if w.liveness_stall_seconds < 2 * worst:
        raise ConfigError("WORKER_LIVENESS_STALL_SECONDS must be at least twice the longest loop iteration "
                          "implied by the timeouts and budgets")
    if w.job_max_runtime_seconds < w.lease_seconds:
        raise ConfigError("WORKER_JOB_MAX_RUNTIME_SECONDS must be at least WORKER_LEASE_SECONDS")
    if w.dispatch_cycle_budget_seconds < publish_timeout_seconds:
        raise ConfigError("WORKER_DISPATCH_CYCLE_BUDGET_SECONDS must be at least PUBLISH_TIMEOUT_SECONDS")
    return w


def load_worker_settings(publish_timeout_seconds: float | None = None) -> WorkerSettings:
    env = os.environ
    defaults = WorkerSettings()
    kwargs = {}
    for fld, (var, cast, low, high) in _WORKER_ENV.items():
        raw = env.get(var)
        kwargs[fld] = getattr(defaults, fld) if raw is None else _number(var, raw.strip(), cast, low, high)
    if "WORKER_RECONCILE_BUDGET_SECONDS" not in env:
        kwargs["reconcile_budget_seconds"] = kwargs["lease_seconds"]       # documented default: the lease
    if publish_timeout_seconds is None:
        publish_timeout_seconds = load_kafka_settings().publish_timeout_seconds
    return validate_worker_settings(WorkerSettings(**kwargs), publish_timeout_seconds)
