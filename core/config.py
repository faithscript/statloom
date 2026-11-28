"""core/config.py: the one place that reads and validates deployment settings (Component 7).

Navigation:
  ConfigError         a setting is missing or invalid; names the variable, never a value
  KafkaSettings       the Kafka-related settings (enough for topic setup, which needs no database)
  Settings            frozen, validated settings; repr masks the database URL
  load_kafka_settings read and validate only the Kafka settings
  load_settings       read the environment once and validate everything (fail at startup, not at first use)

Settings read here: DATABASE_URL (must be a postgresql+psycopg URL), KAFKA_BOOTSTRAP_SERVERS,
KAFKA_JOBS_TOPIC, KAFKA_JOBS_PARTITIONS, KAFKA_REPLICATION_FACTOR, PUBLISH_TIMEOUT_SECONDS,
MAX_BODY_BYTES, LOG_LEVEL. STATLOOM_SECRET_KEY is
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
    )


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
