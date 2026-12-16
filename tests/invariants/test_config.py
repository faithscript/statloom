"""Component 7: central configuration, validated at startup, never leaking values.

Navigation:
  defaults and valid values
  every bad setting          names the variable, never the value
  sensitive values           DATABASE_URL and the encryption key are masked everywhere
  coupling                   core.db and core.security still read their own variables and do not import core.config
"""
import re
from pathlib import Path

import pytest
from cryptography.fernet import Fernet

from core.config import ConfigError, load_kafka_settings, load_settings

PASSWORD = "SUPERSECRETPW-123"
GOOD_URL = f"postgresql+psycopg://statloom:{PASSWORD}@db.internal:5432/statloom"
ALL_VARS = ["DATABASE_URL", "STATLOOM_SECRET_KEY", "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_JOBS_TOPIC",
            "KAFKA_JOBS_PARTITIONS", "KAFKA_REPLICATION_FACTOR", "PUBLISH_TIMEOUT_SECONDS", "KAFKA_CONSUMER_DEBUG",
            "MAX_BODY_BYTES", "LOG_LEVEL"]


@pytest.fixture
def env(monkeypatch):
    for v in ALL_VARS:
        monkeypatch.delenv(v, raising=False)
    monkeypatch.setenv("DATABASE_URL", GOOD_URL)
    monkeypatch.setenv("STATLOOM_SECRET_KEY", Fernet.generate_key().decode())
    return monkeypatch


def test_defaults_match_the_approved_layout(env):
    s = load_settings()
    assert s.kafka.topic == "statloom.jobs" and s.kafka.partitions == 6 and s.kafka.replication_factor == 1
    assert s.kafka.publish_timeout_seconds == 5.0 and s.max_body_bytes == 1024 * 1024 and s.log_level == "INFO"
    assert s.database_url == GOOD_URL


def test_valid_overrides_are_honored(env):
    env.setenv("KAFKA_BOOTSTRAP_SERVERS", "a.example:9092, b.example:9092")
    env.setenv("KAFKA_JOBS_TOPIC", "jobs.v2")
    env.setenv("KAFKA_JOBS_PARTITIONS", "12")
    env.setenv("PUBLISH_TIMEOUT_SECONDS", "2.5")
    env.setenv("MAX_BODY_BYTES", "2048")
    env.setenv("LOG_LEVEL", "debug")
    s = load_settings()
    assert s.kafka.partitions == 12 and s.kafka.publish_timeout_seconds == 2.5
    assert s.max_body_bytes == 2048 and s.log_level == "DEBUG" and s.kafka.topic == "jobs.v2"


@pytest.mark.parametrize("name,value", [
    ("DATABASE_URL", ""),
    ("DATABASE_URL", f"not-a-url-{PASSWORD}"),
    ("DATABASE_URL", f"postgresql://u:{PASSWORD}@h/db"),                    # bare driver would select psycopg2
    ("DATABASE_URL", f"mysql+pymysql://u:{PASSWORD}@h/db"),
    ("DATABASE_URL", f"postgresql+psycopg://u:{PASSWORD}@/db"),             # no host
    ("DATABASE_URL", f"postgresql+psycopg://u:{PASSWORD}@h"),               # no database
    ("KAFKA_BOOTSTRAP_SERVERS", "no-port"),
    ("KAFKA_BOOTSTRAP_SERVERS", "a:9092,"),
    ("KAFKA_JOBS_TOPIC", "bad topic!"),
    ("KAFKA_JOBS_TOPIC", ""),
    ("KAFKA_JOBS_PARTITIONS", "0"),
    ("KAFKA_JOBS_PARTITIONS", "six"),
    ("KAFKA_REPLICATION_FACTOR", "0"),
    ("PUBLISH_TIMEOUT_SECONDS", "0"),
    ("PUBLISH_TIMEOUT_SECONDS", "nan"),
    ("PUBLISH_TIMEOUT_SECONDS", "-1"),
    ("PUBLISH_TIMEOUT_SECONDS", "9999"),
    ("MAX_BODY_BYTES", "0"),
    ("MAX_BODY_BYTES", "lots"),
    ("LOG_LEVEL", "LOUD"),
    ("STATLOOM_SECRET_KEY", ""),
    ("STATLOOM_SECRET_KEY", "not-a-fernet-key-leak-canary"),
])
def test_every_bad_setting_names_the_variable_and_never_the_value(env, name, value):
    env.setenv(name, value)
    with pytest.raises(ConfigError) as ei:
        load_settings()
    text = str(ei.value)
    assert name in text
    for secret in (PASSWORD, "leak-canary", value if len(value) > 3 else "\x00"):     # short numerals occur in range text
        assert secret not in text
    assert ei.value.__cause__ is None and (ei.value.__context__ is None or ei.value.__suppress_context__)   # no chained text


def test_a_missing_database_url_and_a_missing_key_are_reported(env):
    env.delenv("DATABASE_URL")
    with pytest.raises(ConfigError, match="DATABASE_URL"):
        load_settings()
    env.setenv("DATABASE_URL", GOOD_URL)
    env.delenv("STATLOOM_SECRET_KEY")
    with pytest.raises(ConfigError, match="STATLOOM_SECRET_KEY"):
        load_settings()


def test_the_database_url_is_masked_in_repr_and_str(env):
    s = load_settings()
    for text in (repr(s), str(s), f"{s}", f"{s!r}", repr([s])):
        assert PASSWORD not in text and "db.internal" not in text
    assert "<masked>" in repr(s)


def test_the_encryption_key_never_enters_settings(env):
    key = Fernet.generate_key().decode()
    env.setenv("STATLOOM_SECRET_KEY", key)
    s = load_settings()
    assert key not in repr(s) and not any(key == str(v) for v in vars(s).values())


def test_kafka_settings_load_without_a_database_or_a_key(monkeypatch):
    for v in ALL_VARS:
        monkeypatch.delenv(v, raising=False)
    k = load_kafka_settings()
    assert k.topic == "statloom.jobs"
    assert k.consumer_debug == ""


def test_consumer_debug_accepts_known_contexts_and_names_only_the_variable_otherwise(monkeypatch):
    monkeypatch.setenv("KAFKA_CONSUMER_DEBUG", " CGRP, consumer,cgrp ")
    assert load_kafka_settings().consumer_debug == "cgrp,consumer"
    monkeypatch.setenv("KAFKA_CONSUMER_DEBUG", "cgrp,consumer,fetch")
    assert load_kafka_settings().consumer_debug == "cgrp,consumer,fetch"
    monkeypatch.setenv("KAFKA_CONSUMER_DEBUG", "cgrp,msg-sekrit")
    with pytest.raises(ConfigError) as e:
        load_kafka_settings()
    assert "KAFKA_CONSUMER_DEBUG" in str(e.value) and "sekrit" not in str(e.value)


def test_loading_settings_does_not_change_the_environment(env):
    import os
    before = dict(os.environ)
    load_settings()
    assert dict(os.environ) == before


def test_settings_are_immutable(env):
    s = load_settings()
    with pytest.raises(Exception):
        s.log_level = "DEBUG"       # frozen dataclass


def test_existing_readers_are_not_coupled_to_the_central_module():
    root = Path(__file__).resolve().parent.parent.parent / "core"
    for pkg in ("db", "security", "services", "models"):
        for f in (root / pkg).rglob("*.py"):
            assert not re.search(r"^\s*(from|import)\s+core\.config", f.read_text(), re.M), f
    assert "DATABASE_URL" in (root / "db" / "session.py").read_text()          # still reads its own default
    assert "STATLOOM_SECRET_KEY" in (root / "security" / "secrets.py").read_text()
