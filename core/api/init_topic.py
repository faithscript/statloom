"""core/api/init_topic.py: topic setup step (`python -m core.api.init_topic`).

Creates the jobs topic if it is missing and VERIFIES it if it exists; exits non-zero with a message
naming the problem (never a secret) if the topic is incompatible. Needs only the KAFKA_* settings,
no database and no encryption key. Safe to run on every start.
"""
import sys

from core.api.kafka_publisher import TopicConfigError, ensure_topic
from core.config import ConfigError, load_kafka_settings


def main() -> int:
    try:
        k = load_kafka_settings()
        ensure_topic(k.bootstrap_servers, k.topic, k.partitions, k.replication_factor)
    except (ConfigError, TopicConfigError) as e:
        print(f"topic setup failed: {e}", file=sys.stderr)
        return 1
    print(f"topic {k.topic!r} is ready ({k.partitions} partitions, replication factor {k.replication_factor})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
