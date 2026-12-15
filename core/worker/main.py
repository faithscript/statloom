"""core/worker/main.py: `python -m core.worker.main` starts one worker (Component 6).

Reads the same environment as the API (DATABASE_URL, STATLOOM_SECRET_KEY, KAFKA_*, LOG_LEVEL) plus WORKER_* settings.
A bad setting stops the process with exit code 1 and a message that names the variable, never its value. An unreachable
Postgres or Kafka does NOT exit: the worker stays alive and not ready and retries (see runtime.py).
"""
import faulthandler
import signal
import sys

from core.config import ConfigError, load_settings, load_worker_settings
from core.logging import configure_logging


def main() -> int:
    try:
        settings = load_settings()
        worker_settings = load_worker_settings(settings.kafka.publish_timeout_seconds)
    except ConfigError as e:
        print(f"configuration error: {e}", file=sys.stderr)
        return 1
    configure_logging(settings.log_level)
    faulthandler.register(signal.SIGUSR1, all_threads=True)
    from core.worker.runtime import Worker            # imported late: configuration errors must not need the Kafka client
    return Worker(database_url=settings.database_url, kafka=settings.kafka, settings=worker_settings).run()


if __name__ == "__main__":
    sys.exit(main())
