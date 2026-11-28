"""core/api/main.py: build the API from the environment (Component 7).

Navigation:
  build_app             settings -> logging, engine, session factory, Kafka publisher -> create_app
  app_from_env          the Uvicorn factory: `uvicorn core.api.main:app_from_env --factory`
  shutdown_resources    close the publisher (bounded), then ALWAYS dispose the database engine

Startup fails fast: a missing or invalid setting, or a missing or malformed encryption key, raises
ConfigError naming the variable and never a value. An unreachable database does NOT stop startup:
the process stays alive and /readyz answers 503 until Postgres is reachable and migrated (liveness
and readiness are different questions). The API never creates topics or runs migrations; those are
separate setup steps (docker-compose services `kafka-init` and `migrate`).
"""
import logging
from contextlib import asynccontextmanager

from anyio import to_thread
from fastapi import FastAPI
from sqlalchemy import Engine

from core.api.app import ApiDeps, create_app
from core.api.kafka_publisher import KafkaJobPublisher
from core.config import Settings, load_settings
from core.db.session import get_engine, get_session_factory
from core.logging import configure_logging

log = logging.getLogger("statloom.api")
SHUTDOWN_FLUSH_SECONDS = 5.0


def shutdown_resources(publisher: KafkaJobPublisher | None, engine: Engine | None,
                       flush_timeout: float = SHUTDOWN_FLUSH_SECONDS) -> int:
    """Close the publisher (bounded), then dispose the engine even if the publisher cleanup failed.
    Returns the number of messages whose delivery was not confirmed."""
    undelivered = 0
    try:
        if publisher is not None:
            undelivered = publisher.close(flush_timeout)
    except Exception as exc:  # noqa: BLE001  cleanup must not stop the database cleanup below
        log.error("publisher cleanup failed (%s)", type(exc).__name__)
    finally:
        if engine is not None:
            engine.dispose()
    return undelivered


def build_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()
    configure_logging(settings.log_level)
    engine = get_engine(settings.database_url)
    publisher = None
    try:
        publisher = KafkaJobPublisher(settings.kafka.bootstrap_servers, settings.kafka.topic,
                                      settings.kafka.publish_timeout_seconds)
        app = create_app(ApiDeps(session_factory=get_session_factory(engine), publisher=publisher,
                                 max_body_bytes=settings.max_body_bytes))
    except BaseException:
        shutdown_resources(publisher, engine, 1.0)
        raise

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        # blocking cleanup runs in a worker thread so the event loop is not held
        await to_thread.run_sync(shutdown_resources, publisher, engine)

    app.router.lifespan_context = lifespan
    app.state.settings = settings
    return app


def app_from_env() -> FastAPI:
    return build_app()
