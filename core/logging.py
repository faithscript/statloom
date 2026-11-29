"""core/logging.py: structured JSON logging with allow-listed fields (Component 7).

Navigation:
  JsonFormatter       one JSON object per line; allow-listed fields only
  configure_logging   install one stdout handler and tame third-party loggers (idempotent)
  KAFKA_LIB_LOGGER    name of the logger the Kafka client library writes to

What a line can contain: ts (UTC), level, logger, message, request_id and job_id (only if they
match a boring shape), and exc_type (the exception's class name). Worker events (Component 6) may also carry
worker (a host-pid-hex id), outcome / failure_code / reason (short lowercase tokens) and the integers attempt,
duration_ms, partition, offset, delay_ms, generation. Nothing else: no bodies, query
strings, headers, or exception text, and no stack traces.

Free-form messages are controlled by who wrote them:
  * loggers named `statloom.*` are our code, whose format strings carry only ids, statuses, and
    exception types, so the formatted message is emitted;
  * every other logger is third-party: only the UNFORMATTED template is emitted and its arguments
    are dropped, because arguments are where values (SQL parameters, URLs, secrets) live.
Third-party levels are capped: sqlalchemy, urllib3, alembic, and asyncio at WARNING or above (sqlalchemy's
INFO output includes bound parameters), uvicorn.error at INFO or above, and uvicorn.access is
switched off (the API's own request guard writes the access log without query strings).
Exception text is never rendered, only the type, so a library error that contains an input
(a pydantic ValidationError, a driver error with a connection string) cannot leak through a log.
"""
import json
import logging
import re
import sys
from datetime import datetime, timezone

OWN_PREFIX = "statloom"
KAFKA_LIB_LOGGER = "statloom.kafka.lib"
_ID = re.compile(r"[A-Za-z0-9._-]{1,64}\Z")
_ALLOWED_IDS = ("request_id", "job_id")
# Component 6 worker events. Strings must be boring identifiers; numbers must be plain ints (not bool).
_ALLOWED_WORKER_IDS = ("worker",)                                   # "{host}-{pid}-{hex}"
_ALLOWED_TOKENS = ("outcome", "failure_code", "reason")             # short lowercase tokens
_ALLOWED_INTS = ("attempt", "duration_ms", "partition", "offset", "delay_ms", "generation")
_TOKEN = re.compile(r"[a-z][a-z0-9_]{0,63}\Z")
_INT_LIMIT = 2 ** 62
_MAX_MESSAGE = 500
_THIRD_PARTY_FLOORS = {"sqlalchemy": logging.WARNING, "urllib3": logging.WARNING, "alembic": logging.WARNING,
                       "asyncio": logging.WARNING, "uvicorn.error": logging.INFO,
                       "uvicorn": logging.INFO}
_HANDLER_MARK = "_statloom_json_handler"


def _is_own(name: str) -> bool:
    return name == OWN_PREFIX or name.startswith(OWN_PREFIX + ".")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        if _is_own(record.name):
            try:
                message = record.getMessage()
            except Exception:  # noqa: BLE001  a bad format call must not break logging or leak args
                message = str(record.msg)
        else:
            message = str(record.msg)            # template only: the arguments are dropped
        out = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": message[:_MAX_MESSAGE],
        }
        for key in _ALLOWED_IDS:
            value = getattr(record, key, None)
            if isinstance(value, str) and _ID.match(value):
                out[key] = value
        for key in _ALLOWED_WORKER_IDS:
            value = getattr(record, key, None)
            if isinstance(value, str) and _ID.match(value):
                out[key] = value
        for key in _ALLOWED_TOKENS:
            value = getattr(record, key, None)
            if isinstance(value, str) and _TOKEN.match(value):
                out[key] = value
        for key in _ALLOWED_INTS:
            value = getattr(record, key, None)
            if isinstance(value, int) and not isinstance(value, bool) and -_INT_LIMIT < value < _INT_LIMIT:
                out[key] = value
        if record.exc_info and record.exc_info[0] is not None:
            out["exc_type"] = record.exc_info[0].__name__
        return json.dumps(out, ensure_ascii=True, separators=(",", ":"))


def configure_logging(level: str = "INFO", stream=None) -> logging.Handler:
    """Install one JSON handler on the root logger (replacing ours if already installed)."""
    root = logging.getLogger()
    for h in list(root.handlers):
        if getattr(h, _HANDLER_MARK, False):
            root.removeHandler(h)
    handler = logging.StreamHandler(stream or sys.stdout)
    handler.setFormatter(JsonFormatter())
    setattr(handler, _HANDLER_MARK, True)
    root.addHandler(handler)
    numeric = logging.getLevelName(level.upper())
    if not isinstance(numeric, int):
        numeric = logging.INFO
    root.setLevel(numeric)
    for name, floor in _THIRD_PARTY_FLOORS.items():
        logging.getLogger(name).setLevel(max(numeric, floor))
    # uvicorn installs its own handlers on these; replace them with propagation to ours.
    for name in ("uvicorn", "uvicorn.error"):
        lg = logging.getLogger(name)
        lg.handlers.clear()
        lg.propagate = True
    access = logging.getLogger("uvicorn.access")
    access.handlers.clear()
    access.propagate = False
    access.disabled = True
    return handler
