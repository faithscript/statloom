"""Component 7: structured JSON logging with allow-listed fields.

Navigation:
  line shape                 one JSON object per line, boring ids only
  our loggers vs third party formatted message vs template-only, levels capped
  leaks                      secrets, exception text, bodies, and query strings through every configured path
  real paths                 SQLAlchemy with bound parameters, the API request guard, an unexpected 500
"""
import io
import json
import logging

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text

from core.api import ApiDeps, create_app
from core.logging import KAFKA_LIB_LOGGER, JsonFormatter, configure_logging

SECRET = "hunter2-canary"


@pytest.fixture
def out():
    """Configure logging into a buffer, and put the global logging state back afterwards."""
    root = logging.getLogger()
    saved = (list(root.handlers), root.level)
    names = ["sqlalchemy", "urllib3", "asyncio", "uvicorn", "uvicorn.error", "uvicorn.access"]
    saved_loggers = {n: (logging.getLogger(n).level, list(logging.getLogger(n).handlers),
                         logging.getLogger(n).propagate, logging.getLogger(n).disabled) for n in names}
    buf = io.StringIO()
    configure_logging("DEBUG", stream=buf)
    yield buf
    root.handlers[:] = saved[0]
    root.setLevel(saved[1])
    for n, (lvl, hs, prop, dis) in saved_loggers.items():
        lg = logging.getLogger(n)
        lg.setLevel(lvl); lg.handlers[:] = hs; lg.propagate = prop; lg.disabled = dis


def lines(buf):
    return [json.loads(l) for l in buf.getvalue().splitlines() if l.strip()]


def test_each_line_is_one_json_object_with_the_allow_listed_fields(out):
    logging.getLogger("statloom.test").info("hello %s", "world", extra={"request_id": "abc-123", "job_id": "j.1"})
    (rec,) = lines(out)
    assert set(rec) == {"ts", "level", "logger", "message", "request_id", "job_id"}
    assert rec["message"] == "hello world" and rec["level"] == "INFO" and rec["request_id"] == "abc-123"
    assert rec["ts"].endswith("+00:00")                      # UTC


def test_ids_with_unexpected_characters_are_dropped_not_logged(out):
    logging.getLogger("statloom.test").info("x", extra={"request_id": "a\nFAKE LOG LINE", "job_id": "x" * 100})
    (rec,) = lines(out)
    assert "request_id" not in rec and "job_id" not in rec
    assert len(out.getvalue().splitlines()) == 1             # no injected second line


def test_arbitrary_extra_fields_are_not_emitted(out):
    logging.getLogger("statloom.test").info("x", extra={"body": SECRET, "query": SECRET, "authorization": SECRET})
    assert SECRET not in out.getvalue()


def test_exception_text_is_never_logged_only_its_type(out):
    try:
        raise ValueError(f"password={SECRET}")
    except ValueError:
        logging.getLogger("statloom.test").exception("failed")
        logging.getLogger("third.party").exception("failed too")
    text_ = out.getvalue()
    assert SECRET not in text_ and "Traceback" not in text_
    assert [r["exc_type"] for r in lines(out)] == ["ValueError", "ValueError"]


def test_third_party_messages_are_template_only_so_arguments_cannot_leak(out):
    logging.getLogger("some.library").error("connect to %s failed", f"postgresql://u:{SECRET}@h/db")
    (rec,) = lines(out)
    assert rec["message"] == "connect to %s failed" and SECRET not in out.getvalue()


def test_our_loggers_emit_the_formatted_message(out):
    logging.getLogger("statloom.api").error("publish failed (%s)", "PublishFailed")
    assert lines(out)[0]["message"] == "publish failed (PublishFailed)"


def test_a_message_is_capped_and_newlines_cannot_split_a_line(out):
    logging.getLogger("statloom.test").info("a\nb " + "x" * 2000)
    assert len(out.getvalue().splitlines()) == 1 and len(lines(out)[0]["message"]) <= 500


def test_third_party_levels_are_capped_even_when_the_app_level_is_debug(out):
    assert logging.getLogger("sqlalchemy.engine").getEffectiveLevel() >= logging.WARNING
    assert logging.getLogger("urllib3").getEffectiveLevel() >= logging.WARNING
    assert logging.getLogger("uvicorn.error").getEffectiveLevel() >= logging.INFO


def test_uvicorns_access_log_is_off(out):
    logging.getLogger("uvicorn.access").warning('%s - "GET /x?token=%s HTTP/1.1" 200', "1.2.3.4", SECRET)
    assert out.getvalue() == ""


def test_uvicorns_own_handlers_are_replaced_so_its_output_goes_through_our_formatter(out):
    assert logging.getLogger("uvicorn.error").handlers == [] and logging.getLogger("uvicorn.error").propagate
    logging.getLogger("uvicorn.error").info("Started server process [%d]", 1)
    (rec,) = lines(out)
    assert rec["message"] == "Started server process [%d]"          # template only, still JSON


def test_configuring_twice_leaves_one_handler(out):
    configure_logging("INFO", stream=io.StringIO())
    ours = [h for h in logging.getLogger().handlers if getattr(h, "_statloom_json_handler", False)]
    assert len(ours) == 1


def test_the_kafka_client_logger_is_one_of_ours_and_limited_to_errors():
    assert KAFKA_LIB_LOGGER.startswith("statloom.")
    from core.api.kafka_publisher import KafkaJobPublisher
    import inspect
    src = inspect.getsource(KafkaJobPublisher.__init__)
    assert '"log_level": 3' in src and "KAFKA_LIB_LOGGER" in src


def test_sqlalchemy_never_logs_bound_parameters(out, fresh_db_url):
    engine = create_engine(fresh_db_url, echo=True)       # echo=True would normally print statements and parameters
    with engine.connect() as c:
        c.execute(text("SELECT :v"), {"v": SECRET})
    engine.dispose()
    assert SECRET not in out.getvalue()


def test_the_request_guard_logs_neither_query_strings_nor_bodies(out):
    client = TestClient(create_app())
    client.post("/v1/metrics/validate?token=" + SECRET, json={"sql_template": SECRET, "metric_type": "continuous",
                                                              "parameters": [], "bogus": SECRET})
    text_ = out.getvalue()
    assert SECRET not in text_
    rec = next(r for r in lines(out) if r["logger"] == "statloom.api.access")
    assert "/v1/metrics/validate" in rec["message"] and "422" in rec["message"] and "request_id" in rec


def test_an_unexpected_error_logs_only_its_type(out):
    app = create_app()

    @app.get("/boom")
    def boom():
        raise RuntimeError(f"connection string postgresql://u:{SECRET}@h/db")

    r = TestClient(app, raise_server_exceptions=False).get("/boom")
    assert r.status_code == 500 and SECRET not in r.text
    assert SECRET not in out.getvalue()
    assert any(rec.get("message", "").find("RuntimeError") >= 0 for rec in lines(out))


def test_formatter_survives_a_bad_format_call_without_leaking_arguments():
    record = logging.LogRecord("statloom.test", logging.INFO, __file__, 1, "needs two %s %s", (SECRET,), None)
    line = JsonFormatter().format(record)            # direct: a capturing handler would re-raise the bad call
    assert SECRET not in line and json.loads(line)["message"] == "needs two %s %s"
