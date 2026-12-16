"""Component 6, P2: WorkerSettings validation and the worker's structured-log allow-list.

Navigation:
  defaults      the documented defaults are valid (and are initial estimates, not measurements)
  arithmetic    each rule that the guarantees depend on is rejected with the variable named
  environment   every variable is read, range-checked, and a bad one names only itself
  logging       the worker's event fields are allow-listed and shape-checked; arbitrary extras are still dropped
"""
import io
import json
import logging
import re
from dataclasses import replace

import pytest

from core.config import ConfigError, WorkerSettings, _WORKER_ENV, load_worker_settings, validate_worker_settings
from core.logging import configure_logging

WORKER_VARS = [v for v, *_ in _WORKER_ENV.values()]


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for v in WORKER_VARS + ["PUBLISH_TIMEOUT_SECONDS", "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_JOBS_TOPIC"]:
        monkeypatch.delenv(v, raising=False)


def test_the_documented_defaults_are_valid_and_match_the_plan():
    w = load_worker_settings()
    assert (w.lease_seconds, w.heartbeat_seconds, w.recovery_interval_seconds, w.dispatch_interval_seconds) == (60, 15, 15, 10)
    assert (w.dispatch_batch, w.first_announce_grace_seconds, w.republish_after_seconds, w.republish_cap_seconds) == (50, 30, 60, 900)
    assert (w.retry_base_seconds, w.retry_cap_seconds, w.shutdown_grace_seconds) == (10, 300, 30)
    assert (w.job_max_runtime_seconds, w.liveness_stall_seconds, w.health_port) == (3600, 120, 8081)
    assert (w.query_timeout_seconds, w.max_rows, w.reconcile_budget_seconds) == (30, 100000, 60)
    assert w.hard_exit_after_seconds == 55


def test_the_derived_loop_bounds_and_the_default_liveness_margin():
    """A bound is the longest gap between two beacon stamps: one transaction (two statements) plus one back-off sleep,
    not a whole reconciliation budget (finding A3)."""
    w = WorkerSettings()
    b = w.loop_bounds(5.0)
    tx2 = w.pg_connect_timeout_seconds + 2 * w.pg_outcome_statement_timeout_seconds
    assert b["main"] == 1.0 + tx2 + 5.0 and b["recovery"] == tx2 + 5.0 and b["dispatch"] == tx2 + 5.0
    assert b["keeper"] == w.heartbeat_seconds + w.pg_connect_timeout_seconds + w.pg_statement_timeout_seconds
    assert w.liveness_stall_seconds >= 2 * max(b.values())
    assert b["dispatch"] < 250        # the unbudgeted design (50 publishes x 5 s) would have been 250 s


def test_the_bound_does_not_grow_with_the_reconciliation_budget():
    small, large = WorkerSettings(reconcile_budget_seconds=5.0), WorkerSettings(reconcile_budget_seconds=3000.0)
    assert small.loop_bounds(5.0) == large.loop_bounds(5.0)    # reconciliation stamps the beacon inside its loop


def test_the_backoff_cap_used_by_the_bounds_is_the_one_reconciliation_uses():
    from core.config import RECONCILE_BACKOFF_CAP_SECONDS
    from core.worker.reconcile import BACKOFF_CAP_SECONDS
    assert RECONCILE_BACKOFF_CAP_SECONDS == BACKOFF_CAP_SECONDS


@pytest.mark.parametrize("change, variable", [
    ({"heartbeat_seconds": 21.0}, "WORKER_HEARTBEAT_SECONDS"),                          # > lease / 3
    ({"pg_statement_timeout_seconds": 10.0}, "WORKER_PG_CONNECT_TIMEOUT_SECONDS"),       # connect + statement >= heartbeat
    ({"retry_base_seconds": 400.0}, "WORKER_RETRY_BASE_SECONDS"),                        # base > cap
    ({"retry_cap_seconds": 4000.0}, "WORKER_RETRY_BASE_SECONDS"),                        # cap > 3600
    ({"republish_after_seconds": 1000.0}, "WORKER_REPUBLISH_AFTER_SECONDS"),             # after > cap
    ({"liveness_stall_seconds": 60.0}, "WORKER_LIVENESS_STALL_SECONDS"),                 # the original 60 s proposal
    ({"job_max_runtime_seconds": 30.0}, "WORKER_JOB_MAX_RUNTIME_SECONDS"),
    ({"dispatch_cycle_budget_seconds": 2.0}, "WORKER_DISPATCH_CYCLE_BUDGET_SECONDS"),    # < one publish
])
def test_each_arithmetic_rule_is_enforced_by_name(change, variable):
    with pytest.raises(ConfigError, match=variable):
        validate_worker_settings(replace(WorkerSettings(), **change), 5.0)


def test_the_liveness_rule_tracks_the_timeouts_that_drive_the_loop_bounds():
    validate_worker_settings(WorkerSettings(pg_outcome_statement_timeout_seconds=20.0, liveness_stall_seconds=200.0), 5.0)
    with pytest.raises(ConfigError, match="LIVENESS"):          # 2 x (1 + 5 + 2x20 + 5) = 102 > 100
        validate_worker_settings(WorkerSettings(pg_outcome_statement_timeout_seconds=20.0, liveness_stall_seconds=100.0), 5.0)
    with pytest.raises(ConfigError, match="LIVENESS"):          # a slower publish raises the dispatch bound
        validate_worker_settings(WorkerSettings(dispatch_cycle_budget_seconds=70.0, liveness_stall_seconds=120.0), 60.0)


def test_environment_values_are_read_and_the_reconcile_budget_defaults_to_the_lease(monkeypatch):
    monkeypatch.setenv("WORKER_LEASE_SECONDS", "90")
    monkeypatch.setenv("WORKER_HEARTBEAT_SECONDS", "20")
    monkeypatch.setenv("WORKER_DISPATCH_BATCH", "7")
    w = load_worker_settings()
    assert (w.lease_seconds, w.heartbeat_seconds, w.dispatch_batch, w.reconcile_budget_seconds) == (90, 20, 7, 90)
    monkeypatch.setenv("WORKER_RECONCILE_BUDGET_SECONDS", "5")
    assert load_worker_settings().reconcile_budget_seconds == 5


@pytest.mark.parametrize("var, bad", [
    ("WORKER_LEASE_SECONDS", "abc"), ("WORKER_LEASE_SECONDS", "nan"), ("WORKER_LEASE_SECONDS", "inf"),
    ("WORKER_LEASE_SECONDS", "-5"), ("WORKER_DISPATCH_BATCH", "0"), ("WORKER_DISPATCH_BATCH", "1.5"),
    ("WORKER_HEALTH_PORT", "70000"), ("WORKER_HEALTH_PORT", "0"), ("WORKER_MAX_ROWS", "-1"),
    ("WORKER_RETRY_CAP_SECONDS", "99999"), ("WORKER_FETCH_STALL_SECONDS", "29"),
])
def test_a_bad_value_names_the_variable_and_never_echoes_the_value(monkeypatch, var, bad):
    monkeypatch.setenv(var, bad)
    with pytest.raises(ConfigError) as e:
        load_worker_settings()
    msg = str(e.value)
    assert var in msg
    # the value must not appear as a token (a bare substring check trips on "0" inside "10000")
    assert not re.search(rf"(?<![\w.]){re.escape(bad)}(?![\w.])", msg.replace(var, ""))


# --- logging allow-list ---------------------------------------------------------------------------------
def _emit(**extra):
    buf = io.StringIO()
    configure_logging("INFO", stream=buf)
    logging.getLogger("statloom.worker").info("event", extra=extra)
    return json.loads(buf.getvalue().strip().splitlines()[-1])


def test_the_worker_event_fields_are_emitted_when_well_formed():
    out = _emit(worker="host-1-ab12cd34", outcome="succeeded", failure_code="connection_failed", reason="bad_job_id",
                attempt=2, duration_ms=1500, partition=3, offset=99, delay_ms=7000, generation=4)
    assert out["worker"] == "host-1-ab12cd34" and out["outcome"] == "succeeded" and out["failure_code"] == "connection_failed"
    assert out["reason"] == "bad_job_id"
    assert (out["attempt"], out["partition"], out["offset"], out["delay_ms"], out["generation"], out["duration_ms"]) == (2, 3, 99, 7000, 4, 1500)


@pytest.mark.parametrize("field, bad", [
    ("worker", "a\nFAKE"), ("worker", "x" * 100), ("outcome", "Has Space"), ("outcome", 'x\n{"a":1}'),
    ("failure_code", "UPPER"), ("reason", "a" * 80), ("attempt", True), ("partition", "3"), ("offset", 3.5),
    ("generation", 10**30), ("delay_ms", None),
])
def test_malformed_values_for_allowed_fields_are_dropped(field, bad):
    assert field not in _emit(**{field: bad})


def test_other_extras_are_still_never_emitted():
    out = _emit(body="SECRET", query="SECRET", payload="SECRET", authorization="SECRET")
    assert "SECRET" not in json.dumps(out)
