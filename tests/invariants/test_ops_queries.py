"""Component 7 Phase B, test O1: every query in ops/job_queries.sql, against known job states.

The states are built with the REAL transition functions (core.services.job_state, result_store, announcement), never by
writing rows directly, so the queries are checked against what the system can actually produce. Each query runs in a
READ ONLY transaction (a query that tried to write would fail the test).

Navigation:
  load_queries       parse the file: `-- name: x` blocks ending in a semicolon; names unique; every block read-only SQL
  seeded             a fixture with 4 queued (one announced, two retries: one in back-off, one claimable), 2 running
                     (one lease valid, one expired), 2 succeeded (one after a retry), 2 failed (a code, and
                     max_attempts_exceeded)
  one test per query the exact rows expected from those states
"""
import re
import time
import uuid
from pathlib import Path

import pytest
from sqlalchemy import text

from core.db.session import session_scope
from core.services.announcement import mark_announced, pick_candidate
from core.services.job_state import claim, fail_job, reclaim_expired, requeue
from core.services.result_store import complete_job
from tests.invariants.test_jobs import OUTPUT, factory, graph, new_job, secret_key  # noqa: F401  (fixtures)

QUERIES_FILE = Path(__file__).resolve().parents[2] / "ops" / "job_queries.sql"
EXPECTED_NAMES = ["status_counts", "queued_breakdown", "retrying_jobs", "running_leases", "expired_leases", "failed_by_code",
                  "completed_summary", "attempt_distribution", "result_integrity"]


def load_queries() -> dict[str, str]:
    out: dict[str, str] = {}
    name, buf = None, []
    for line in QUERIES_FILE.read_text().splitlines():
        m = re.match(r"^-- name: ([a-z_]+)$", line)
        if m:
            assert name is None, f"query {name} has no terminating semicolon before {m.group(1)}"
            name, buf = m.group(1), []
            assert name not in out, f"duplicate query name {name}"
            continue
        if name is not None:
            buf.append(line)
            if line.rstrip().endswith(";"):
                out[name] = "\n".join(buf).rstrip().rstrip(";")
                name = None
    assert name is None, f"query {name} has no terminating semicolon"
    return out


def run(factory, name):  # noqa: F811
    sql = load_queries()[name]
    with factory() as s:
        s.execute(text("SET TRANSACTION READ ONLY"))
        rows = [dict(r._mapping) for r in s.execute(text(sql))]
        s.rollback()
    return rows


def test_the_file_holds_exactly_the_documented_read_only_queries():
    q = load_queries()
    assert list(q) == EXPECTED_NAMES
    for name, sql in q.items():
        body = re.sub(r"--[^\n]*", "", sql).lower()
        assert re.match(r"^\s*select\b", body), f"{name} must be a SELECT"
        assert not re.search(r"\b(insert|update|delete|truncate|alter|create|drop|grant|copy)\b", body), name


# --- the seeded states ------------------------------------------------------------------------------------------------------
def _claimed(factory, jid, worker="w", lease=600.0):  # noqa: F811
    with session_scope(factory) as s:
        j = claim(s, jid, worker, lease)
        assert j is not None
        return j.attempt_count


def _wait_db_expired(factory, jid):  # noqa: F811
    end = time.monotonic() + 10
    while time.monotonic() < end:
        with factory() as s:
            if s.execute(text("SELECT lease_expires_at < now() FROM job WHERE id = :id"), {"id": jid}).scalar():
                return
        time.sleep(0.05)
    raise AssertionError("the lease did not expire on the database clock")


@pytest.fixture
def seeded(factory, graph):  # noqa: F811
    ids = {}
    # queued: q_ann announced, q_new never announced
    ids["q_ann"] = new_job(factory, graph)
    with session_scope(factory) as s:
        c = pick_candidate(s, first_grace=0, republish_after=3600, republish_cap=3600)
        assert c is not None and c.job_id == ids["q_ann"]
        assert mark_announced(s, c)
    ids["q_new"] = new_job(factory, graph)
    # q_backoff: failed once, requeued 600 s ahead; q_retry: failed once, requeued for now
    for key, delay in (("q_backoff", 600), ("q_retry", 0)):
        ids[key] = new_job(factory, graph)
        a = _claimed(factory, ids[key])
        with session_scope(factory) as s:
            fail_job(s, ids[key], "w", a, "connection_unavailable", "x")
            assert requeue(s, ids[key], delay) is not None
    # running: r_live (lease 600 s), r_expired (lease 0.05 s, then expired on the database clock)
    ids["r_live"] = new_job(factory, graph)
    _claimed(factory, ids["r_live"], "live-worker")
    ids["r_expired"] = new_job(factory, graph)
    _claimed(factory, ids["r_expired"], "dead-worker", lease=0.05)
    _wait_db_expired(factory, ids["r_expired"])
    # succeeded: s_once (attempt 1), s_reclaimed (attempt 2 after an expired lease was reclaimed)
    ids["s_once"] = new_job(factory, graph)
    a = _claimed(factory, ids["s_once"])
    with session_scope(factory) as s:
        complete_job(s, ids["s_once"], "w", a, OUTPUT)
    ids["s_reclaimed"] = new_job(factory, graph)
    _claimed(factory, ids["s_reclaimed"], "first", lease=0.05)
    _wait_db_expired(factory, ids["s_reclaimed"])
    with session_scope(factory) as s:
        j = reclaim_expired(s, ids["s_reclaimed"], "second", 600)
        assert j is not None and j.status == "running" and j.attempt_count == 2
    with session_scope(factory) as s:
        complete_job(s, ids["s_reclaimed"], "second", 2, OUTPUT)
    # failed: f_code (attempt 1, a code), f_cap (max_attempts 1, lease expired at the cap -> max_attempts_exceeded)
    ids["f_code"] = new_job(factory, graph)
    a = _claimed(factory, ids["f_code"])
    with session_scope(factory) as s:
        fail_job(s, ids["f_code"], "w", a, "engine_error", "x")
    ids["f_cap"] = new_job(factory, graph, max_attempts=1)
    _claimed(factory, ids["f_cap"], "gone", lease=0.05)
    _wait_db_expired(factory, ids["f_cap"])
    with session_scope(factory) as s:
        j = reclaim_expired(s, ids["f_cap"], "someone", 600)
        assert j is not None and j.status == "failed" and j.failure_code == "max_attempts_exceeded"
    return ids


# --- one test per query ---------------------------------------------------------------------------------------------------
def test_status_counts(factory, seeded):  # noqa: F811
    rows = run(factory, "status_counts")
    assert [(r["status"], r["jobs"]) for r in rows] == [("queued", 4), ("running", 2), ("succeeded", 2), ("failed", 2)]
    assert rows[0]["oldest_age_seconds"] is not None and rows[0]["oldest_age_seconds"] >= 0
    assert all(r["oldest_age_seconds"] is None for r in rows[1:])


def test_status_counts_lists_every_status_even_when_empty(factory, graph):  # noqa: F811
    rows = run(factory, "status_counts")
    assert [(r["status"], r["jobs"], r["oldest_age_seconds"]) for r in rows] == [
        ("queued", 0, None), ("running", 0, None), ("succeeded", 0, None), ("failed", 0, None)]


def test_queued_breakdown(factory, seeded):  # noqa: F811
    [r] = run(factory, "queued_breakdown")
    assert r == {"queued": 4, "available_now": 3, "in_retry_backoff": 1, "retries": 2, "never_announced": 3}


def test_retrying_jobs(factory, seeded):  # noqa: F811
    rows = {r["job_id"]: r for r in run(factory, "retrying_jobs")}
    assert set(rows) == {seeded["q_backoff"], seeded["q_retry"]}
    assert rows[seeded["q_retry"]]["claimable_in_seconds"] == 0
    assert 500 < rows[seeded["q_backoff"]]["claimable_in_seconds"] <= 600
    assert all(r["attempt_count"] == 1 and r["last_failure_code"] == "connection_unavailable" for r in rows.values())


def test_running_leases(factory, seeded):  # noqa: F811
    rows = {r["job_id"]: r for r in run(factory, "running_leases")}
    assert set(rows) == {seeded["r_live"], seeded["r_expired"]}
    assert rows[seeded["r_live"]]["claimed_by"] == "live-worker" and rows[seeded["r_live"]]["lease_seconds_left"] > 500
    assert rows[seeded["r_expired"]]["lease_seconds_left"] < 0
    assert list(rows)[0] == seeded["r_expired"], "ordered by lease expiry, soonest (or most expired) first"


def test_expired_leases(factory, seeded):  # noqa: F811
    rows = run(factory, "expired_leases")
    assert [(r["job_id"], r["claimed_by"], r["attempt"]) for r in rows] == [(seeded["r_expired"], "dead-worker", 1)]
    assert rows[0]["expired_seconds_ago"] >= 0


def test_failed_by_code(factory, seeded):  # noqa: F811
    rows = run(factory, "failed_by_code")
    assert sorted((r["failure_code"], r["jobs"]) for r in rows) == [("engine_error", 1), ("max_attempts_exceeded", 1)]


def test_completed_summary(factory, seeded):  # noqa: F811
    [r] = run(factory, "completed_summary")
    assert r["succeeded"] == 2
    assert 0 <= r["min_seconds"] <= r["median_seconds"] <= r["p95_seconds"] <= r["max_seconds"]


def test_attempt_distribution(factory, seeded):  # noqa: F811
    rows = [(r["status"], r["attempts"], r["jobs"]) for r in run(factory, "attempt_distribution")]
    assert rows == [("succeeded", 1, 1), ("succeeded", 2, 1), ("failed", 1, 2)]


def test_result_integrity_is_empty_for_states_the_system_can_produce(factory, seeded):  # noqa: F811
    assert run(factory, "result_integrity") == []


def test_result_integrity_would_report_a_succeeded_job_without_its_result(factory, seeded):  # noqa: F811
    """The constraints forbid the anomaly, so prove the query's logic on a copy: the same SQL over a scratch schema
    whose tables have the same names and no constraints (search_path puts it first; nothing in public is touched)."""
    sql = load_queries()["result_integrity"]
    jid, other = uuid.uuid4(), uuid.uuid4()
    with factory() as s:
        s.execute(text("CREATE TEMP TABLE job (id uuid, status text)"))
        s.execute(text("CREATE TEMP TABLE result (job_id uuid)"))
        s.execute(text("INSERT INTO job VALUES (:a, 'succeeded'), (:b, 'running')"), {"a": jid, "b": other})
        s.execute(text("INSERT INTO result VALUES (:b)"), {"b": other})
        s.execute(text("SET LOCAL search_path = pg_temp, public"))
        rows = sorted((r.job_id, r.status, r.results) for r in s.execute(text(sql)))
        s.rollback()
    assert rows == sorted([(jid, "succeeded", 0), (other, "running", 1)])
