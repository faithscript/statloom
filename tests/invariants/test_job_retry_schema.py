"""Invariant tests for Component 6, phase P1: migration 0004, claim/requeue/find_expired changes, the
announcement service. Real PostgreSQL, raw SQL where the point is "no code path can bypass this".

Navigation:
  preservation       0004 leaves every earlier trigger function, constraint, trigger and index definition identical
  attempt accounting claim and reclaim raise attempt_count by one; nothing else does
  available_at       default, insert rule, claim predicate, raw-SQL bypass attempts, the retry window
  requeue            exact delay, validation, cap
  announcement table keys, checks, immutability, monotonic announced_at
  pick predicate     the truth table, generation restart, exponent clamp
  pick order         fair, deterministic, no starvation
  mark               compare-and-set: stale views lose; a blocked first mark loses; 12 threads announce each job once
  indexes, find_expired ordering

Backdating a due time without sleeping: `available_at` can only be set by the guarded paths, so a test that
needs "the delay has elapsed" switches triggers off for that one UPDATE (session_replication_role = replica,
which is a superuser test helper, never reachable from the services).
"""
import threading
import time
import uuid

import pytest
from alembic import command
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError, InternalError, ProgrammingError

from core.db.session import get_engine, session_scope
from core.services.announcement import announce_next, mark_announced, pick_candidate
from core.services.job_state import claim, fail_job, find_expired, reclaim_expired, requeue
from tests.conftest import _alembic_cfg
from tests.invariants.test_jobs import factory, graph, new_job, parallel, secret_key  # noqa: F401  (fixtures)

REFUSED = (ProgrammingError, InternalError, IntegrityError)      # a trigger or constraint refused the statement


# --- helpers ------------------------------------------------------------------------------
def backdate_available(factory, job_id, seconds=1):
    with session_scope(factory) as s:
        s.execute(text("SET LOCAL session_replication_role = replica"))
        s.execute(text("UPDATE job SET available_at = now() - make_interval(secs => :s) WHERE id = :id"),
                  {"id": job_id, "s": seconds})


def set_lease(factory, job_id, seconds_ago):
    with session_scope(factory) as s:
        s.execute(text("SET LOCAL session_replication_role = replica"))
        s.execute(text("UPDATE job SET lease_expires_at = now() - make_interval(secs => :s) WHERE id = :id"),
                  {"id": job_id, "s": seconds_ago})


def put_announcement(factory, job_id, ago_seconds, count=1):
    """Write an announcement row as if made `ago_seconds` ago (INSERT or a forward-only UPDATE via replica)."""
    with session_scope(factory) as s:
        s.execute(text("SET LOCAL session_replication_role = replica"))
        s.execute(text(
            "INSERT INTO job_announcement (job_id, announced_at, announce_count) "
            "VALUES (:id, now() - make_interval(secs => :a), :c) "
            "ON CONFLICT (job_id) DO UPDATE SET announced_at = EXCLUDED.announced_at, announce_count = EXCLUDED.announce_count"),
            {"id": job_id, "a": ago_seconds, "c": count})


def fail_it(factory, job_id, worker="w"):
    with session_scope(factory) as s:
        j = claim(s, job_id, worker, 60)
        fail_job(s, job_id, worker, j.attempt_count, "connection_failed", "x")
        return j.attempt_count


def pick(factory, **kw):
    kw = {"first_grace": 0, "republish_after": 60, "republish_cap": 900, **kw}
    with session_scope(factory) as s:
        c = pick_candidate(s, **kw)
        return None if c is None else c.job_id


def raw(factory, sql, **params):
    with session_scope(factory) as s:
        r = s.execute(text(sql), params)
        return r.all() if r.returns_rows else []


# --- preservation: 0004 changes nothing that existed ------------------------------------------
def _snapshot(url):
    eng = create_engine(url)
    try:
        with eng.connect() as c:
            funcs = {r[0]: r[1] for r in c.execute(text(
                "SELECT p.proname, pg_get_functiondef(p.oid) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                "WHERE n.nspname = 'public'"))}
            trigs = {(r[0], r[1]): r[2] for r in c.execute(text(
                "SELECT c.relname, t.tgname, pg_get_triggerdef(t.oid) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
                "WHERE NOT t.tgisinternal"))}
            checks = {(r[0], r[1]): r[2] for r in c.execute(text(
                "SELECT c.relname, k.conname, pg_get_constraintdef(k.oid) FROM pg_constraint k "
                "JOIN pg_class c ON c.oid = k.conrelid WHERE c.relname IN ('job', 'result', 'job_announcement')"))}
            idx = {r[0]: r[1] for r in c.execute(text("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname='public'"))}
            cols = {r[0]: r[1:] for r in c.execute(text(
                "SELECT column_name, data_type, is_nullable, column_default FROM information_schema.columns WHERE table_name='job'"))}
        return funcs, trigs, checks, idx, cols
    finally:
        eng.dispose()


def test_migration_0004_leaves_every_earlier_definition_identical(fresh_db_url):
    cfg = _alembic_cfg(fresh_db_url)
    command.upgrade(cfg, "0003")
    before = _snapshot(fresh_db_url)
    command.upgrade(cfg, "head")
    after = _snapshot(fresh_db_url)
    for name, b, a in zip(("functions", "triggers", "constraints", "indexes", "columns"), before, after):
        changed = {k: (b[k], a.get(k)) for k in b if a.get(k) != b[k]}
        assert not changed, f"0004 modified existing {name}: {sorted(map(str, changed))}"
    added_funcs = set(after[0]) - set(before[0])
    assert added_funcs == {"job_available_at_guard", "job_announcement_guard"}
    assert set(after[4]) - set(before[4]) == {"available_at"}
    assert set(after[2]) - set(before[2]) >= {("job_announcement", "ck_job_announcement_announce_count_range")}


def test_migration_0004_downgrades_to_the_exact_0003_schema_and_upgrades_again(fresh_db_url):
    cfg = _alembic_cfg(fresh_db_url)
    command.upgrade(cfg, "0003")
    at_0003 = _snapshot(fresh_db_url)
    command.upgrade(cfg, "head")
    command.downgrade(cfg, "0003")
    assert _snapshot(fresh_db_url) == at_0003
    command.upgrade(cfg, "head")                                 # and it can go up again


def test_pinned_columns_are_still_pinned_and_available_at_is_not_one_of_them(factory, graph):
    jid = new_job(factory, graph)
    pinned = {"metric_version_id": str(uuid.uuid4()), "engine_version_id": str(uuid.uuid4()),
              "connection_id": str(uuid.uuid4()), "parameters": "{}", "engine_params": "{}",
              "control_variant": "'zzz'", "config_hash": "repeat('a', 64)", "idempotency_key": "'other'", "max_attempts": "9"}
    for col, val in pinned.items():
        value = f"'{val}'" if col.endswith("_id") else val
        with pytest.raises(REFUSED):
            raw(factory, f"UPDATE job SET {col} = {value} WHERE id = :id", id=jid)
    # the guard's own message for a pinned column, proving the older trigger still fires
    with pytest.raises(REFUSED, match="immutable"):
        raw(factory, "UPDATE job SET control_variant = 'zzz' WHERE id = :id", id=jid)


def test_earlier_transition_rules_still_fire_with_their_own_messages(factory, graph):
    jid = new_job(factory, graph)
    with pytest.raises(REFUSED, match="illegal job transition queued -> queued"):
        raw(factory, "UPDATE job SET status='queued' WHERE id=:id", id=jid)          # queued -> queued
    with session_scope(factory) as s:
        claim(s, jid, "w", 60)
    with pytest.raises(REFUSED, match="illegal job transition running -> queued"):
        raw(factory, "UPDATE job SET status='queued', claimed_by=NULL, lease_expires_at=NULL WHERE id=:id", id=jid)
    with pytest.raises(REFUSED, match="attempt_count may stay or rise by exactly one"):
        raw(factory, "UPDATE job SET attempt_count = attempt_count + 2 WHERE id=:id", id=jid)
    with pytest.raises(REFUSED, match="cannot start a new attempt while the lease is still valid"):
        raw(factory, "UPDATE job SET attempt_count = attempt_count + 1, claimed_by='x' WHERE id=:id", id=jid)


def test_attempt_accounting_is_unchanged(factory, graph):
    jid = new_job(factory, graph)
    counts = []
    with session_scope(factory) as s:
        counts.append(claim(s, jid, "a", 60).attempt_count)                       # claim: +1
    set_lease(factory, jid, 5)
    with session_scope(factory) as s:
        counts.append(reclaim_expired(s, jid, "b", 60).attempt_count)             # reclaim: +1
    with session_scope(factory) as s:
        fail_job(s, jid, "b", 2, "connection_failed", "x")                        # fail: +0
        assert requeue(s, jid, 0).attempt_count == 2                              # requeue: +0
    with session_scope(factory) as s:
        counts.append(claim(s, jid, "c", 60).attempt_count)
    assert counts == [1, 2, 3]


# --- available_at ----------------------------------------------------------------------------
def test_available_at_defaults_to_now_and_a_future_insert_is_refused(factory, graph):
    jid = new_job(factory, graph)
    (row,) = raw(factory, "SELECT available_at <= now(), available_at >= created_at FROM job WHERE id=:id", id=jid)
    assert tuple(row) == (True, True)
    with pytest.raises(REFUSED, match="available immediately"):
        raw(factory, "INSERT INTO job (max_attempts, metric_version_id, engine_version_id, connection_id, parameters, "
                     "engine_params, control_variant, config_hash, idempotency_key, available_at) "
                     "SELECT 3, metric_version_id, engine_version_id, connection_id, parameters, engine_params, "
                     "control_variant, config_hash, 'future-insert', now() + interval '1 minute' FROM job WHERE id=:id", id=jid)


def _delayed(factory, graph, delay=600):
    jid = new_job(factory, graph)
    fail_it(factory, jid)
    with session_scope(factory) as s:
        assert requeue(s, jid, delay).status == "queued"
    return jid


def test_claim_is_refused_inside_the_delay_and_accepted_after_it(factory, graph):
    jid = _delayed(factory, graph)
    with session_scope(factory) as s:
        assert claim(s, jid, "w", 60) is None                  # the service predicate (not an exception)
    assert raw(factory, "SELECT status, attempt_count FROM job WHERE id=:id", id=jid)[0].tuple() == ("queued", 1)
    backdate_available(factory, jid)
    with session_scope(factory) as s:
        got = claim(s, jid, "w", 60)
    assert got is not None and got.attempt_count == 2


def test_the_database_itself_refuses_an_early_start_by_raw_sql(factory, graph):
    jid = _delayed(factory, graph)
    with pytest.raises(REFUSED, match="not available until"):
        raw(factory, "UPDATE job SET status='running', claimed_by='raw', attempt_count = attempt_count + 1, "
                     "lease_expires_at = now() + interval '1 minute' WHERE id=:id", id=jid)
    assert raw(factory, "SELECT status FROM job WHERE id=:id", id=jid)[0][0] == "queued"
    backdate_available(factory, jid)
    raw(factory, "UPDATE job SET status='running', claimed_by='raw', attempt_count = attempt_count + 1, "
                 "lease_expires_at = now() + interval '1 minute' WHERE id=:id", id=jid)     # now allowed


@pytest.mark.parametrize("state", ["queued", "running", "failed", "succeeded"])
def test_available_at_cannot_be_changed_in_any_state_but_a_requeue(factory, graph, state):
    jid = new_job(factory, graph)
    if state == "running":
        with session_scope(factory) as s:
            claim(s, jid, "w", 60)
    if state == "failed":
        fail_it(factory, jid)
    if state == "succeeded":
        pytest.importorskip("core.services.result_store")
        from core.services.result_store import complete_job
        from tests.invariants.test_jobs import OUTPUT
        with session_scope(factory) as s:
            j = claim(s, jid, "w", 60)
            complete_job(s, jid, "w", j.attempt_count, OUTPUT)
    for new_value in ("now() + interval '10 minutes'", "now() - interval '1 hour'"):
        with pytest.raises(REFUSED, match="available_at changes only"):
            raw(factory, f"UPDATE job SET available_at = {new_value} WHERE id=:id", id=jid)


def test_a_requeue_window_is_enforced_by_the_database(factory, graph):
    base = ("UPDATE job SET status='queued', claimed_by=NULL, lease_expires_at=NULL, finished_at=NULL, "
            "available_at = {v} WHERE id=:id")
    for bad in ("now() + interval '61 minutes'", "now() - interval '1 second'"):
        jid = new_job(factory, graph)
        fail_it(factory, jid)
        with pytest.raises(REFUSED, match="at most one hour ahead"):
            raw(factory, base.format(v=bad), id=jid)
    jid = new_job(factory, graph)
    fail_it(factory, jid)
    raw(factory, base.format(v="now() + interval '59 minutes'"), id=jid)                       # inside the window
    jid2 = new_job(factory, graph)
    fail_it(factory, jid2)
    raw(factory, base.format(v="now()"), id=jid2)


# --- requeue(delay) --------------------------------------------------------------------------
def test_requeue_sets_exactly_the_delay_on_the_database_clock(factory, graph):
    jid = new_job(factory, graph)
    fail_it(factory, jid)
    with session_scope(factory) as s:
        requeue(s, jid, 12.5)
        (d,) = s.execute(text("SELECT extract(epoch FROM (available_at - now())) FROM job WHERE id=:id"), {"id": jid}).one()
    assert float(d) == 12.5                                     # now() is constant inside the transaction
    jid2 = new_job(factory, graph)
    fail_it(factory, jid2)
    with session_scope(factory) as s:
        requeue(s, jid2)                                        # the default keeps the old behaviour: claimable at once
    with session_scope(factory) as s:
        assert claim(s, jid2, "w", 60) is not None


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf"), -1, -0.001, True, False, 3600.001, 10**9, "5", None])
def test_requeue_rejects_every_unsafe_delay_and_changes_nothing(factory, graph, bad):
    jid = new_job(factory, graph)
    fail_it(factory, jid)
    with pytest.raises(ValueError):
        with session_scope(factory) as s:
            requeue(s, jid, bad)
    assert raw(factory, "SELECT status FROM job WHERE id=:id", id=jid)[0][0] == "failed"


def test_requeue_still_refuses_at_the_cap_and_accepts_the_maximum_delay(factory, graph):
    jid = new_job(factory, graph, max_attempts=1)
    fail_it(factory, jid)
    with session_scope(factory) as s:
        assert requeue(s, jid, 5) is None                       # attempt 1 of 1: cap reached
    other = new_job(factory, graph)
    fail_it(factory, other)
    with session_scope(factory) as s:
        assert requeue(s, other, 3600).status == "queued"       # the largest allowed delay


# --- announcement table ----------------------------------------------------------------------
def test_announcement_table_rules(factory, graph):
    jid = new_job(factory, graph)
    for bad in (0, 1001, -5):
        with pytest.raises(REFUSED):
            raw(factory, "INSERT INTO job_announcement (job_id, announced_at, announce_count) VALUES (:id, now(), :c)",
                id=jid, c=bad)
    with pytest.raises(REFUSED):                                   # NULL announced_at
        raw(factory, "INSERT INTO job_announcement (job_id, announced_at) VALUES (:id, NULL)", id=jid)
    with pytest.raises(REFUSED):                                   # unknown job
        raw(factory, "INSERT INTO job_announcement (job_id, announced_at) VALUES (:id, now())", id=uuid.uuid4())
    raw(factory, "INSERT INTO job_announcement (job_id, announced_at) VALUES (:id, now() - interval '1 minute')", id=jid)
    assert raw(factory, "SELECT announce_count FROM job_announcement WHERE job_id=:id", id=jid)[0][0] == 1
    with pytest.raises(REFUSED):                                   # one row per job
        raw(factory, "INSERT INTO job_announcement (job_id, announced_at) VALUES (:id, now())", id=jid)
    with pytest.raises(REFUSED, match="never decreases"):
        raw(factory, "UPDATE job_announcement SET announced_at = announced_at - interval '1 second' WHERE job_id=:id", id=jid)
    with pytest.raises(REFUSED, match="immutable"):
        raw(factory, "UPDATE job_announcement SET job_id = :new WHERE job_id=:id", id=jid, new=new_job(factory, graph))
    with pytest.raises(REFUSED):
        raw(factory, "UPDATE job_announcement SET created_at = now() - interval '1 day' WHERE job_id=:id", id=jid)
    with pytest.raises(REFUSED):                                   # the job cannot disappear under its announcement
        raw(factory, "DELETE FROM job WHERE id=:id", id=jid)
    raw(factory, "UPDATE job_announcement SET announced_at = now(), announce_count = 1000 WHERE job_id=:id", id=jid)


# --- pick predicate: the truth table ---------------------------------------------------------
def test_a_fresh_job_waits_out_the_first_grace_and_a_retry_does_not(factory, graph):
    fresh = new_job(factory, graph)
    assert pick(factory, first_grace=3600) is None             # inside the grace: the API's own publish is the path
    assert pick(factory, first_grace=0) == fresh
    # a retried job (attempt_count > 0) is announced at once, whatever the grace
    fail_it(factory, fresh)
    with session_scope(factory) as s:
        requeue(s, fresh, 0)
    assert pick(factory, first_grace=3600) == fresh


@pytest.mark.parametrize("ago, count, after, cap, picked", [
    (None, 1, 60, 900, True),         # never announced
    (10, 1, 60, 900, False),          # announced recently
    (61, 1, 60, 900, True),           # older than the first interval
    (100, 2, 60, 900, False),         # count 2: interval 120
    (121, 2, 60, 900, True),
    (200, 3, 60, 900, False),         # count 3: interval 240
    (241, 3, 60, 900, True),
    (800, 6, 60, 900, False),         # count 6: 60*32 = 1920, capped at 900
    (901, 6, 60, 900, True),
    (899, 1000, 60, 900, False),      # the largest count: the exponent clamp, no overflow, interval = cap
    (901, 1000, 60, 900, True),
])
def test_republish_interval_truth_table(factory, graph, ago, count, after, cap, picked):
    jid = new_job(factory, graph)
    if ago is not None:
        backdate_available(factory, jid, seconds=100_000)       # available long before the announcement (same generation)
        put_announcement(factory, jid, ago, count)
    assert (pick(factory, republish_after=after, republish_cap=cap) == jid) is picked


def test_a_huge_republish_interval_with_the_largest_count_cannot_overflow(factory, graph):
    """2**999 * 1e300 exceeds a double. The exponent clamp (and the cap) must keep the arithmetic finite."""
    jid = new_job(factory, graph)
    backdate_available(factory, jid, seconds=100_000)
    put_announcement(factory, jid, 901, 1000)
    assert pick(factory, republish_after=1e300, republish_cap=900) == jid
    put_announcement(factory, jid, 899, 1000)
    assert pick(factory, republish_after=1e300, republish_cap=900) is None


def test_an_announcement_from_an_earlier_generation_does_not_count_and_the_count_restarts(factory, graph):
    jid = new_job(factory, graph)
    fail_it(factory, jid)
    with session_scope(factory) as s:
        requeue(s, jid, 0)
    # announced 5 s ago with a large count, but BEFORE the retry became available
    with session_scope(factory) as s:
        s.execute(text("SET LOCAL session_replication_role = replica"))
        s.execute(text("UPDATE job SET available_at = now() - interval '1 second' WHERE id=:id"), {"id": jid})
    put_announcement(factory, jid, 5, 900)
    assert pick(factory, republish_after=3600, republish_cap=3600) == jid      # previous generation: needs announcing now
    with session_scope(factory) as s:
        cand = pick_candidate(s, first_grace=0, republish_after=3600, republish_cap=3600)
        assert mark_announced(s, cand)
    assert raw(factory, "SELECT announce_count FROM job_announcement WHERE job_id=:id", id=jid)[0][0] == 1
    assert pick(factory, republish_after=3600, republish_cap=3600) is None     # and now it has been announced


def test_only_queued_and_available_jobs_are_candidates(factory, graph):
    running = new_job(factory, graph)
    with session_scope(factory) as s:
        claim(s, running, "w", 60)
    failed = new_job(factory, graph)
    fail_it(factory, failed)
    delayed = _delayed(factory, graph)
    assert pick(factory) is None
    backdate_available(factory, delayed)
    assert pick(factory) == delayed


@pytest.mark.parametrize("bad", [-1, float("nan"), float("inf"), True, None])
def test_pick_rejects_unsafe_parameters(factory, graph, bad):
    with pytest.raises(ValueError):
        with session_scope(factory) as s:
            pick_candidate(s, first_grace=0, republish_after=bad, republish_cap=900)


# --- pick order: fair and deterministic -------------------------------------------------------
def test_order_is_due_time_then_created_then_id_and_is_deterministic(factory, graph):
    ids = [new_job(factory, graph) for _ in range(6)]
    for i, j in enumerate(ids):                                 # make due times distinct and reversed
        backdate_available(factory, j, seconds=10 + i)
    expected = list(reversed(ids))                              # the oldest due time first
    got = []
    for _ in ids:
        j = pick(factory, republish_after=3600, republish_cap=3600)
        got.append(j)
        with session_scope(factory) as s:                       # announce it so it leaves the candidates
            cand = pick_candidate(s, first_grace=0, republish_after=3600, republish_cap=3600)
            mark_announced(s, cand)
    assert got == expected
    # equal due times: created_at then id decide, and the answer is the same every time
    twins = [new_job(factory, graph) for _ in range(4)]
    with session_scope(factory) as s:
        s.execute(text("SET LOCAL session_replication_role = replica"))
        s.execute(text("UPDATE job SET available_at = now() - interval '1 hour', created_at = now() - interval '2 hours' "
                       "WHERE id = ANY(:ids)"), {"ids": twins})
    expected_first = sorted(twins)[0]
    assert {pick(factory) for _ in range(5)} == {expected_first}


def test_no_job_is_starved_by_repeated_reannouncement(factory, graph):
    ids = {new_job(factory, graph) for _ in range(6)}
    seen = []
    for _ in range(18):                                         # everything is due again after every cycle
        with session_scope(factory) as s:
            seen.append(announce_next(s, first_grace=0, republish_after=0, republish_cap=0))
        time.sleep(0.01)                                        # distinct transaction timestamps (not an assertion)
    assert set(seen[:6]) == ids and len(set(seen[:6])) == 6      # the first six cycles visit each job once
    assert [seen[i:i + 6] and set(seen[i:i + 6]) for i in (6, 12)] == [ids, ids]
    assert None not in seen


# --- mark: compare-and-set --------------------------------------------------------------------
def test_a_stale_view_of_a_first_mark_loses(factory, graph):
    """Another dispatcher committed its mark after our pick's snapshot and before our lock: we hold a stale
    'never announced' observation. The mark must lose, so exactly one announcement happens."""
    jid = new_job(factory, graph)
    with session_scope(factory) as s:
        stale = pick_candidate(s, first_grace=0, republish_after=60, republish_cap=900)
    assert stale is not None and stale.seen_announced_at is None
    with session_scope(factory) as s:                            # the other dispatcher
        assert mark_announced(s, pick_candidate(s, first_grace=0, republish_after=60, republish_cap=900))
    with session_scope(factory) as s:
        assert mark_announced(s, stale) is False
    assert raw(factory, "SELECT announce_count FROM job_announcement WHERE job_id=:id", id=jid)[0][0] == 1


def test_a_stale_view_of_a_re_mark_loses(factory, graph):
    jid = new_job(factory, graph)
    backdate_available(factory, jid, seconds=100_000)
    put_announcement(factory, jid, 100, 1)
    with session_scope(factory) as s:
        stale = pick_candidate(s, first_grace=0, republish_after=60, republish_cap=900)
    assert stale is not None and stale.seen_announced_at is not None
    with session_scope(factory) as s:
        assert mark_announced(s, pick_candidate(s, first_grace=0, republish_after=60, republish_cap=900))
    with session_scope(factory) as s:
        assert mark_announced(s, stale) is False
    assert raw(factory, "SELECT announce_count FROM job_announcement WHERE job_id=:id", id=jid)[0][0] == 2


def test_a_locked_job_is_skipped_by_another_dispatcher(factory, graph):
    jid = new_job(factory, graph)
    holder = factory()
    try:
        assert pick_candidate(holder, first_grace=0, republish_after=60, republish_cap=900).job_id == jid   # holds FOR UPDATE
        with session_scope(factory) as s:
            s.execute(text("SET LOCAL lock_timeout = '2s'"))     # without SKIP LOCKED this errors instead of hanging
            assert pick_candidate(s, first_grace=0, republish_after=60, republish_cap=900) is None
    finally:
        holder.rollback()
        holder.close()
    assert pick(factory) == jid                                  # released: pickable again


def test_even_with_the_race_window_held_wide_open_each_job_is_announced_once(factory, graph):
    """Production picks and marks in ONE transaction. Here the pick and the mark are separate transactions, so
    every dispatcher works from a possibly stale observation: the worst case for the compare-and-set."""
    ids = {new_job(factory, graph) for _ in range(30)}
    wins: list[uuid.UUID] = []
    lock = threading.Lock()

    def dispatcher(_):
        for _ in range(200):
            with session_scope(factory) as s:
                cand = pick_candidate(s, first_grace=0, republish_after=3600, republish_cap=3600)
            if cand is None:
                return
            with session_scope(factory) as s:
                if mark_announced(s, cand):
                    with lock:
                        wins.append(cand.job_id)
    results = parallel(12, dispatcher)
    assert all(r is None for r in results), results
    assert len(wins) == len(set(wins)) == 30 and set(wins) == ids


def test_twelve_concurrent_dispatchers_announce_every_job_exactly_once(factory, graph):
    ids = {new_job(factory, graph) for _ in range(40)}
    claimed: list[list[uuid.UUID]] = [[] for _ in range(12)]

    def dispatcher(i):
        while True:
            with session_scope(factory) as s:
                j = announce_next(s, first_grace=0, republish_after=3600, republish_cap=3600)
            if j is None:
                return
            claimed[i].append(j)
    results = parallel(12, dispatcher)
    assert all(r is None for r in results), results
    flat = [j for part in claimed for j in part]
    assert len(flat) == len(set(flat)) == 40 and set(flat) == ids


# --- indexes and recovery ordering -------------------------------------------------------------
def test_the_new_partial_indexes_exist_with_their_predicates(factory):
    rows = {r[0]: r[1] for r in raw(factory, "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname='public'")}
    assert "'queued'" in rows["ix_job_queued_available"].split("WHERE")[1] and "(available_at, id)" in rows["ix_job_queued_available"]
    assert "'running'" in rows["ix_job_running_lease"].split("WHERE")[1] and "(lease_expires_at, id)" in rows["ix_job_running_lease"]
    assert "ix_job_announcement_announced_at" in rows


def test_find_expired_is_oldest_first_with_id_as_the_tiebreak(factory, graph):
    ids = [new_job(factory, graph) for _ in range(5)]
    for j in ids:
        with session_scope(factory) as s:
            claim(s, j, "w", 60)
    with session_scope(factory) as s:                            # identical expiry for all: only the id can order them
        s.execute(text("SET LOCAL session_replication_role = replica"))
        s.execute(text("UPDATE job SET lease_expires_at = now() - interval '1 minute' WHERE id = ANY(:ids)"), {"ids": ids})
    with session_scope(factory) as s:
        assert find_expired(s) == sorted(ids)
    set_lease(factory, ids[3], 3600)                             # an older expiry sorts first regardless of id
    with session_scope(factory) as s:
        assert find_expired(s)[0] == ids[3]
