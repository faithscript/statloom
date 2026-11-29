"""core/services/announcement.py: choose which queued job to announce next, and record that we did (Component 6).

Navigation:
  pick_candidate     the next queued job that needs announcing, in a fair deterministic order
  mark_announced     compare-and-set the announcement row; True only for the one caller that wins
  announce_next      pick + mark in the caller's transaction; the id to publish, or None

Why compare-and-set: the pick's WHERE clause depends on ANOTHER table (job_announcement). Under READ
COMMITTED a second dispatcher can commit its mark after our pick's snapshot and before we take the
row lock, and a row lock on `job` does not re-evaluate a predicate on `job_announcement`. So SKIP LOCKED
only spreads contention; correctness is the mark, which re-checks the state we saw: a first mark is
`INSERT ... ON CONFLICT DO NOTHING`, a re-mark is `UPDATE ... WHERE announced_at = <seen>`. Zero rows
means someone else announced it first.

A job "needs announcing" when it is queued, available (a fresh job additionally waits `first_grace`
seconds, so the API's own publish is the normal path), and either was never announced, or its last
announcement belongs to an earlier retry generation (announced_at < available_at), or the last
announcement is older than min(republish_cap, republish_after * 2**(announce_count - 1)). The exponent
is clamped, so no input overflows. Order: the time the job last became due (available_at, or its last
announcement if later), then created_at, then id: a job just announced goes to the back of the line.
Never commits and never talks to Kafka.
"""
import uuid
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import text
from sqlalchemy.orm import Session

MAX_EXPONENT = 20

_PICK = text(f"""
    SELECT j.id, a.announced_at AS seen, j.available_at
    FROM job j LEFT JOIN job_announcement a ON a.job_id = j.id
    WHERE j.status = 'queued'
      AND j.available_at <= now() - make_interval(secs => CASE WHEN j.attempt_count = 0 THEN :grace ELSE 0 END)
      AND (a.job_id IS NULL
           OR a.announced_at < j.available_at
           OR a.announced_at < now() - make_interval(
                secs => LEAST(CAST(:cap AS double precision),
                              CAST(:after AS double precision) * power(2, LEAST(a.announce_count - 1, {MAX_EXPONENT})))))
    ORDER BY GREATEST(j.available_at, COALESCE(a.announced_at, j.available_at)), j.created_at, j.id
    LIMIT 1
    FOR UPDATE OF j SKIP LOCKED
""")

_FIRST_MARK = text("INSERT INTO job_announcement (job_id, announced_at, announce_count) VALUES (:id, now(), 1) "
                   "ON CONFLICT (job_id) DO NOTHING RETURNING job_id")
_RE_MARK = text(
    "UPDATE job_announcement SET announced_at = now(), "
    "announce_count = CASE WHEN announced_at < :available_at THEN 1 ELSE LEAST(announce_count + 1, 1000) END "
    "WHERE job_id = :id AND announced_at = :seen RETURNING job_id")


@dataclass(frozen=True)
class Candidate:
    job_id: uuid.UUID
    seen_announced_at: datetime | None   # what the pick saw; the mark compares against it
    available_at: datetime


def _non_negative(name: str, v: float) -> float:
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not (0 <= v < float("inf")):
        raise ValueError(f"{name} must be a finite non-negative number")
    return float(v)


def pick_candidate(session: Session, *, first_grace: float, republish_after: float,
                   republish_cap: float) -> Candidate | None:
    row = session.execute(_PICK, {"grace": _non_negative("first_grace", first_grace),
                                  "after": _non_negative("republish_after", republish_after),
                                  "cap": _non_negative("republish_cap", republish_cap)}).first()
    return None if row is None else Candidate(row.id, row.seen, row.available_at)


def mark_announced(session: Session, candidate: Candidate) -> bool:
    if candidate.seen_announced_at is None:
        won = session.execute(_FIRST_MARK, {"id": candidate.job_id}).scalar()
    else:
        won = session.execute(_RE_MARK, {"id": candidate.job_id, "seen": candidate.seen_announced_at,
                                         "available_at": candidate.available_at}).scalar()
    return won is not None


def announce_next(session: Session, *, first_grace: float, republish_after: float, republish_cap: float,
                  max_tries: int = 5, progress=None) -> uuid.UUID | None:
    """Pick and mark in the caller's transaction. The returned id is the caller's to publish (after commit).
    A lost compare-and-set means another dispatcher got there first; pick again (bounded). `progress()` is called before
    each pick (the dispatcher's liveness beacon), so one call's statements never add up into a single silent stretch.
    Under heavy contention all `max_tries` can be lost and None is returned although candidates remain: the cycle then
    ends early and the next cycle picks again (a throughput limitation, not a correctness one; review finding B4)."""
    for _ in range(max_tries):
        if progress is not None:
            progress()
        cand = pick_candidate(session, first_grace=first_grace, republish_after=republish_after,
                              republish_cap=republish_cap)
        if cand is None:
            return None
        if mark_announced(session, cand):
            return cand.job_id
    return None
