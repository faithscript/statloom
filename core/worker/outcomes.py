"""core/worker/outcomes.py: the worker's outcome writes. Each is ONE short transaction on the fence.

Navigation:
  write_complete   result + succeeded (complete_job)
  write_fail       fail_job, and (if a retry is scheduled) requeue with a delay: the same transaction
  write_release    fenced fail-and-requeue(0) with a worker-side reason code (shutdown, lost lease)

A write raises StaleClaim when the fence refuses (zero rows: nothing was stored). Wrapping these in
reconcile.run_outcome makes a lost acknowledgement safe. The fail and the requeue are one transaction so no
observer ever sees a `failed` job that is about to retry (B10).
"""
import uuid
from typing import Any

from core.db.session import session_scope
from core.services.job_state import fail_job, requeue
from core.services.result_store import complete_job
from core.worker.retry import Failure

RELEASE_MESSAGES = {
    "worker_shutdown": "the worker stopped before the job finished; it will run again",
    "lease_lost": "the worker could not keep its claim on the job; it will run again",
}


def write_complete(factory, job_id: uuid.UUID, worker: str, attempt: int, output: dict[str, Any]):
    with session_scope(factory) as s:
        return complete_job(s, job_id, worker, attempt, output)


def write_fail(factory, job_id: uuid.UUID, worker: str, attempt: int, failure: Failure, retry_delay_seconds: float | None):
    """`retry_delay_seconds=None` is a terminal failure; a number schedules a retry after that delay."""
    with session_scope(factory) as s:
        job = fail_job(s, job_id, worker, attempt, failure.code, failure.message)
        if retry_delay_seconds is not None:
            queued = requeue(s, job_id, retry_delay_seconds)
            if queued is None:                         # attempts exhausted after all: stay failed
                return job
            return queued
        return job


def write_release(factory, job_id: uuid.UUID, worker: str, attempt: int, code: str):
    if code not in RELEASE_MESSAGES:
        raise ValueError("unknown release code")
    with session_scope(factory) as s:
        fail_job(s, job_id, worker, attempt, code, RELEASE_MESSAGES[code])
        return requeue(s, job_id, 0)
