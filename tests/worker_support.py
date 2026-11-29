"""tests/worker_support.py: shared helpers for the Component 6 worker tests (test code only).

Navigation:
  FakeClock           a controllable monotonic clock
  Faults / faulty_factory   a session factory whose commit really commits and then raises (or raises instead)
  recording_factory   a session factory that reports the job's status after every commit (to catch a visible gap)
  seed_obs            a table of observations in the stand-in user database
  build_world         a metric + engine + connection pointing at that table, and a way to submit jobs
  claim_attempt       claim a job and return the Attempt the pipeline needs
  oracle              what run_engine produces directly over the same rows
"""
import math
import uuid
from dataclasses import dataclass
from typing import Any

from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from core.db.session import session_scope
from core.engines import PinnedEngine, create_engine as create_engine_instance, run_engine, to_json
from core.metrics import MetricType, ParamSpec, ParamType
from core.services.connections import create_connection
from core.services.engine_registry import create_engine_entry, register_engine_version
from core.services.job_state import claim
from core.services.job_submission import submit_job
from core.services.metric_registry import create_metric, register_metric_version
from core.worker.pipeline import Attempt

DEFAULT_SQL = "SELECT variant, value FROM obs WHERE id <= :n"
DEFAULT_PARAMS = {"n": 1_000_000}


class FakeClock:
    def __init__(self, t: float = 5000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t

    def advance(self, s: float) -> None:
        self.t += s


LOST_ACK = OperationalError("COMMIT", None, Exception("server closed the connection unexpectedly"),
                            connection_invalidated=True)


class Faults:
    """One-shot controller: the next commit is 'after' (really commits, then raises) or 'before' (rolls back, raises)."""
    def __init__(self):
        self.mode: str | None = None
        self.skip = 0                      # let this many commits through first (e.g. reads that precede the write)
        self.fired = 0

    def arm(self, mode: str, skip: int = 0) -> None:
        self.mode, self.skip = mode, skip


def faulty_factory(engine, faults: Faults):
    class FaultySession(Session):
        def commit(self):
            if faults.mode is not None and faults.skip > 0:
                faults.skip -= 1
                return super().commit()
            mode, faults.mode = faults.mode, None
            if mode == "before":
                faults.fired += 1
                self.rollback()
                raise LOST_ACK
            super().commit()
            if mode == "after":
                faults.fired += 1
                raise LOST_ACK
    return sessionmaker(engine, class_=FaultySession, expire_on_commit=False, autoflush=False)


def recording_factory(engine, probe):
    """After every successful commit, call probe(): lets a test see each durable state a writer passes through."""
    class RecordingSession(Session):
        def commit(self):
            super().commit()
            probe()
    return sessionmaker(engine, class_=RecordingSession, expire_on_commit=False, autoflush=False)


def seed_obs(user_db: dict, per_variant: int = 30, local_role: bool = True) -> None:
    eng = user_db["engine"]
    with eng.connect() as c:
        c.execute(text("CREATE TABLE obs (id serial PRIMARY KEY, variant text NOT NULL, value double precision NOT NULL)"))
        for i in range(per_variant):
            c.execute(text("INSERT INTO obs (variant, value) VALUES ('control', :v), ('treatment', :w)"),
                      {"v": 10.0 + (i % 7) * 0.5, "w": 11.0 + (i % 5) * 0.5})
        try:
            c.execute(text("GRANT SELECT ON obs TO app_user"))
        except Exception:  # noqa: BLE001  (no such role on a user-supplied server)
            pass


@dataclass
class World:
    factory: Any
    metric_version: uuid.UUID
    engine_version: uuid.UUID
    connection: uuid.UUID
    user_db: dict
    counter: int = 0

    def submit(self, **over) -> uuid.UUID:
        self.counter += 1
        req = dict(metric_version_id=self.metric_version, engine_version_id=self.engine_version,
                   connection_id=self.connection, parameters=dict(DEFAULT_PARAMS), engine_params={},
                   control_variant="control", idempotency_key=f"w-{uuid.uuid4()}")
        req.update(over)
        with session_scope(self.factory) as s:
            job, _ = submit_job(s, **req)
            return job.id


def build_world(factory, user_db: dict, *, sql: str = DEFAULT_SQL, engine_name: str = "reference",
                secret: str | None = None, user: str | None = None, port: int | None = None,
                specs=None, metric_type=MetricType.CONTINUOUS) -> World:
    config = {"host": user_db["host"], "port": port or user_db["port"], "database": user_db["database"],
              "user": user or user_db["user"]}
    specs = specs if specs is not None else [ParamSpec(name="n", type=ParamType.INTEGER)]
    with session_scope(factory) as s:
        conn = create_connection(s, f"c-{uuid.uuid4().hex[:6]}", "postgres", config, SecretStr(secret or user_db["password"]))
        metric = create_metric(s, f"m-{uuid.uuid4().hex[:6]}")
        mv, _ = register_metric_version(s, metric.id, sql, specs, metric_type)
        eng = create_engine_entry(s, f"e-{uuid.uuid4().hex[:6]}")
        ev, _ = register_engine_version(s, eng.id, engine_name)
        return World(factory, mv.id, ev.id, conn.id, user_db)


def claim_attempt(factory, job_id, worker: str = "w1", lease: float = 60.0, clock=None, ref=None) -> Attempt:
    sent = clock() if clock else 0.0
    with session_scope(factory) as s:
        job = claim(s, job_id, worker, lease)
    return Attempt(job_id, worker, job.attempt_count, job.max_attempts, sent, ref=ref)


def oracle(user_db: dict, n: int = 1_000_000, control: str = "control") -> dict:
    with user_db["engine"].connect() as c:
        res = c.execute(text("SELECT variant, value FROM obs WHERE id <= :n"), {"n": n})
        cols, rows = tuple(res.keys()), [tuple(r) for r in res.all()]
    return to_json(run_engine(create_engine_instance("reference"), PinnedEngine("reference", "1.0.0"),
                              MetricType.CONTINUOUS, cols, rows, control, {}))


def close(a: Any, b: Any, path: str = "") -> None:
    """Deep equality with float tolerance (JSON round trips may change the last digit)."""
    if isinstance(a, dict):
        assert isinstance(b, dict) and a.keys() == b.keys(), path
        for k in a:
            close(a[k], b[k], f"{path}.{k}")
    elif isinstance(a, (list, tuple)):
        assert len(a) == len(b), path
        for i, (x, y) in enumerate(zip(a, b)):
            close(x, y, f"{path}[{i}]")
    elif isinstance(a, float) or isinstance(b, float):
        assert math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-12), (path, a, b)
    else:
        assert a == b, (path, a, b)
