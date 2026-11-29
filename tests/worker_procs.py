"""tests/worker_procs.py: start, steer, signal and inspect real worker PROCESSES (test code).

Navigation:
  fast_env     environment with small timings so lease expiry, heartbeats and shutdown happen in seconds (validated by the
               same WorkerSettings rules as production: nothing here bypasses them)
  Proc         one `python -m tests.worker_harness` process: markers, signals, health probes, logs
  wait_for     poll a condition with a diagnostic message on timeout (no fixed sleeps decide an assertion)
"""
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(cond, what, timeout=60.0, diag=lambda: ""):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        v = cond()
        if v:
            return v
        time.sleep(0.05)
    pytest.fail(f"timed out waiting for {what}. {diag()}")


FAST = {
    "WORKER_LEASE_SECONDS": "6", "WORKER_HEARTBEAT_SECONDS": "2",
    "WORKER_PG_CONNECT_TIMEOUT_SECONDS": "0.5", "WORKER_PG_STATEMENT_TIMEOUT_SECONDS": "0.5",
    "WORKER_PG_OUTCOME_STATEMENT_TIMEOUT_SECONDS": "2",
    "WORKER_RECOVERY_INTERVAL_SECONDS": "1", "WORKER_RECOVERY_CYCLE_BUDGET_SECONDS": "2",
    "WORKER_DISPATCH_INTERVAL_SECONDS": "1", "WORKER_DISPATCH_CYCLE_BUDGET_SECONDS": "2", "PUBLISH_TIMEOUT_SECONDS": "1",
    "WORKER_FIRST_ANNOUNCE_GRACE_SECONDS": "2", "WORKER_REPUBLISH_AFTER_SECONDS": "5", "WORKER_REPUBLISH_CAP_SECONDS": "5",
    "WORKER_RETRY_BASE_SECONDS": "0.5", "WORKER_RETRY_CAP_SECONDS": "1",
    "WORKER_COMMIT_BUDGET_SECONDS": "2", "WORKER_RECONCILE_BUDGET_SECONDS": "6",
    "WORKER_SHUTDOWN_GRACE_SECONDS": "3", "WORKER_RELEASE_BUDGET_SECONDS": "2", "WORKER_CLEANUP_BUDGET_SECONDS": "2",
    "WORKER_JOB_MAX_RUNTIME_SECONDS": "600", "WORKER_LIVENESS_STALL_SECONDS": "30", "WORKER_READINESS_CHECK_SECONDS": "1",
    "WORKER_QUERY_TIMEOUT_SECONDS": "10", "LOG_LEVEL": "INFO",
}


def fast_env(database_url: str, bootstrap: str, topic: str, partitions: int = 6, **over) -> dict:
    env = {**os.environ, **FAST, "DATABASE_URL": database_url, "KAFKA_BOOTSTRAP_SERVERS": bootstrap,
           "KAFKA_JOBS_TOPIC": topic, "KAFKA_JOBS_PARTITIONS": str(partitions), "PYTHONUNBUFFERED": "1"}
    env.update({k: str(v) for k, v in over.items()})
    return env


class Proc:
    def __init__(self, env: dict, *, hooks=None, dispatcher=True, recovery=True, group="g", ledger=None, name="w",
                 module="tests.worker_harness"):
        self.dir = tempfile.mkdtemp(prefix="statloom_proc_")
        self.port = free_port()
        self.name = name
        plan = {"hooks": hooks or {}, "dispatcher": dispatcher, "recovery": recovery, "group": group,
                "marker_dir": self.dir, "ledger": ledger}
        plan_path = os.path.join(self.dir, "plan.json")
        json.dump(plan, open(plan_path, "w"))
        self.out_path = os.path.join(self.dir, "out.log")
        self._out = open(self.out_path, "w")
        env = {**env, "WORKER_TEST_PLAN": plan_path, "WORKER_HEALTH_PORT": str(self.port)}
        self.popen = subprocess.Popen([sys.executable, "-m", module], cwd=ROOT, env=env, stdout=self._out,
                                      stderr=subprocess.STDOUT)

    # markers
    def reached(self, step: str) -> bool:
        return os.path.exists(os.path.join(self.dir, f"{step}.reached"))

    def wait_reached(self, step: str, timeout=90.0):
        wait_for(lambda: self.reached(step), f"{self.name} to reach step {step}", timeout, self.diag)

    def release(self, step: str) -> None:
        open(os.path.join(self.dir, f"{step}.go"), "w").write("go")

    # signals
    def kill9(self):
        self.popen.send_signal(signal.SIGKILL)
        return self.popen.wait(30)

    def term(self):
        self.popen.send_signal(signal.SIGTERM)

    def stop_signal(self):
        self.popen.send_signal(signal.SIGSTOP)

    def cont(self):
        self.popen.send_signal(signal.SIGCONT)

    def wait(self, timeout=60.0) -> int:
        try:
            return self.popen.wait(timeout)
        except subprocess.TimeoutExpired:
            pytest.fail(f"{self.name} did not exit within {timeout}s. {self.diag()}")

    @property
    def alive(self) -> bool:
        return self.popen.poll() is None

    # health
    def http(self, path: str):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=3) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()
        except (urllib.error.URLError, OSError, ConnectionError):
            return None, b""

    def logs(self) -> str:
        self._out.flush()
        return Path(self.out_path).read_text()

    def events(self) -> list[dict]:
        out = []
        for line in self.logs().splitlines():
            try:
                out.append(json.loads(line))
            except ValueError:
                pass
        return out

    def diag(self) -> str:
        return f"[{self.name} alive={self.alive} code={self.popen.poll()}] log tail: ...{self.logs()[-1500:]}"

    def cleanup(self):
        if self.alive:
            self.popen.send_signal(signal.SIGCONT)
            self.popen.kill()
            self.popen.wait(10)
        self._out.close()


def cleanup_all(procs):
    for p in procs:
        p.cleanup()
