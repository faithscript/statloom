"""tests/deploy/harness.py: the shared machinery of the Phase B deployment tests (image, Compose and kind tiers).

Everything here drives REAL containers and pods: the API over HTTP, Postgres through psql inside its container or pod,
Kafka through its own CLI. Nothing is mocked. Waits are bounded polls of observable or durable conditions (wait_for);
no fixed sleep decides an assertion.

Navigation:
  sh / run              subprocess helpers (no shell interpolation of values; output captured)
  Api                   the HTTP API: readiness, the job fixture (connection, fast and slow metrics, engine), submit, get
  Pg                    rows from psql (`SELECT row_to_json(...)`), for Compose (`docker compose exec`) and kind
                        (`kubectl exec postgres-0`); install_audit / install_target (test-only objects, see below)
  ComposeEnv            one throwaway Compose project: generated .env, free host ports, up/scale/kill/stop, logs
  KindEnv               a kind cluster + namespace: kubectl, pods, node-level SIGKILL, deletion, logs (also --previous);
                        full_diag saves events, the consumer group, kafka-0's log and every worker log minus dispatcher lines
  GroupWatcher          samples the consumer group (state, members, offsets/lag) and pod readiness every few seconds
  worker_events         parse a worker's JSON log lines
  Audit                 read the transition record for one job

Test-only database objects (amendment A6; never in a migration, never in production):
  * schema statloom_test_audit with table job_transition and an AFTER UPDATE trigger on job, recording every change of
    status / claimed_by / attempt_count / failure_code (heartbeats are not recorded), the old lease expiry, whether it
    had expired by the updating transaction's now() (the clock the reclaim's own WHERE clause uses), and the time;
  * database statloom_target with a read-only role and a small `obs` table: the data the test metrics read.
  Both are created inside the disposable Compose project or kind cluster of the test and disappear with it.
"""
import json
import os
import secrets
import shutil
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from tests.worker_procs import wait_for

ROOT = Path(__file__).resolve().parents[2]
DIAG_DIR = Path(os.environ.get("STATLOOM_DEPLOY_DIAG", "/tmp/statloom-deploy-diag"))


def run(cmd, *, input=None, timeout=300, check=True, env=None) -> subprocess.CompletedProcess:
    r = subprocess.run(cmd, cwd=ROOT, input=input, capture_output=True, text=True, timeout=timeout,
                       env={**os.environ, **(env or {})})
    if check and r.returncode != 0:
        raise AssertionError(f"command failed ({r.returncode}): {' '.join(map(str, cmd))[:300]}\n"
                             f"stdout: {r.stdout[-1500:]}\nstderr: {r.stderr[-1500:]}")
    return r


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def fernet_key() -> str:
    import base64
    return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()


def worker_events(text: str) -> list[dict]:
    out = []
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                out.append(json.loads(line))
            except ValueError:
                pass
    return out


# --- the API ----------------------------------------------------------------------------------------------------------
class Api:
    def __init__(self, base: str):
        self.base = base

    def call(self, method, path, body=None, headers=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method,
                                     headers={"content-type": "application/json", **(headers or {})})
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                return r.status, json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    def ready(self) -> bool:
        try:
            return self.call("GET", "/readyz")[0] == 200
        except OSError:
            return False

    def wait_ready(self, timeout=180):
        wait_for(self.ready, f"the API at {self.base} to be ready", timeout)

    def setup_fixture(self, target_host: str, target_port: int, reader_password: str) -> dict:
        """Register the test's connection (to statloom_target, read-only role), a fast and a slow metric, and the
        reference engine. Returns the ids submit() needs. Not Component 8 data: a minimal fixture."""
        tag = uuid.uuid4().hex[:6]
        s, conn = self.call("POST", "/v1/connections", {
            "name": f"target-{tag}", "type": "postgres", "secret": reader_password,
            "config": {"host": target_host, "port": target_port, "database": "statloom_target", "user": "statloom_reader"}})
        assert s == 201, (s, conn)
        ids = {"conn": conn["id"]}
        for kind, sql, params in (
                ("fast", "SELECT variant, value FROM obs", []),
                # pg_sleep in a scalar subquery: one row, joined to every obs row; the hold is a parameter (E6)
                ("slow", "SELECT variant, value FROM obs, (SELECT pg_sleep(:hold)) AS s", [{"name": "hold", "type": "number"}])):
            s, m = self.call("POST", "/v1/metrics", {"name": f"{kind}-{tag}"})
            assert s == 201, (s, m)
            s, mv = self.call("POST", f"/v1/metrics/{m['id']}/versions",
                              {"sql_template": sql, "metric_type": "continuous", "parameters": params})
            assert s == 201, (s, mv)
            ids[kind] = mv["id"]
        s, e = self.call("POST", "/v1/engines", {"name": f"ref-{tag}"})
        assert s == 201, (s, e)
        s, ev = self.call("POST", f"/v1/engines/{e['id']}/versions", {"engine_name": "reference"})
        assert s == 201, (s, ev)
        ids["engine"] = ev["id"]
        return ids

    def submit(self, fx: dict, kind: str = "fast", hold: float | None = None) -> str:
        params = {"hold": hold} if kind == "slow" else {}
        body = {"metric_version_id": fx[kind], "engine_version_id": fx["engine"], "connection_id": fx["conn"],
                "parameters": params, "engine_params": {}, "control_variant": "control"}
        s, j = self.call("POST", "/v1/jobs", body, {"Idempotency-Key": f"t-{uuid.uuid4()}"})
        assert s == 202 and j["status"] == "queued", (s, j)
        return j["id"]

    def job(self, job_id: str) -> dict:
        return self.call("GET", f"/v1/jobs/{job_id}")[1]


# --- Postgres through psql inside the container / pod -------------------------------------------------------------------
AUDIT_SQL = """
CREATE SCHEMA IF NOT EXISTS statloom_test_audit;
CREATE TABLE IF NOT EXISTS statloom_test_audit.job_transition (
  seq bigserial PRIMARY KEY, job_id uuid NOT NULL,
  old_status text, new_status text, old_claimed_by text, new_claimed_by text,
  old_attempt int, new_attempt int, new_failure_code text,
  old_lease_expires_at timestamptz, old_lease_expired boolean, txn_now timestamptz, at timestamptz NOT NULL);
CREATE OR REPLACE FUNCTION statloom_test_audit.record() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF (OLD.status, OLD.claimed_by, OLD.attempt_count, OLD.failure_code)
     IS DISTINCT FROM (NEW.status, NEW.claimed_by, NEW.attempt_count, NEW.failure_code) THEN
    INSERT INTO statloom_test_audit.job_transition (job_id, old_status, new_status, old_claimed_by, new_claimed_by,
      old_attempt, new_attempt, new_failure_code, old_lease_expires_at, old_lease_expired, txn_now, at)
    VALUES (NEW.id, OLD.status, NEW.status, OLD.claimed_by, NEW.claimed_by, OLD.attempt_count, NEW.attempt_count,
            NEW.failure_code, OLD.lease_expires_at, OLD.lease_expires_at < now(), now(), clock_timestamp());
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS zz_statloom_test_audit ON public.job;
CREATE TRIGGER zz_statloom_test_audit AFTER UPDATE ON public.job FOR EACH ROW EXECUTE FUNCTION statloom_test_audit.record();
"""


class Pg:
    """psql as the superuser of the DEVELOPMENT Postgres, inside its container or pod (no host port needed)."""

    def __init__(self, exec_prefix: list[str]):
        self.prefix = exec_prefix

    def script(self, sql: str, db: str = "statloom") -> str:
        r = run(self.prefix + ["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-U", "statloom", "-d", db], input=sql)
        return r.stdout

    def rows(self, sql: str, db: str = "statloom") -> list[dict]:
        r = run(self.prefix + ["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-U", "statloom", "-d", db,
                               "-c", f"SELECT row_to_json(t) FROM ({sql}) AS t"])
        return [json.loads(line) for line in r.stdout.splitlines() if line.strip()]

    def value(self, sql: str, db: str = "statloom"):
        rows = self.rows(f"SELECT ({sql}) AS v", db)
        return rows[0]["v"] if rows else None

    def install_audit(self) -> None:
        self.script(AUDIT_SQL)

    def install_target(self, reader_password: str, per_variant: int = 30) -> None:
        exists = self.value("SELECT count(*) FROM pg_database WHERE datname = 'statloom_target'")
        if not exists:
            self.script(f"CREATE ROLE statloom_reader LOGIN PASSWORD '{reader_password}';\n"
                        "CREATE DATABASE statloom_target;\n")
        self.script("CREATE TABLE IF NOT EXISTS obs (id serial PRIMARY KEY, variant text NOT NULL, value double precision NOT NULL);\n"
                    "TRUNCATE obs;\n"
                    f"INSERT INTO obs (variant, value) SELECT 'control', 10 + (i % 7) * 0.5 FROM generate_series(1, {per_variant}) i;\n"
                    f"INSERT INTO obs (variant, value) SELECT 'treatment', 11 + (i % 5) * 0.5 FROM generate_series(1, {per_variant}) i;\n"
                    "GRANT SELECT ON obs TO statloom_reader;\n", db="statloom_target")

    def job(self, job_id: str) -> dict:
        r = self.rows("SELECT id::text, status, claimed_by, attempt_count, failure_code, "
                      "lease_expires_at > now() AS lease_valid, "
                      "(SELECT count(*) FROM result WHERE job_id = j.id) AS results "
                      f"FROM job j WHERE id = '{uuid.UUID(job_id)}'")
        return r[0] if r else {}

    def audit(self, job_id: str) -> list[dict]:
        return self.rows("SELECT seq, old_status, new_status, old_claimed_by, new_claimed_by, old_attempt, new_attempt, "
                         "new_failure_code, old_lease_expired, at::text AS at "
                         f"FROM statloom_test_audit.job_transition WHERE job_id = '{uuid.UUID(job_id)}' ORDER BY seq")

    def ops(self, name: str) -> list[dict]:
        """Run one named query from ops/job_queries.sql (the operator's own file) and return its rows."""
        from tests.invariants.test_ops_queries import load_queries
        return self.rows(load_queries()[name])

    def active_metric_queries(self) -> int:
        """Connector sessions executing in the target database right now. The connector reads through a server-side
        cursor, so the active statement is `FETCH FORWARD ... FROM "q_..."` (not the metric's SQL text)."""
        return int(self.value("SELECT count(*) FROM pg_stat_activity WHERE datname = 'statloom_target' "
                              "AND application_name = 'statloom-connector' AND state = 'active'"))


def save_diag(name: str, text: str) -> Path:
    DIAG_DIR.mkdir(parents=True, exist_ok=True)
    p = DIAG_DIR / f"{time.strftime('%Y%m%d-%H%M%S')}-{name}.txt"
    p.write_text(text)
    return p


# --- Compose -----------------------------------------------------------------------------------------------------------
class ComposeEnv:
    """One throwaway Compose project (its own name, generated secrets, free host ports). Always call down()."""

    def __init__(self, extra_env: dict | None = None):
        self.project = f"statloom-t{uuid.uuid4().hex[:8]}"
        self.api_port, self.pg_port, self.kafka_port = free_port(), free_port(), free_port()
        self.pg_password = secrets.token_hex(12)
        self.reader_password = secrets.token_hex(12)
        self.env_file = Path(DIAG_DIR / f"{self.project}.env")
        DIAG_DIR.mkdir(parents=True, exist_ok=True)
        lines = {"POSTGRES_USER": "statloom", "POSTGRES_PASSWORD": self.pg_password, "POSTGRES_DB": "statloom",
                 "STATLOOM_SECRET_KEY": fernet_key(), "API_PORT": self.api_port, "POSTGRES_HOST_PORT": self.pg_port,
                 "KAFKA_HOST_PORT": self.kafka_port, **(extra_env or {})}
        self.env_file.write_text("".join(f"{k}={v}\n" for k, v in lines.items()))
        self.api = Api(f"http://127.0.0.1:{self.api_port}")
        self.pg = Pg(["docker", "compose", "-p", self.project, "--env-file", str(self.env_file), "exec", "-T", "postgres"])

    def dc(self, *args, timeout=600, check=True):
        return run(["docker", "compose", "-p", self.project, "--env-file", str(self.env_file), *args], timeout=timeout,
                   check=check)

    def up(self, workers: int = 1):
        self.dc("up", "-d", "--scale", f"worker={workers}", timeout=900)
        self.api.wait_ready()

    def scale(self, workers: int):
        self.dc("up", "-d", "--no-recreate", "--scale", f"worker={workers}", timeout=600)

    def worker_containers(self, all_states=False) -> list[str]:
        args = ["ps", "-q", "worker"] + (["-a"] if all_states else [])
        return [c for c in self.dc(*args).stdout.split() if c]

    def inspect(self, cid: str) -> dict:
        return json.loads(run(["docker", "inspect", cid]).stdout)[0]

    def logs(self, cid: str) -> str:
        r = run(["docker", "logs", cid], check=False)
        return r.stdout + r.stderr

    def container_of_worker(self, worker_id: str) -> str:
        host = worker_id.split("-")[0]                     # Compose: the hostname is the container's short id
        for c in self.worker_containers(all_states=True):
            if c.startswith(host):
                return c
        raise AssertionError(f"no worker container has hostname {host}")

    def worker_ids(self) -> dict[str, list[str]]:
        """container id -> worker ids it logged (a restarted container logs a new identity)."""
        return {c: [e["worker"] for e in worker_events(self.logs(c)) if e.get("message") == "worker_started"]
                for c in self.worker_containers(all_states=True)}

    def ready_workers(self) -> int:
        n = 0
        for c in self.worker_containers():
            r = run(["docker", "exec", c, "python", "-c",
                     "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8081/readyz',timeout=2).status)"],
                    check=False, timeout=30)
            n += r.stdout.strip() == "200"
        return n

    def kafka(self, *cmd) -> str:
        return self.dc("exec", "-T", "kafka", *cmd, timeout=120).stdout

    def group_members(self) -> list[dict]:
        out = self.kafka("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe",
                         "--group", "statloom-workers", "--members", "--verbose")
        return parse_members(out)

    def lag(self) -> int:
        out = self.kafka("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe",
                         "--group", "statloom-workers")
        return parse_lag(out)

    def diag(self) -> str:
        parts = [self.dc("ps", "-a", check=False).stdout]
        for c in self.worker_containers(all_states=True):
            parts.append(f"--- worker {c}\n" + self.logs(c)[-4000:])
        return "\n".join(parts)

    def down(self):
        self.dc("down", "-v", "--remove-orphans", "-t", "5", check=False, timeout=300)
        self.env_file.unlink(missing_ok=True)


def parse_members(out: str) -> list[dict]:
    """kafka-consumer-groups --members --verbose -> [{consumer, client, partitions:[...]}]"""
    members = []
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[0] == "statloom-workers":
            assignment = " ".join(parts[5:])         # GROUP CONSUMER-ID HOST CLIENT-ID #PARTITIONS ASSIGNMENT
            partitions = []
            if "(" in assignment:
                inner = assignment[assignment.index("(") + 1:assignment.rindex(")")]
                partitions = [int(x) for x in inner.split(",") if x.strip().isdigit()]
            members.append({"consumer": parts[1], "partitions": partitions})
    return members


def parse_lag(out: str) -> int:
    total = 0
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[0] == "statloom-workers" and parts[5].isdigit():
            total += int(parts[5])
    return total


# --- kind ----------------------------------------------------------------------------------------------------------------
class KindEnv:
    """A kind cluster with Statloom deployed in namespace statloom (scripts/k8s/up.sh + deploy.sh)."""

    def __init__(self, cluster: str, api_port: int):
        self.cluster, self.ctx, self.node = cluster, f"kind-{cluster}", f"{cluster}-control-plane"
        self.api = Api(f"http://127.0.0.1:{api_port}")
        self.pg = Pg(["kubectl", "--context", self.ctx, "-n", "statloom", "exec", "-i", "postgres-0", "--"])
        self.reader_password = secrets.token_hex(12)

    def k(self, *args, timeout=300, check=True, input=None):
        return run(["kubectl", "--context", self.ctx, "-n", "statloom", *args], timeout=timeout, check=check, input=input)

    def kj(self, *args) -> dict:
        return json.loads(self.k(*args, "-o", "json").stdout)

    def node_sh(self, script: str, check=True) -> str:
        return run(["docker", "exec", self.node, "sh", "-c", script], check=check).stdout

    def worker_pods(self, running_only=True) -> list[dict]:
        items = self.kj("get", "pods", "-l", "app.kubernetes.io/component=worker")["items"]
        return [p for p in items if not running_only or (p["status"].get("phase") == "Running"
                                                          and not p["metadata"].get("deletionTimestamp"))]

    def ready_workers(self) -> int:
        n = 0
        for p in self.worker_pods():
            conds = {c["type"]: c["status"] for c in p["status"].get("conditions", [])}
            n += conds.get("Ready") == "True"
        return n

    def scale(self, n: int):
        self.k("scale", "deployment/worker", f"--replicas={n}")

    def wait_workers_ready(self, n: int, timeout=240):
        wait_for(lambda: self.ready_workers() == n and len(self.worker_pods()) == n, f"{n} ready worker pods", timeout,
                 diag=self.diag)

    @staticmethod
    def pod_of_worker(worker_id: str) -> str:
        return worker_id.rsplit("-", 2)[0]                 # {pod name}-{pid}-{8 hex}

    def container_status(self, pod: str) -> dict:
        return self.kj("get", "pod", pod)["status"]["containerStatuses"][0]

    def container_id(self, pod: str) -> str:
        return self.container_status(pod)["containerID"].split("://", 1)[1]

    def worker_host_pid(self, pod: str) -> int:
        """The host (node) PID of the worker's Python process: the child of the container's init (tini)."""
        cid = self.container_id(pod)
        init = json.loads(self.node_sh(f"crictl inspect {cid}"))["info"]["pid"]
        child = self.node_sh(f"cat /proc/{init}/task/{init}/children").split()
        assert len(child) == 1, f"expected tini to have exactly one child, found {child}"
        cmd = self.node_sh(f"tr '\\0' ' ' < /proc/{child[0]}/cmdline")
        assert "core.worker.main" in cmd, cmd
        return int(child[0])

    def sigkill_worker(self, pod: str) -> int:
        """SIGKILL the worker's Python process from the NODE's PID namespace: no handler can run, no SIGTERM first
        (unlike `kubectl delete --force`, which experiment E4 showed still sends SIGTERM). Returns the killed pid."""
        pid = self.worker_host_pid(pod)
        self.node_sh(f"kill -KILL {pid}")
        return pid

    def logs(self, pod: str, previous=False) -> str:
        args = ["logs", pod] + (["--previous"] if previous else [])
        return self.k(*args, check=False).stdout

    def follow(self, pod: str) -> "LogFollower":
        return LogFollower(["kubectl", "--context", self.ctx, "-n", "statloom", "logs", "-f", pod])

    def kafka(self, *cmd) -> str:
        return self.k("exec", "kafka-0", "--", *cmd, timeout=120).stdout

    def group_members(self) -> list[dict]:
        return parse_members(self.kafka("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
                                        "--describe", "--group", "statloom-workers", "--members", "--verbose"))

    def lag(self) -> int:
        return parse_lag(self.kafka("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
                                    "--describe", "--group", "statloom-workers"))

    def restart_counts(self, component: str) -> dict[str, int]:
        items = self.kj("get", "pods", "-l", f"app.kubernetes.io/component={component}")["items"]
        return {p["metadata"]["name"]: sum(c.get("restartCount", 0) for c in p["status"].get("containerStatuses", []))
                for p in items}

    def diag(self) -> str:
        """A short summary for the failure message, ending with the path of the full diagnostics it also saves (last,
        so a caller that keeps only the tail still has it)."""
        parts = [self.k("get", "pods", "-o", "wide", check=False).stdout,
                 self.k("get", "events", "--sort-by=.lastTimestamp", check=False).stdout[-3000:]]
        for p in self.worker_pods(running_only=False):
            n = p["metadata"]["name"]
            parts.append(f"--- {n}\n" + self.logs(n)[-3000:])
        parts.append(f"full diagnostics: {self.full_diag('failure')}")
        return "\n".join(parts)

    def group_snapshot(self) -> str:
        """The consumer group's state, members with their partitions, and per-partition offsets and lag, plus pod
        readiness. Never raises: while Kafka is down the CLI's error text is the snapshot."""
        cli = ["exec", "kafka-0", "--", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
               "--describe", "--group", "statloom-workers"]
        out = [self.k("get", "pods", "-o", "wide", check=False, timeout=30).stdout]
        for extra in (["--state"], ["--members", "--verbose"], []):
            r = self.k(*cli, *extra, check=False, timeout=60)
            out.append(r.stdout + r.stderr[-500:])
        return "\n".join(out)

    def worker_logs_without_dispatcher(self) -> str:
        """Every worker pod's whole log (and its previous container's, after a restart), except the dispatcher's JSON
        lines: those filled the truncated output of the K9 failure and hid the consumer's events."""
        parts = []
        for p in self.worker_pods(running_only=False):
            n = p["metadata"]["name"]
            restarted = sum(c.get("restartCount", 0) for c in p["status"].get("containerStatuses", [])) > 0
            for previous in ([True, False] if restarted else [False]):
                kept = [line for line in self.logs(n, previous=previous).splitlines() if not _is_dispatcher(line)]
                parts.append(f"--- {n}{' (previous container)' if previous else ''}\n" + "\n".join(kept))
        return "\n".join(parts)

    def full_diag(self, name: str) -> Path:
        """Save everything needed to tell a consumer defect from a group or timing problem; returns the file."""
        return save_diag(f"k8s-{name}", "\n".join([
            "=== events", self.k("get", "events", "--sort-by=.lastTimestamp", check=False).stdout,
            "=== consumer group", self.group_snapshot(),
            "=== kafka-0 log (last 3000 lines)", self.k("logs", "kafka-0", "--tail=3000", check=False).stdout,
            "=== worker logs (dispatcher lines removed)", self.worker_logs_without_dispatcher()]))


def _is_dispatcher(line: str) -> bool:
    try:
        return json.loads(line).get("logger") == "statloom.worker.dispatcher"
    except (ValueError, AttributeError):
        return False                                        # not a JSON object: keep it (e.g. a traceback)


class GroupWatcher:
    """Appends KindEnv.group_snapshot() to a file every `interval` seconds from a background thread, so a failure shows
    how group membership, assignment, lag and readiness evolved, not one final snapshot. Use as a context manager."""

    def __init__(self, env: "KindEnv", name: str, interval: float = 5.0):
        DIAG_DIR.mkdir(parents=True, exist_ok=True)
        self.path = DIAG_DIR / f"{time.strftime('%Y%m%d-%H%M%S')}-{name}-group.log"
        self._env, self._interval = env, interval
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"group-watch-{name}", daemon=True)

    def __enter__(self) -> "GroupWatcher":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join(120)

    def _run(self) -> None:
        with open(self.path, "a") as f:
            while not self._stop.is_set():
                f.write(f"=== {time.strftime('%H:%M:%S')}\n{self._env.group_snapshot()}\n")
                f.flush()
                self._stop.wait(self._interval)


class LogFollower:
    """`kubectl logs -f` into a file, started BEFORE a pod is deleted so its last lines are kept."""

    def __init__(self, cmd):
        self.path = DIAG_DIR / f"follow-{uuid.uuid4().hex[:8]}.log"
        DIAG_DIR.mkdir(parents=True, exist_ok=True)
        self._f = open(self.path, "w")
        self.p = subprocess.Popen(cmd, stdout=self._f, stderr=subprocess.STDOUT)

    def text(self) -> str:
        if not self._f.closed:
            self._f.flush()
        return self.path.read_text()

    def events(self) -> list[dict]:
        return worker_events(self.text())

    def wait_ended(self, timeout=120):
        try:
            self.p.wait(timeout)
        except subprocess.TimeoutExpired:
            self.p.kill()
        self._f.close()


def docker_available() -> bool:
    return bool(shutil.which("docker")) and subprocess.run(["docker", "info"], capture_output=True).returncode == 0


class Audit:
    """The transition record of one job, with the questions the crash tests ask of it."""

    def __init__(self, rows: list[dict]):
        self.rows = rows

    def reclaims(self) -> list[dict]:
        return [r for r in self.rows if r["old_status"] == "running" and r["new_status"] == "running"
                and r["old_claimed_by"] != r["new_claimed_by"]]

    def shutdown_releases(self, worker: str) -> list[dict]:
        return [r for r in self.rows if r["old_status"] == "running" and r["new_status"] == "failed"
                and r["new_failure_code"] == "worker_shutdown" and r["old_claimed_by"] == worker]

    def completion(self) -> dict | None:
        done = [r for r in self.rows if r["new_status"] == "succeeded"]
        return done[-1] if done else None

    def __str__(self):
        return "\n".join(f"  {r['seq']}: {r['old_status']}->{r['new_status']} {r['old_claimed_by']}->{r['new_claimed_by']} "
                         f"attempt {r['old_attempt']}->{r['new_attempt']} code={r['new_failure_code']} "
                         f"old_lease_expired={r['old_lease_expired']} at={r['at']}" for r in self.rows)
