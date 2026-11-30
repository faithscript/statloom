"""Phase B image tier (I1-I7): the worker and API images, built from the real Dockerfiles and run with Docker.

Navigation:
  I1  non-root (UID 10001), /app holds only what the Dockerfile copies, no dev dependency, nothing private
  I2  configuration errors exit 1 within seconds, naming the variable and never the value (through tini)
  I3  installed distributions == uv.lock's runtime closure for linux (name and version), nothing more
  I4  SIGTERM with dependencies unreachable: live (/healthz 200) and not ready (/readyz 503) before, exit 0 after,
      shutdown_complete logged
  I5  SIGTERM during start-up (before the worker's handler exists) ends the container promptly with tini; the same
      signal is DROPPED when Python is PID 1 (the control that shows the window is real: experiment E1)
  I7  the build context sent to the daemon (not just the image) holds only the allowlisted files
"""
import json
import re
import subprocess
import time
import tomllib

import pytest

from tests.deploy.harness import ROOT, docker_available, fernet_key, run, worker_events
from tests.worker_procs import wait_for

pytestmark = pytest.mark.deploy_image
WORKER, API = "statloom-worker:itest", "statloom-api:itest"
DEAD = {"DATABASE_URL": "postgresql+psycopg://u:p@127.0.0.1:1/db", "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:1"}


@pytest.fixture(scope="module")
def images():
    if not docker_available():
        pytest.fail("the image tier needs a running Docker daemon", pytrace=False)
    run(["docker", "build", "-q", "-f", "docker/Dockerfile.worker", "-t", WORKER, "."], timeout=900)
    run(["docker", "build", "-q", "-f", "docker/Dockerfile.api", "-t", API, "."], timeout=900)
    yield
    run(["docker", "image", "rm", WORKER, API], check=False)


def env_args(env: dict) -> list[str]:
    out = []
    for k, v in env.items():
        out += ["-e", f"{k}={v}"]
    return out


def state(cid):
    s = json.loads(run(["docker", "inspect", cid]).stdout)[0]["State"]
    return s["Running"], s["ExitCode"]


# --- I1 ----------------------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("image, app_entries", [(WORKER, ["core"]), (API, ["alembic.ini", "core"])])
def test_i1_non_root_minimal_and_nothing_private(images, image, app_entries):
    assert run(["docker", "run", "--rm", "--entrypoint", "id", image, "-u"]).stdout.strip() == "10001"
    assert run(["docker", "run", "--rm", "--entrypoint", "ls", image, "-A", "/app"]).stdout.split() == app_entries
    found = run(["docker", "run", "--rm", "--entrypoint", "sh", image, "-c",
                 "find /app -name '*.md' -o -name '.env*' -o -name '.doc-backups' -o -name 'v1' -o -name 'tests' "
                 "-o -name 'research' -o -name '__pycache__' -o -name '*.pyc'"]).stdout.split()
    assert found == [], found
    assert run(["docker", "run", "--rm", "--entrypoint", "python", image, "-c", "import pytest"], check=False).returncode != 0
    cfg = json.loads(run(["docker", "image", "inspect", image]).stdout)[0]["Config"]
    assert cfg["Entrypoint"] == ["/usr/local/bin/tini", "--"] and cfg["User"] == "10001:10001"
    assert not any(k.split("=")[0] in ("DATABASE_URL", "STATLOOM_SECRET_KEY") for k in cfg.get("Env") or [])


# --- I2 ----------------------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("env, variable, value", [
    ({"STATLOOM_SECRET_KEY": "x" * 44, "KAFKA_BOOTSTRAP_SERVERS": "k:9092"}, "DATABASE_URL", None),
    ({**DEAD, "WORKER_LEASE_SECONDS": "not-a-number-7741"}, "WORKER_LEASE_SECONDS", "not-a-number-7741"),
])
def test_i2_configuration_errors_exit_1_naming_the_variable_not_the_value(images, env, variable, value):
    env = {"STATLOOM_SECRET_KEY": fernet_key(), **env}
    t0 = time.monotonic()
    r = run(["docker", "run", "--rm", *env_args(env), WORKER], check=False, timeout=60)
    assert r.returncode == 1, (r.returncode, r.stderr[-500:])
    assert time.monotonic() - t0 < 30
    out = r.stdout + r.stderr
    assert variable in out
    if value:
        assert value not in out


# --- I3 ----------------------------------------------------------------------------------------------------------------------
def runtime_closure() -> dict[str, str]:
    """uv.lock's runtime dependency closure of the project for linux/CPython 3.12 (markers evaluated): name -> version."""
    from packaging.markers import Marker
    lock = tomllib.loads((ROOT / "uv.lock").read_text())
    pkgs = {p["name"]: p for p in lock["package"]}
    env = {"sys_platform": "linux", "platform_system": "Linux", "os_name": "posix", "python_version": "3.12",
           "python_full_version": "3.12.12", "implementation_name": "cpython", "platform_python_implementation": "CPython",
           "platform_machine": "aarch64", "extra": ""}
    root = next(p for p in lock["package"] if p["name"] == "statloom")
    seen, todo = {}, [d for d in root.get("dependencies", [])]
    while todo:
        d = todo.pop()
        if "marker" in d and not Marker(d["marker"]).evaluate(env):
            continue
        name = d["name"]
        if name in seen:
            continue
        p = pkgs[name]
        seen[name] = p["version"]
        todo += p.get("dependencies", [])
        for extra in d.get("extra", []):
            todo += p.get("optional-dependencies", {}).get(extra, [])
    return seen


@pytest.mark.parametrize("image", [WORKER, API])
def test_i3_installed_distributions_are_exactly_the_locked_runtime_closure(images, image):
    out = run(["docker", "run", "--rm", "--entrypoint", "python", image, "-c",
               "import importlib.metadata as m, json; print(json.dumps({d.metadata['Name']: d.version for d in m.distributions()}))"]).stdout
    norm = lambda n: re.sub(r"[-_.]+", "-", n).lower()                     # noqa: E731
    installed = {norm(k): v for k, v in json.loads(out).items()}
    expected = {norm(k): v for k, v in runtime_closure().items()}
    for tool in ("pip", "setuptools", "wheel"):                            # the base image's own tooling
        installed.pop(tool, None)
    assert installed == expected, {"extra": sorted(set(installed) - set(expected)),
                                   "missing": sorted(set(expected) - set(installed)),
                                   "version": sorted(k for k in set(installed) & set(expected) if installed[k] != expected[k])}


# --- I4 ----------------------------------------------------------------------------------------------------------------------
def http_in(cid, path):
    r = run(["docker", "exec", cid, "python", "-c",
             "import urllib.request,urllib.error,sys\n"
             f"try: print(urllib.request.urlopen('http://127.0.0.1:8081{path}', timeout=2).status)\n"
             "except urllib.error.HTTPError as e: print(e.code)\n"
             "except Exception: print('down')"], check=False, timeout=30)
    return r.stdout.strip()


def test_i4_sigterm_with_dependencies_unreachable_exits_0_after_a_clean_shutdown(images):
    cid = run(["docker", "run", "-d", *env_args({**DEAD, "STATLOOM_SECRET_KEY": fernet_key()}), WORKER]).stdout.strip()
    try:
        wait_for(lambda: http_in(cid, "/healthz") == "200", "liveness while the dependencies are unreachable", 60)
        assert http_in(cid, "/readyz") == "503"
        run(["docker", "kill", "-s", "TERM", cid])
        t0 = time.monotonic()
        wait_for(lambda: not state(cid)[0], "the container to end after SIGTERM", 30)
        assert state(cid)[1] == 0
        assert time.monotonic() - t0 < 30, "well before the 55 s hard exit"
        logs = run(["docker", "logs", cid])
        events = [e.get("message") for e in worker_events(logs.stdout + logs.stderr)]
        assert "shutdown_begin" in events and "shutdown_complete" in events
    finally:
        run(["docker", "rm", "-f", cid], check=False)


# --- I5 ----------------------------------------------------------------------------------------------------------------------
def start_and_term_early(image, extra):
    cid = run(["docker", "run", "-d", *env_args({**DEAD, "STATLOOM_SECRET_KEY": fernet_key()}), *extra]).stdout.strip()
    time.sleep(0.2)                    # the action under test: a signal INSIDE the start-up window (not an assertion)
    run(["docker", "kill", "-s", "TERM", cid])
    return cid


def test_i5_a_sigterm_during_start_up_ends_the_container_promptly_with_tini(images):
    cid = start_and_term_early(WORKER, [WORKER])
    try:
        wait_for(lambda: not state(cid)[0], "the container to end promptly after an early SIGTERM", 5)
        assert state(cid)[1] in (0, 143), state(cid)               # 143: ended by the signal before any handler existed
    finally:
        run(["docker", "rm", "-f", cid], check=False)


def test_i5_control_python_as_pid_1_drops_the_same_early_sigterm(images):
    """The control for I5: the window is real. Without tini the early SIGTERM is ignored and the container keeps
    running (an orchestrator would wait its whole grace period, then SIGKILL)."""
    cid = start_and_term_early(WORKER, ["--entrypoint", "python", WORKER, "-m", "core.worker.main"])
    try:
        end = time.monotonic() + 5                                 # an absence check over a stated 5 s window
        while time.monotonic() < end:
            assert state(cid)[0], "Python as PID 1 ended on an early SIGTERM: the window did not reproduce"
            time.sleep(0.25)
    finally:
        run(["docker", "rm", "-f", cid], check=False)


# --- I7 ----------------------------------------------------------------------------------------------------------------------
def test_i7_the_build_context_holds_only_the_allowlisted_files(images, tmp_path):
    (tmp_path / "Dockerfile").write_text("FROM scratch\nCOPY . /\n")
    out = tmp_path / "ctx"
    run(["docker", "build", "-q", "-f", str(tmp_path / "Dockerfile"), "--output", f"type=local,dest={out}", "."], timeout=300)
    files = sorted(str(p.relative_to(out)) for p in out.rglob("*") if p.is_file())
    tracked = set(subprocess.run(["git", "ls-files", "core"], cwd=ROOT, capture_output=True, text=True).stdout.split())
    allowed = {"pyproject.toml", "uv.lock", "alembic.ini"} | tracked
    assert set(files) <= allowed, sorted(set(files) - allowed)[:20]
    assert {"pyproject.toml", "uv.lock", "alembic.ini"} <= set(files)
    assert not any(re.search(r"(^|/)(\.doc-backups|v1|research|tests|\.env)(/|$)|\.md$|__pycache__", f) for f in files)
