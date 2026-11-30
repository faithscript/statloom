"""Component 7: static checks of the infrastructure files (no Docker needed).

Navigation:
  compose        pinned images, localhost-only ports, auto topic creation off, setup steps ordered, no secrets inline
  dockerfile     pinned base, locked install without dev dependencies, non-root, only runtime files copied
  dockerignore   private and local files excluded
  dependencies   uv.lock committed and in step with pyproject.toml; dev and runtime separated
  secrets        .env is git-ignored and only placeholders are committed
  Phase B        (S1) the worker Dockerfile; (S2) the Compose worker service: scalable (no fixed name, ports or
                 hostname), ordered after both setup steps, a stop grace >= its shutdown budget + 15 s, every WORKER_*
                 setting passed through; (S4) the .dockerignore allowlist, evaluated with Docker's matching rules
Container build and run checks are in scripts/smoke.sh and tests/deploy (they need a Docker daemon).
Phase B changed three Phase A checks to the approved design (amendments A2, A3): the base image is pinned by digest
through an ARG, the user is the numeric 10001 (Kubernetes can only verify runAsNonRoot for a numeric user), and
.dockerignore is an allowlist, so exclusion is checked by evaluating the patterns, not by looking for literal lines.
"""
import re
import subprocess
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent.parent
COMPOSE = (ROOT / "docker-compose.yml").read_text()
DOCKERFILE = (ROOT / "docker" / "Dockerfile.api").read_text()
WORKER_DOCKERFILE = (ROOT / "docker" / "Dockerfile.worker").read_text()
IGNORE = (ROOT / ".dockerignore").read_text().splitlines()
OWN_IMAGES = {"statloom-api:dev", "statloom-worker:dev"}


def from_images(dockerfile: str) -> list[str]:
    """The images a Dockerfile builds FROM, with ${ARG} defaults resolved and stage names (FROM build) skipped."""
    args = dict(re.findall(r"^ARG\s+(\w+)=(\S+)", dockerfile, re.M))
    stages = set(re.findall(r"^FROM\s+\S+\s+AS\s+(\w+)", dockerfile, re.M | re.I))
    out = []
    for ref in re.findall(r"^FROM\s+(\S+)", dockerfile, re.M):
        ref = re.sub(r"\$\{(\w+)\}", lambda m: args.get(m.group(1), m.group(0)), ref)
        if ref not in stages:
            out.append(ref)
    return out


def docker_excluded(path: str, lines: list[str] = IGNORE) -> bool:
    """Docker's .dockerignore semantics: patterns in order, the LAST one that matches the path or one of its parent
    directories decides; `!` re-includes; `**` matches any number of directories, `*` and `?` stay within one."""
    excluded = False
    for raw in lines:
        pat = raw.strip()
        if not pat or pat.startswith("#"):
            continue
        neg = pat.startswith("!")
        pat = pat[1:] if neg else pat
        pat = pat.strip("/")
        rx = ""
        i = 0
        while i < len(pat):
            if pat.startswith("**/", i):
                rx += "(?:.*/)?"
                i += 3
            elif pat.startswith("**", i):
                rx += ".*"
                i += 2
            elif pat[i] == "*":
                rx += "[^/]*"
                i += 1
            elif pat[i] == "?":
                rx += "[^/]"
                i += 1
            elif pat[i] == "[":
                j = pat.index("]", i)
                rx += pat[i:j + 1]
                i = j + 1
            else:
                rx += re.escape(pat[i])
                i += 1
        parts = path.strip("/").split("/")
        candidates = ["/".join(parts[:k]) for k in range(1, len(parts) + 1)]
        if any(re.fullmatch(rx, c) for c in candidates):
            excluded = not neg
    return excluded


def test_every_infrastructure_image_is_pinned_to_an_explicit_version():
    images = re.findall(r"^\s*image:\s*(\S+)", COMPOSE, re.M) + from_images(DOCKERFILE) + from_images(WORKER_DOCKERFILE)
    assert images
    for image in images:
        if image in OWN_IMAGES:
            continue                                        # our own builds
        assert ":" in image and not image.endswith(":latest"), image
        assert re.search(r":\d", image), f"{image} is not pinned to a version"
    for image in from_images(DOCKERFILE) + from_images(WORKER_DOCKERFILE):
        assert re.search(r"@sha256:[0-9a-f]{64}$", image), f"{image}: base images are pinned by digest (Phase B, PB2)"


def test_published_ports_are_bound_to_localhost_only():
    ports = re.findall(r'^\s*-\s*"([^"]*:[^"]*)"\s*$', COMPOSE, re.M)
    assert ports
    for p in ports:
        assert p.startswith("127.0.0.1:"), p


def test_broker_side_topic_auto_creation_is_off():
    assert re.search(r'KAFKA_AUTO_CREATE_TOPICS_ENABLE:\s*"?false"?', COMPOSE)


def test_kafka_advertises_a_reachable_address_to_both_the_host_and_other_containers():
    m = re.search(r"KAFKA_ADVERTISED_LISTENERS:\s*(\S+)", COMPOSE)
    assert m and "INTERNAL://kafka:9092" in m.group(1) and "EXTERNAL://127.0.0.1:${KAFKA_HOST_PORT:-9094}" in m.group(1)
    # the advertised host port and the published host port are the same variable, so they cannot drift apart
    assert "${KAFKA_HOST_PORT:-9094}:9094" in COMPOSE


def test_no_client_facing_address_uses_localhost():
    """`localhost` resolves to ::1 first; Docker publishes only on IPv4. Each refused IPv6 attempt makes a client
    back off, which caused multi-second first-publish latency and intermittent failures (Component 7 plan)."""
    from tests.conftest import KAFKA_TEST_HOST
    from core.config import KafkaSettings
    advertised = re.search(r"EXTERNAL://([^:\s]+):", COMPOSE).group(1)
    assert advertised == "127.0.0.1" and KAFKA_TEST_HOST == "127.0.0.1"
    assert not KafkaSettings().bootstrap_servers.startswith("localhost")


def test_setup_steps_run_before_the_api():
    api = COMPOSE[COMPOSE.index("\n  api:"):]
    assert "migrate:\n        condition: service_completed_successfully" in api
    assert "kafka-init:\n        condition: service_completed_successfully" in api
    assert re.search(r'migrate:.*?command:\s*\["alembic", "upgrade", "head"\]', COMPOSE, re.S)


def test_the_api_service_does_not_run_migrations_or_create_topics_itself():
    main = (ROOT / "core" / "api" / "main.py").read_text() + (ROOT / "core" / "api" / "app.py").read_text()
    assert "alembic" not in main and "create_topics" not in main and "ensure_topic" not in main


def test_compose_holds_no_secret_values_inline():
    for var in ("POSTGRES_PASSWORD", "STATLOOM_SECRET_KEY"):
        for line in COMPOSE.splitlines():
            if line.strip().startswith(f"{var}:") or f"{var}" in line and "DATABASE_URL" not in line:
                assert "${" in line or line.strip().startswith("#"), line
    assert not re.search(r"gAAAA|[A-Za-z0-9_-]{43}=", COMPOSE)           # no literal Fernet key


def test_the_dockerfile_installs_from_the_lock_file_without_dev_dependencies_and_runs_non_root():
    assert "uv sync --frozen --no-dev" in DOCKERFILE
    assert "uv lock" not in DOCKERFILE and "pip install -r" not in DOCKERFILE
    assert "--uid 10001" in DOCKERFILE and re.search(r"^USER\s+10001:10001\s*$", DOCKERFILE, re.M)   # the statloom user
    assert "pytest" not in DOCKERFILE and "httpx" not in DOCKERFILE
    copies = re.findall(r"^COPY\s+(?!--from)(.+)$", DOCKERFILE, re.M)
    joined = " ".join(copies)
    assert "tests" not in joined and ".env" not in joined and "v1" not in joined
    assert "--no-access-log" in DOCKERFILE                                # the request guard writes the access log


@pytest.mark.parametrize("entry", [".env", ".git", ".venv", "v1", "review.md", "learning.md", "tests"])
def test_dockerignore_excludes_private_and_local_files(entry):
    assert docker_excluded(entry) and docker_excluded(f"{entry}/anything")


def test_dockerignore_does_not_exclude_what_the_image_needs():
    for needed in ("core", "core/api/main.py", "core/migrations/env.py", "alembic.ini", "pyproject.toml", "uv.lock"):
        assert not docker_excluded(needed), needed


def test_the_lock_file_is_committed_in_step_with_pyproject_and_dev_dependencies_are_separate():
    py = tomllib.loads((ROOT / "pyproject.toml").read_text())
    lock = tomllib.loads((ROOT / "uv.lock").read_text())
    runtime = {re.split(r"[<>=\[ ]", d)[0].lower() for d in py["project"]["dependencies"]}
    dev = {re.split(r"[<>=\[ ]", d)[0].lower() for d in py["dependency-groups"]["dev"]}
    assert {"confluent-kafka", "fastapi", "uvicorn", "sqlalchemy"} <= runtime
    assert not (runtime & dev) and {"pytest", "httpx"} <= dev
    root = next(p for p in lock["package"] if p["name"] == "statloom")
    assert {d["name"] for d in root["dependencies"]} == runtime
    assert {d["name"] for d in root["dev-dependencies"]["dev"]} == dev
    assert py["project"]["requires-python"] == ">=3.12"


def test_env_is_git_ignored_and_the_example_holds_only_placeholders():
    ignored = subprocess.run(["git", "check-ignore", ".env"], cwd=ROOT, capture_output=True, text=True)
    assert ignored.returncode == 0
    example = (ROOT / ".env.example").read_text()
    assert re.search(r"^STATLOOM_SECRET_KEY=\s*$", example, re.M)         # empty: no real key shipped
    assert "change-me" in example


# --- Phase B (S1, S2, S4) ------------------------------------------------------------------------------------------------
def test_s1_the_worker_dockerfile_mirrors_the_api_image_and_runs_under_tini():
    w = WORKER_DOCKERFILE
    assert "uv sync --frozen --no-dev --no-install-project" in w and "uv==0.13.10" in w
    assert from_images(w) and set(from_images(w)) == set(from_images(DOCKERFILE)), "same pinned base as the API image"
    assert "--uid 10001" in w and re.search(r"^USER\s+10001:10001\s*$", w, re.M)
    assert re.search(r'^ENTRYPOINT \["/usr/local/bin/tini", "--"\]$', w, re.M), "tini is PID 1, exec form"
    assert re.search(r'^CMD \["python", "-m", "core.worker.main"\]$', w, re.M), "exec form: no shell between tini and Python"
    assert re.search(r"^STOPSIGNAL SIGTERM$", w, re.M) and re.search(r"^EXPOSE 8081$", w, re.M)
    assert "8081/healthz" in w and "HEALTHCHECK" in w
    copies = re.findall(r"^COPY\s+(?!--from)(.+)$", w, re.M)
    assert copies == ["pyproject.toml uv.lock ./", "core ./core"], copies        # nothing else reaches the image
    for d in (w, DOCKERFILE):                                                    # tini by version and per-arch SHA-256
        assert "TINI_VERSION=v0.19.0" in d
        assert re.search(r"TINI_SHA256_ARM64=[0-9a-f]{64}", d) and re.search(r"TINI_SHA256_AMD64=[0-9a-f]{64}", d)
        assert "checksum mismatch" in d


def _worker_service():
    import yaml
    return yaml.safe_load(COMPOSE)["services"]["worker"]


def test_s2_the_compose_worker_can_scale_and_starts_after_both_setup_steps():
    w = _worker_service()
    for key in ("container_name", "ports", "hostname"):
        assert key not in w, f"{key} on the worker would stop --scale worker=N or make identities collide"
    assert w["depends_on"] == {"migrate": {"condition": "service_completed_successfully"},
                               "kafka-init": {"condition": "service_completed_successfully"}}
    assert w["build"]["dockerfile"] == "docker/Dockerfile.worker" and w["image"] == "statloom-worker:dev"


def test_s2_the_compose_stop_grace_covers_the_workers_shutdown_budget():
    from core.config import WorkerSettings
    m = re.fullmatch(r"(\d+)s", str(_worker_service()["stop_grace_period"]))
    assert m, "stop_grace_period must be set (Compose's default is 10 s)"
    hard_exit = WorkerSettings().hard_exit_after_seconds                         # Compose passes no budget by default
    assert int(m.group(1)) >= hard_exit + 15, (int(m.group(1)), hard_exit)


def test_s2_every_worker_setting_is_passed_through_and_no_secret_is_inline():
    from core.config import _WORKER_ENV
    env = _worker_service()["environment"]
    bare = {e for e in env if "=" not in e}
    assert bare == {v[0] for v in _WORKER_ENV.values()}, "every WORKER_* setting, as a bare (pass-through) name"
    for e in env:
        if e.startswith(("DATABASE_URL=", "STATLOOM_SECRET_KEY=")):
            assert "${" in e, e


@pytest.mark.parametrize("path", [
    ".doc-backups/20261129-140727/v1/component7plan.md", ".doc-backups/x/learning.md", "v1/research/component7b/a.txt",
    "learning.md", "review.md", "README.md", "core/notes.md", "core/.env", "core/.env.local", ".env.local",
    "core/__pycache__/x.cpython-312.pyc", "k8s/base/worker.yaml", "ops/job_queries.sql", "scripts/smoke.sh",
    "docker/Dockerfile.worker", "tests/deploy/harness.py", "scratch/output.log", "core/debug.log", ".DS_Store",
])
def test_s4_the_allowlist_keeps_private_local_and_development_content_out_of_the_context(path):
    assert docker_excluded(path), path


def test_s4_the_allowlist_is_an_allowlist():
    assert "*" in [line.strip() for line in IGNORE], "everything is excluded first"
    assert not docker_excluded("core/worker/main.py") and not docker_excluded("uv.lock")
    assert docker_excluded("some-new-top-level-folder/file.txt"), "anything new stays out unless allowed on purpose"
