"""Component 7: static checks of the infrastructure files (no Docker needed).

Navigation:
  compose        pinned images, localhost-only ports, auto topic creation off, setup steps ordered, no secrets inline
  dockerfile     pinned base, locked install without dev dependencies, non-root, only runtime files copied
  dockerignore   private and local files excluded
  dependencies   uv.lock committed and in step with pyproject.toml; dev and runtime separated
  secrets        .env is git-ignored and only placeholders are committed
Container build and run checks are in scripts/smoke.sh (they need a Docker daemon).
"""
import re
import subprocess
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent.parent
COMPOSE = (ROOT / "docker-compose.yml").read_text()
DOCKERFILE = (ROOT / "docker" / "Dockerfile.api").read_text()
IGNORE = (ROOT / ".dockerignore").read_text().splitlines()


def test_every_infrastructure_image_is_pinned_to_an_explicit_version():
    images = re.findall(r"^\s*image:\s*(\S+)", COMPOSE, re.M) + re.findall(r"^FROM\s+(\S+)", DOCKERFILE, re.M)
    assert images
    for image in images:
        if image == "statloom-api:dev":
            continue                                        # our own build
        assert ":" in image and not image.endswith(":latest"), image
        assert re.search(r":\d", image), f"{image} is not pinned to a version"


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
    assert re.search(r"^USER\s+statloom\s*$", DOCKERFILE, re.M)
    assert "pytest" not in DOCKERFILE and "httpx" not in DOCKERFILE
    copies = re.findall(r"^COPY\s+(?!--from)(.+)$", DOCKERFILE, re.M)
    joined = " ".join(copies)
    assert "tests" not in joined and ".env" not in joined and "v1" not in joined
    assert "--no-access-log" in DOCKERFILE                                # the request guard writes the access log


@pytest.mark.parametrize("entry", [".env", ".git", ".venv", "v1", "review.md", "learning.md", "tests"])
def test_dockerignore_excludes_private_and_local_files(entry):
    assert entry in IGNORE


def test_dockerignore_does_not_exclude_what_the_image_needs():
    for needed in ("core", "alembic.ini", "pyproject.toml", "uv.lock"):
        assert needed not in IGNORE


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
