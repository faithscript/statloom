# Statloom

Statloom is a distributed platform for running statistical analyses. Bring your own database, SQL queries, and Python engine, and Statloom handles data retrieval, job execution, and storing results.

> Under active development. See [Development Status](#development-status).

## Motivation

Teams often have their own databases, metric definitions, and statistical methods but still need infrastructure to execute analyses concurrently, distribute workloads, handle failures and retries, scale as demand grows, and store results.

Statloom separates this infrastructure from the analysis itself, allowing teams to focus on what they measure and how they measure it without having to build and maintain their own distributed execution system.

## Core Capabilities

*Planned for V1 unless marked otherwise.*

- **Database extensibility:** a connector interface with PostgreSQL as the first provider and read-only access. Credentials are stored only as encrypted tokens (built).
- **Metrics as code:** parameterized SQL templates written against the user's own schema. *Built:* template and parameter validation, rendering to bound parameters, and a content hash. Versions are stored immutably and numbered without gaps (built).
- **Pluggable statistical engines:** custom Python engines behind a standard input/output contract, plus a reference engine for continuous and proportional metrics. *Built:* the contract, input and output validation, an engine registry, and the reference engine. Engine versions are stored immutably, with the same numbering (built).
- **Persistence and job lifecycle:** jobs pin exact versions and parameters, are submitted idempotently, and move through a database-enforced state machine with leases and fencing so a stale worker cannot overwrite the current owner. *Built:* the storage, rules, and services. *Planned:* the workers that use them.
- **Distributed execution:** asynchronous jobs through Kafka, concurrent workers on Kubernetes, with retries and duplicate-safe processing. *Built:* the Kafka producer side (the API publishes a job's id after the job is committed) and a local Kafka. *Planned:* the workers, retries, recovery, and the Kubernetes deployment. **Nothing consumes the messages yet, so no job runs.**
- **Job submission API:** a REST API to register connections, metrics, and engines, submit jobs, and fetch results, publishing job ids to Kafka. *Built:* the API (one error format, request limits and ids, health and readiness checks, a stateless metric-validation endpoint, registration, idempotent job submission, status and result endpoints) and the Kafka publisher. It stores and announces jobs; it does not run them.
- **Reproducible local infrastructure:** locked dependencies (`uv.lock`), a container image, and a Docker Compose stack with Postgres, Kafka (KRaft), topic setup, migrations, and the API, plus validated configuration and JSON logging. *Built (Component 7, Phase A).* The worker image and Kubernetes manifests are planned.
- **Traceable analysis:** every result traces back to the exact metric version, engine version, connection, and parameters that produced it.

## System Architecture

Green is built, blue is partly built, yellow is planned, and the dashed edge marks an open design decision.

```mermaid
flowchart TD
Client([Client])
API["REST API<br/>(built)"]
K[["Kafka<br/>(broker + publisher built;<br/>no consumer yet)"]]
W["Worker x N<br/>(planned)"]
ENG["Statistical engine<br/>(built)"]
MET["Metric templates<br/>(built)"]
CONN["Connector layer<br/>(built)"]
UDB[("User database<br/>read-only")]
DB["Persistence layer<br/>(built)"]
PG[("Statloom Postgres<br/>registries, jobs, results<br/>(built)")]

Client -->|"Submit / Poll / Fetch"| API
API -->|"1. Store job"| DB
API -.->|"2. Publish job"| K
K <-->|"3. Deliver job<br/>8. Commit offset"| W
W -->|"4. Claim job"| DB
W -->|"5a. Render metric"| MET
W -->|"5b. Execute SQL"| CONN
CONN --> UDB
W -->|"6. Compute statistics"| ENG
W -->|"7. Save result and status"| DB
DB --> PG

classDef built fill:#d4edda,stroke:#2e7d32,color:#000
classDef partial fill:#d6eaf8,stroke:#2874a6,color:#000
classDef planned fill:#fff3cd,stroke:#b58900,color:#000
class CONN,DB,MET,ENG,PG,API built
class K partial
class W planned
```

Workers (planned) will claim jobs, render the metric template into a query, fetch metric data through a connector, run the selected engine, and write the result and job status in a single transaction.

## Design Principles

- **Modularity:** database-specific logic, metric definitions, and statistical engines are swappable without changing core orchestration.
- **Correctness:** behavior is defined by explicit, testable invariants.
- **Database-enforced invariants:** constraints, triggers, and foreign keys come first. Application services come second and handle races.
- **Fault tolerance:** retries are safe, duplicates cannot produce duplicate results, and crashed workers do not strand jobs.
- **Separation of concerns:** the API, workers, connectors, and engines interact only through defined interfaces.

## Technology Stack

| Area | Choice | Responsibility |
|---|---|---|
| Language | Python | Core services and statistical engines |
| API | FastAPI, Pydantic, Uvicorn | REST interface, request and engine contracts (Uvicorn serves the app) |
| Persistence | PostgreSQL, SQLAlchemy 2.x, Alembic | Versioned registries, jobs, results, migrations; invariants enforced by constraints and triggers |
| Metric templates | Jinja2 (sandboxed) | Optional `{% if %}` blocks in SQL templates; values are never rendered into the SQL |
| Messaging | Apache Kafka 3.9 (KRaft, single node locally), `confluent-kafka` | Asynchronous job distribution (producer built; consumer planned) |
| Statistics | NumPy, SciPy | Reference engine (Welch t-test, two-proportion z-test) |
| Secrets | `cryptography` (Fernet) | Encrypted connection credentials, with key rotation |
| Dependencies | `uv`, `pyproject.toml`, `uv.lock` | Locked, reproducible installs; runtime and dev groups separate |
| Packaging | Docker, Docker Compose | One image runs the API and the migration and topic-setup steps; Compose runs the local stack (dev only) |
| Logging | Python `logging` with a JSON formatter | One JSON object per line with allow-listed fields |
| Orchestration | Kubernetes (local cluster) | Worker replicas and recovery (planned) |

SQLAlchemy, psycopg, Alembic, Pydantic, Jinja2, NumPy, SciPy, `cryptography`, FastAPI, Uvicorn, `confluent-kafka`, `uv`, Docker and Docker Compose, HTTPX (the API test client), and pytest are in use today. Kubernetes and the Kafka consumer are planned.

## Development Status

### V1 components

| # | Component | Status |
|---|---|---|
| 1 | Core data model | ✅ Built: tables, migrations, services, credential encryption, and the job lifecycle with database-enforced rules |
| 2 | Database connector layer | ✅ Built: interface, registry, and PostgreSQL provider |
| 3 | Metric registry | ✅ Built: template validation, rendering, the shared SQL scanner, and versioned storage |
| 4 | Statistical engine interface and reference engine | ✅ Built: contract, validation, registry, reference engine, and versioned storage |
| 5 | REST API | ✅ Built: registration, connections, idempotent job submit, status and result, and stateless metric validation, tested against real PostgreSQL. It stores and announces jobs; no worker runs them |
| 6 | Worker service | ⬜ Planned |
| 7 | Infrastructure (Docker, Kubernetes, logging) | 🚧 **Phase A built:** locked dependencies, API image, Docker Compose stack, real Kafka publisher, central configuration, JSON logging. **Phase B planned:** worker image, Kubernetes manifests, recovery demonstration (needs the worker) |
| 8 | Reference implementation and demo | ⬜ Planned |

### Implemented so far

`core/db` provides the transaction boundary, row locking, timestamp and append-only triggers, and a startup schema check. It is covered by 14 invariant tests that run against a real PostgreSQL instance.

`core/connectors` provides a provider-neutral connector interface, a registry, and a read-only PostgreSQL connector with query timeouts, a row cap, bound parameters, and typed, retry-classified errors. It is covered by 39 invariant tests, including a contract suite that runs the same checks against a fake provider and the Postgres one. Its `:name` placeholder scanner lives in `core/connectors/sqlscan.py` and is shared with the metric code.

`core/metrics` provides typed, bounded metric parameters, a sandboxed template validator that allows only `{% if %}` blocks around literal SQL (no value output, calls, loops, or includes), a renderer that returns SQL plus a separate bind dict, a content hash for each definition, and an output-column contract. It is covered by 65 invariant tests, one of which runs a rendered query through the real PostgreSQL connector.

`core/engines` defines one input and output contract for every statistical engine, an engine registry, and a runner that validates the data going in and the result coming out (a buggy custom engine fails one job instead of storing a wrong number). The reference engine compares each treatment with the control using Welch's t-test for continuous metrics and a two-proportion z-test for proportions, reporting the effect, standard error, confidence interval, and p-value. It is covered by 72 invariant tests: results are checked against SciPy and hand calculations, plus seeded simulations of error rates. One test runs a rendered metric through the real connector into the engine.

`core/models`, `core/services`, and `core/security` (migrations 0002 and 0003) are the persistence layer on PostgreSQL. Connections store credentials only as Fernet-encrypted tokens, and several keys can be configured so keys can be rotated. Metrics and engines have immutable versions numbered without gaps, even under concurrent registration; registering identical content returns the existing version. A job pins its metric version, engine version, connection, parameters, and a configuration hash, and is submitted with a client-supplied idempotency key through one atomic insert-or-find, so a retried request returns the original job and a reused key with a different request is rejected. The job lifecycle (claim, lease, heartbeat, reclaim, fail, requeue, complete) is made of compare-and-set operations fenced on a per-claim attempt counter: a worker whose lease expired and whose job was reclaimed can neither update the job nor store a result. The database itself enforces immutability, legal status transitions, and that a result exists exactly when its job has succeeded (checked at commit), so the rules hold even if code bypasses the services. It is covered by 103 invariant tests against real PostgreSQL, using real threads for the concurrency cases and raw SQL to prove the database rules, and by deliberate breakage of the code to confirm the tests notice. These are mechanisms, not a running system: there is no worker yet, so nothing claims or runs jobs, and the REST API stores a job but nothing executes it.

`core/api` is the REST API, built with FastAPI. It is complete at the API layer: every endpoint below exists and is tested against real PostgreSQL. Most of its tests use a recording fake in place of Kafka; the real publisher is tested separately against a real broker (see below). Every failure uses one error format with a stable code and no echoed values; requests are size-limited and unknown fields are rejected; each request carries an id used in responses and logs; and the access log records only method, path, and status. A connection's secret is write-only and never appears in a response, error, log, or the OpenAPI schema.

| Endpoint | Behavior |
|---|---|
| `GET /healthz`, `GET /readyz` | Liveness, and readiness (Postgres reachable and schema current; 503 otherwise) |
| `POST /v1/metrics/validate` | Stateless dry run: checks a template, returns its content hash and the SQL and bound parameters a worker would run; touches no database |
| `POST /v1/connections`, `GET /v1/connections/{id}` | Registers a connection (config checked, never connected to; secret encrypted) and reads it back without the secret. Connections are immutable |
| `POST /v1/metrics`, `POST /v1/metrics/{id}/versions`, `GET /v1/metrics/{id}/versions/{n}` | Registers a metric and its immutable versions; identical content returns the existing version; a duplicate name is a 409 |
| `POST /v1/engines`, `POST /v1/engines/{id}/versions`, `GET /v1/engines/{id}/versions/{n}` | The same for engines; the engine's declaration is validated |
| `POST /v1/jobs` | Requires an `Idempotency-Key` header. Validates parameters, engine support for the metric type, and engine parameters before storing anything, commits the job as `queued`, then publishes its id. Answers **202**. The same key and same request returns the original job (header `Idempotent-Replayed: true`, no second publish); the same key with a different request is a 409 |
| `GET /v1/jobs/{id}` | Job status |
| `GET /v1/jobs/{id}/result` | The result with its traceability record; 409 `result_not_ready` while `queued` or `running`, 409 `job_failed` after a failure |

**What this is and is not.** A 202 means the job is recorded in Postgres, not that anything is running it. The API stores jobs and answers questions about them; it never runs an analysis or connects to a user's database. There is no worker yet, so a submitted job stays `queued`. This is the implemented API, not an operating distributed system.

**Recovery from the dual-write gap (Q1) is not built.** If the process dies, or publishing is not confirmed, after the job is committed, the job stays `queued` with no message. This is deliberately visible and documented (a test demonstrates it against a real broker); the recovery mechanism is decided in Component 6.

**Security assumption: trusted network only.** V1 has no authentication, authorization, or rate limiting (Q15). Anyone who can reach the API can register metrics and connections, submit jobs, and read results. Do not expose it beyond a trusted network.

With a database configured, `create_app` validates `STATLOOM_SECRET_KEY` at startup and refuses to start if it is missing or malformed (it names the variable, never the key).

The API is covered by 63 invariant tests (39 for the foundation and validation endpoint, 24 for registration, connections, and jobs), including the secret never leaving the system, commit-before-publish checked from a second database connection, a failed publish leaving the job stored, and 12 simultaneous identical submits producing one job and one publish. Deliberate breakage of the API (18 mutations in all) confirmed the tests notice.

**Infrastructure (Component 7, Phase A).** `core/config.py` reads and validates all deployment settings at startup; an error names the variable and never the value, and `DATABASE_URL` and the encryption key are masked everywhere. `core/api/kafka_publisher.py` is the real job publisher: one shared idempotent producer (`acks=all`) that publishes the job id (key) and `{"job_id": ...}` (value) to the topic `statloom.jobs` (6 partitions, replication factor 1 locally) and waits for the broker's acknowledgement, bounded by a deadline (5 seconds by default). A publish that is not confirmed is reported as failed, which means *delivery not confirmed*, not necessarily *not delivered*: duplicates are possible and must be tolerated downstream. `core/api/main.py` builds the API from the environment; an unreachable database does not stop startup (`/readyz` answers 503). `core/logging.py` writes one JSON object per line with allow-listed fields and treats third-party loggers as untrusted. Setup steps (migrations, topic creation) run once, separately from the API. The topic setup verifies an existing topic's settings instead of accepting it.

It is covered by 95 tests (31 configuration, 16 logging, 19 on the infrastructure files, 16 Kafka publisher against a real broker, 13 API wiring against real Postgres and Kafka) and a manual container smoke test (`scripts/smoke.sh`, 14 of 14 checks). Thirty deliberate breakages of the new code and files were each caught by a test. After a Kafka-test instability was traced to addressing the local broker as `localhost` (which can resolve to IPv6 first, which Docker does not publish), the broker is advertised and addressed as `127.0.0.1`; the Kafka and wiring tests then passed 10 of 10 consecutive sessions.

**What is still not operational:** there are no workers, so a submitted job stays `queued` and nothing executes it; there is no automatic recovery of unannounced jobs; there is no Kubernetes deployment or worker image; and the Compose stack is for development only (one broker, no TLS, no authentication). Known limitations: a publish holds a request thread for up to its deadline (not load-tested), the container checks are a manual script, and only Python 3.12 is verified.

In total 452 tests pass: 14 database, 39 connector, 65 metric, 72 engine, 63 API, 104 persistence and security, and 95 infrastructure (Component 7 Phase A).

### Example: a parameterized metric

A metric is plain SQL in your own dialect with `:name` placeholders and optional `{% if %}` blocks. Values are bound by the driver, never written into the SQL text.

```sql
SELECT variant, revenue AS value
FROM orders
WHERE experiment_id = :experiment_id
  AND order_date >= :start_date
  {% if segment is not none %}AND segment = :segment{% endif %}
```

```python
from core.metrics import ParamSpec, ParamType, render, validate_template

specs = [
    ParamSpec(name="experiment_id", type=ParamType.STRING),
    ParamSpec(name="start_date", type=ParamType.DATE),
    ParamSpec(name="segment", type=ParamType.STRING, required=False),
]
validate_template(sql, specs)                      # at registration
q = render(sql, specs, {"experiment_id": "exp_42", "start_date": "2025-01-01"})
# q.sql has no segment filter; q.params holds the bound values
```

The query must return a `variant` and a `value` column (optional `unit_id`). Without a segment, the filter and its parameter are dropped.

### Example: running an engine

Every engine consumes the same validated input and returns the same validated output. The runner checks the data going in and the result coming out.

```python
from core.engines import PinnedEngine, create_engine, run_engine, to_json
from core.metrics import MetricType

rows = [("control", 10.0), ("control", 12.0), ("control", 11.5),
        ("treatment", 13.0), ("treatment", 14.5), ("treatment", 12.5)]
engine = create_engine("reference")
result = run_engine(engine, PinnedEngine("reference", engine.version), MetricType.CONTINUOUS,
                    ("variant", "value"), rows, control_variant="control")
print(to_json(result))   # effect, standard error, confidence interval, p-value
```

A custom engine is a class that declares its name, version, supported metric types, and parameters, implements `run`, and is registered with `@register("name")`. No core code changes.

## Getting Started

**Prerequisites:** Python 3.12 or newer (`requires-python`; the test suite is verified on 3.12 only, and earlier versions are not supported), [`uv`](https://docs.astral.sh/uv/), a local PostgreSQL installation (`initdb` and `pg_ctl` on your `PATH`) or a Postgres server you can create and drop databases on, and Docker (for the Kafka tests and the local stack).

```bash
git clone https://github.com/faithscript/statloom.git
cd statloom

# create .venv from the lock file: the exact tested versions, including the dev group (pytest, httpx)
uv sync --frozen --python 3.12

# run all tests (starts and stops a throwaway local Postgres, and a throwaway Kafka container, automatically)
.venv/bin/pytest -q

# run one test file or one test
.venv/bin/pytest tests/invariants/test_db.py -v
.venv/bin/pytest tests/invariants/test_db.py -k lock_row -v
.venv/bin/pytest tests/invariants/test_connectors.py -v
.venv/bin/pytest tests/invariants/test_metrics.py -v
.venv/bin/pytest tests/invariants/test_engines.py -v
.venv/bin/pytest tests/invariants/test_api.py tests/invariants/test_api_phase_b.py -v
.venv/bin/pytest tests/invariants/test_models.py tests/invariants/test_jobs.py -v   # database rules and the job lifecycle
.venv/bin/pytest tests/invariants/test_secrets.py tests/invariants/test_config.py tests/invariants/test_logging.py tests/invariants/test_infra.py -v
.venv/bin/pytest tests/invariants/test_kafka_publisher.py tests/invariants/test_api_wiring.py -v   # need Docker (a real Kafka broker)

# or use your own Postgres, and/or your own Kafka broker
TEST_PG_URL="postgresql+psycopg://user:pass@localhost:5432/postgres" KAFKA_TEST_BOOTSTRAP="127.0.0.1:9094" .venv/bin/pytest -q
```

If no Postgres is found and `TEST_PG_URL` is unset, the Postgres tests skip rather than fail. The Kafka tests (`test_kafka_publisher.py`, `test_api_wiring.py`) **fail with instructions** if no broker is available (start Docker, or set `KAFKA_TEST_BOOTSTRAP`); set `STATLOOM_SKIP_KAFKA=1` to skip them explicitly. Use `127.0.0.1`, not `localhost`, for a local broker's address.

To create the schema in your own database and encrypt connection credentials, set a database URL and a Fernet key (several comma-separated keys allow rotation; the newest goes first). The database URL must use the `postgresql+psycopg://` driver:

```bash
export DATABASE_URL="postgresql+psycopg://user:pass@localhost:5432/statloom"
export STATLOOM_SECRET_KEY="$(.venv/bin/python -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())')"
.venv/bin/alembic upgrade head
```

The tests set their own key and databases.

### Run the local stack (Docker Compose)

The Compose file starts Postgres, a single-node Kafka (KRaft), a one-shot step that creates or verifies the jobs topic, a one-shot migration step, and the API, in that order. It is for development only: one broker, plaintext, no authentication, and every published port is bound to `127.0.0.1`.

```bash
cp .env.example .env     # then set POSTGRES_PASSWORD and STATLOOM_SECRET_KEY in .env (see the comments in it)
docker compose up --build
curl -s localhost:8000/readyz      # 200 once migrations have run
docker compose down                # stops the stack; the database volume is kept
```

`.env` is git-ignored; never commit real values. Host ports are `API_PORT` (default 8000), `POSTGRES_HOST_PORT` (5433), and `KAFKA_HOST_PORT` (9094); the Kafka address advertised to host clients is `127.0.0.1:<KAFKA_HOST_PORT>`. Inside the stack the API reaches Kafka as `kafka:9092`.

Configuration is read from the environment and validated at startup (a bad value stops the process and names the variable, never the value):

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | `postgresql+psycopg://...` (sensitive) |
| `STATLOOM_SECRET_KEY` | required | One or more Fernet keys, newest first (sensitive) |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9094` | Comma-separated `host:port` |
| `KAFKA_JOBS_TOPIC` | `statloom.jobs` | The topic job ids are published to (key = job id) |
| `KAFKA_JOBS_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` | `6`, `1` | Used by the topic-setup step |
| `PUBLISH_TIMEOUT_SECONDS` | `5` | Bounds a whole publish, including waiting for the acknowledgement |
| `MAX_BODY_BYTES`, `LOG_LEVEL` | `1048576`, `INFO` | |

`scripts/smoke.sh` builds the image and runs a throwaway copy of the stack on other ports (18000, 19094, 15433), submits a job through it, and checks the result (it needs Docker and `openssl`; run it as `PYTHON=.venv/bin/python scripts/smoke.sh` to include the host-listener check).

**What the stack does and doesn't do:** it accepts and stores jobs and publishes their ids to Kafka. There are no workers, so nothing consumes those messages and no job runs. Nothing recovers a job whose id could not be published.

### Try the API

With the Compose stack running, all endpoints are available on `localhost:8000` (see the table above). Without a database or Kafka, the stateless endpoints still work:

```bash
.venv/bin/python -m uvicorn core.api:create_app --factory --no-access-log

curl -s localhost:8000/healthz
curl -s -X POST localhost:8000/v1/metrics/validate -H 'content-type: application/json' -d '{
  "sql_template": "SELECT variant, revenue AS value FROM orders WHERE experiment_id = :experiment_id",
  "metric_type": "continuous",
  "parameters": [{"name": "experiment_id", "type": "string"}],
  "sample_values": {"experiment_id": "exp_42"}
}'
```

In this mode `/readyz` returns 503 because there is no database, and the registration and job endpoints are not registered (they exist only when the app is built with a database). To run the full API against your own Postgres and Kafka, set the environment variables above and start it with the environment-based factory, which configures JSON logging itself:

```bash
.venv/bin/python -m uvicorn core.api.main:app_from_env --factory --no-access-log
```

## Roadmap

V1 is deliberately narrow. Possible V2 directions, not commitments:

- React dashboard
- Scheduled analyses
- Additional database providers
- Kafka-based worker autoscaling
- Advanced statistical methods
- Dedicated analytical warehouse and production-grade observability
- Multi-tenancy and sandboxing of untrusted engines
- Experiment assignment and feature flag management

## Documentation

- [Project specification](version.md): original V1 scope and acceptance criteria
