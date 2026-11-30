# Statloom

Statloom is a distributed platform for running statistical analyses. Bring your own database, SQL queries, and Python engine, and Statloom handles data retrieval, job execution, and storing results.

> Under active development. See [Development Status](#development-status).

## Motivation

Teams often have their own databases, metric definitions, and statistical methods but still need infrastructure to execute analyses concurrently, distribute workloads, handle failures and retries, scale as demand grows, and store results.

Statloom separates this infrastructure from the analysis itself, allowing teams to focus on what they measure and how they measure it without having to build and maintain their own distributed execution system.

## Core Capabilities

*Built unless marked otherwise; see [Development Status](#development-status) for what is verified and what is open.*

- **Database extensibility:** a connector interface with PostgreSQL as the first provider and read-only access. Credentials are stored only as encrypted tokens (built).
- **Metrics as code:** parameterized SQL templates written against the user's own schema. *Built:* template and parameter validation, rendering to bound parameters, and a content hash. Versions are stored immutably and numbered without gaps (built).
- **Pluggable statistical engines:** custom Python engines behind a standard input/output contract, plus a reference engine for continuous and proportional metrics. *Built:* the contract, input and output validation, an engine registry, and the reference engine. Engine versions are stored immutably, with the same numbering (built).
- **Persistence and job lifecycle:** jobs pin exact versions and parameters, are submitted idempotently, and move through a database-enforced state machine with leases and fencing so a stale worker cannot overwrite the current owner. *Built*, together with the workers that use it.
- **Distributed execution:** jobs are delivered through Kafka and run by worker processes that claim them atomically in PostgreSQL, keep a lease alive with heartbeats, retry transient failures with jittered backoff, and recover jobs left behind by crashed or frozen workers. *Built (Component 6).*
- **Exactly-once persisted results:** at most one stored result and one final state per job, under duplicate messages, crashes, retries, and ambiguous database commits. The statistical computation itself can run more than once; see [Execution guarantees](#execution-guarantees).
- **Job submission API:** a REST API to register connections, metrics, and engines, submit jobs, and fetch results, publishing job ids to Kafka. *Built:* the API (one error format, request limits and ids, health and readiness checks, a stateless metric-validation endpoint, registration, idempotent job submission, status and result endpoints) and the Kafka publisher. It stores and announces jobs; workers run them.
- **Reproducible local infrastructure:** locked dependencies (`uv.lock`), API and worker images (base pinned by digest, `tini` as PID 1, non-root), and a Docker Compose stack with Postgres, Kafka (KRaft), topic setup, migrations, the API and a scalable worker service (`--scale worker=N`), plus validated configuration and JSON logging.
- **Local Kubernetes deployment:** a pinned kind cluster, Kustomize manifests (API, workers, setup Jobs, development Postgres and Kafka), an ordered deploy script, startup/liveness/readiness probes, resource requests and limits, a 75 s termination grace period derived from the worker's shutdown budget, and crash-recovery tests with real pods. *Implemented (Component 7, Phase B); verification mostly complete, one open failure (see below).*
- **Traceable analysis:** every result traces back to the exact metric version, engine version, connection, and parameters that produced it.

## System Architecture

Every box is built. The dashed edges are the two ways a job id reaches Kafka: the API publishes once after the commit, and the workers' dispatcher re-announces any queued job that was never announced or is due for a retry.

```mermaid
flowchart TD
Client([Client])
API["REST API"]
K[["Kafka<br/>topic statloom.jobs"]]
W["Worker x N<br/>(consumer, executor,<br/>dispatcher, recovery)"]
ENG["Statistical engine"]
MET["Metric templates"]
CONN["Connector layer"]
UDB[("User database<br/>read-only")]
DB["Persistence layer"]
PG[("Statloom Postgres<br/>registries, jobs, results,<br/>announcements")]

Client -->|"Submit / Poll / Fetch"| API
API -->|"1. Store job"| DB
API -.->|"2. Publish job id"| K
W -.->|"2b. Re-announce (dispatcher)"| K
K <-->|"3. Deliver job id<br/>8. Commit offset"| W
W -->|"4. Claim job (lease)"| DB
W -->|"5a. Render metric"| MET
W -->|"5b. Execute SQL"| CONN
CONN --> UDB
W -->|"6. Compute statistics"| ENG
W -->|"7. Save result and status"| DB
DB --> PG

classDef built fill:#d4edda,stroke:#2e7d32,color:#000
class CONN,DB,MET,ENG,PG,API,K,W built
```

A worker receives a job id, claims the job in Postgres under a lease, renders the metric template into a query, fetches the data through a read-only connector, runs the pinned engine, and writes the result and the job's final status in one fenced transaction. Only then does it commit the Kafka offset. Kafka carries only job ids; Postgres decides who owns a job and whether it is finished.

### Inside a worker

One worker is one OS process running one job at a time. Scaling out means more processes.

```mermaid
flowchart LR
subgraph P["worker process"]
M["main thread<br/>Kafka consumer:<br/>poll, pause, seek, commit"]
E["executor thread<br/>one attempt"]
L["lease keeper<br/>heartbeats"]
D["dispatch thread<br/>announce queued jobs"]
R["recovery thread<br/>expired leases"]
H["probe + health<br/>/healthz /readyz"]
end
K[["Kafka"]]
PG[("Statloom Postgres")]
U[("User database")]
M <--> K
M -->|"claim"| PG
M -->|"hand over"| E
E --> PG
E -->|"read-only query"| U
L --> PG
D --> PG
D -->|"publish"| K
R --> PG
H -.-> PG
```

The worker keeps a small, separate connection pool per role (consumer and executor, lease keeper, dispatcher, recovery, probe), so a busy executor cannot starve a heartbeat of a connection. The dispatcher needs Postgres and Kafka; recovery needs only Postgres, so a Kafka outage cannot stop lease recovery.

### Job lifecycle

```mermaid
stateDiagram-v2
[*] --> queued: submit (API)
queued --> running: claim (only once available_at has passed)
running --> running: heartbeat, or reclaim after the lease expired
running --> succeeded: complete (result + status, one transaction)
running --> failed: permanent failure, or attempts exhausted
failed --> queued: retry in the same transaction, available_at = now + backoff
succeeded --> [*]
failed --> [*]
```

The database enforces every edge with triggers, including "never claimed before `available_at`", so no code path can start a job inside its retry delay.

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
| Messaging | Apache Kafka 3.9 (KRaft, single node locally), `confluent-kafka` | Asynchronous job distribution: the API's producer, the workers' consumer group (`statloom-workers`), and the workers' dispatcher |
| Statistics | NumPy, SciPy | Reference engine (Welch t-test, two-proportion z-test) |
| Secrets | `cryptography` (Fernet) | Encrypted connection credentials, with key rotation |
| Dependencies | `uv`, `pyproject.toml`, `uv.lock` | Locked, reproducible installs; runtime and dev groups separate |
| Packaging | Docker, Docker Compose, `tini` | An API image (also runs the migration and topic-setup steps) and a worker image; Compose runs the local stack (dev only) |
| Logging | Python `logging` with a JSON formatter | One JSON object per line with allow-listed fields |
| Orchestration | Kubernetes (kind v0.33.0, local, one node), Kustomize | Worker replicas, probes, ordered deploys, recovery tests; no Helm |

SQLAlchemy, psycopg, Alembic, Pydantic, Jinja2, NumPy, SciPy, `cryptography`, FastAPI, Uvicorn, `confluent-kafka` (producer and consumer), `uv`, Docker and Docker Compose, HTTPX (the API test client), and pytest are in use today. Kubernetes is planned. The worker adds no new dependency: its health endpoints use the Python standard library's HTTP server.

## Development Status

### V1 components

| # | Component | Status |
|---|---|---|
| 1 | Core data model | ✅ Built: tables, migrations, services, credential encryption, and the job lifecycle with database-enforced rules |
| 2 | Database connector layer | ✅ Built: interface, registry, and PostgreSQL provider |
| 3 | Metric registry | ✅ Built: template validation, rendering, the shared SQL scanner, and versioned storage |
| 4 | Statistical engine interface and reference engine | ✅ Built: contract, validation, registry, reference engine, and versioned storage |
| 5 | REST API | ✅ Built: registration, connections, idempotent job submit, status and result, and stateless metric validation, tested against real PostgreSQL. It stores and announces jobs; workers (Component 6) run them |
| 6 | Worker service | ✅ Built: Kafka consumer, atomic claims with leases, heartbeats and fencing, retries with backoff, expired-lease recovery, dual-write recovery (dispatcher), reconciliation of ambiguous commits, asynchronous offset commits, graceful shutdown, liveness and readiness. Tested with real PostgreSQL, real Kafka, and real worker processes |
| 7 | Infrastructure (Docker, Kubernetes, logging) | 🚧 **Phase A built:** locked dependencies, API image, Docker Compose stack, real Kafka publisher, central configuration, JSON logging. **Phase B implemented, not declared complete:** worker image, Compose worker service, kind cluster and Kubernetes manifests, ordered deploys, probes, resources, operational queries, crash-recovery tests; one test fails under CPU contention (open) |
| 8 | Reference implementation and demo | ⬜ Planned |

### Implemented so far

`core/db` provides the transaction boundary, row locking, timestamp and append-only triggers, and a startup schema check. It is covered by 14 invariant tests that run against a real PostgreSQL instance.

`core/connectors` provides a provider-neutral connector interface, a registry, and a read-only PostgreSQL connector with query timeouts, a row cap, bound parameters, and typed, retry-classified errors. It is covered by 39 invariant tests, including a contract suite that runs the same checks against a fake provider and the Postgres one. Its `:name` placeholder scanner lives in `core/connectors/sqlscan.py` and is shared with the metric code.

`core/metrics` provides typed, bounded metric parameters, a sandboxed template validator that allows only `{% if %}` blocks around literal SQL (no value output, calls, loops, or includes), a renderer that returns SQL plus a separate bind dict, a content hash for each definition, and an output-column contract. It is covered by 65 invariant tests, one of which runs a rendered query through the real PostgreSQL connector.

`core/engines` defines one input and output contract for every statistical engine, an engine registry, and a runner that validates the data going in and the result coming out (a buggy custom engine fails one job instead of storing a wrong number). The reference engine compares each treatment with the control using Welch's t-test for continuous metrics and a two-proportion z-test for proportions, reporting the effect, standard error, confidence interval, and p-value. It is covered by 72 invariant tests: results are checked against SciPy and hand calculations, plus seeded simulations of error rates. One test runs a rendered metric through the real connector into the engine.

`core/models`, `core/services`, and `core/security` (migrations 0002 and 0003) are the persistence layer on PostgreSQL. Connections store credentials only as Fernet-encrypted tokens, and several keys can be configured so keys can be rotated. Metrics and engines have immutable versions numbered without gaps, even under concurrent registration; registering identical content returns the existing version. A job pins its metric version, engine version, connection, parameters, and a configuration hash, and is submitted with a client-supplied idempotency key through one atomic insert-or-find, so a retried request returns the original job and a reused key with a different request is rejected. The job lifecycle (claim, lease, heartbeat, reclaim, fail, requeue, complete) is made of compare-and-set operations fenced on a per-claim attempt counter: a worker whose lease expired and whose job was reclaimed can neither update the job nor store a result. The database itself enforces immutability, legal status transitions, and that a result exists exactly when its job has succeeded (checked at commit), so the rules hold even if code bypasses the services. It is covered by 103 invariant tests against real PostgreSQL, using real threads for the concurrency cases and raw SQL to prove the database rules, and by deliberate breakage of the code to confirm the tests notice. These services are the mechanisms; the worker service (Component 6, below) decides when to call them.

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

**What this is and is not.** A 202 means the job is recorded in Postgres, not that anything is running it. The API stores jobs and answers questions about them; it never runs an analysis or connects to a user's database. Workers (Component 6) claim and run the jobs; with no worker running, a submitted job stays `queued`.

**Recovery from the dual-write gap (Q1)** is handled on the worker side, and the API is unchanged. If the API process dies, or publishing is not confirmed, after the job is committed, the job is `queued` with no message. The workers' dispatcher finds such jobs after a grace period and announces them (see [The worker service](#the-worker-service-component-6)). The gap itself is still demonstrated by a test against a real broker.

**Security assumption: trusted network only.** V1 has no authentication, authorization, or rate limiting (Q15). Anyone who can reach the API can register metrics and connections, submit jobs, and read results. Do not expose it beyond a trusted network.

With a database configured, `create_app` validates `STATLOOM_SECRET_KEY` at startup and refuses to start if it is missing or malformed (it names the variable, never the key).

The API is covered by 63 invariant tests (39 for the foundation and validation endpoint, 24 for registration, connections, and jobs), including the secret never leaving the system, commit-before-publish checked from a second database connection, a failed publish leaving the job stored, and 12 simultaneous identical submits producing one job and one publish. Deliberate breakage of the API (18 mutations in all) confirmed the tests notice.

**Infrastructure (Component 7, Phase A).** `core/config.py` reads and validates all deployment settings at startup; an error names the variable and never the value, and `DATABASE_URL` and the encryption key are masked everywhere. `core/api/kafka_publisher.py` is the real job publisher: one shared idempotent producer (`acks=all`) that publishes the job id (key) and `{"job_id": ...}` (value) to the topic `statloom.jobs` (6 partitions, replication factor 1 locally) and waits for the broker's acknowledgement, bounded by a deadline (5 seconds by default). A publish that is not confirmed is reported as failed, which means *delivery not confirmed*, not necessarily *not delivered*: duplicates are possible and must be tolerated downstream. `core/api/main.py` builds the API from the environment; an unreachable database does not stop startup (`/readyz` answers 503). `core/logging.py` writes one JSON object per line with allow-listed fields and treats third-party loggers as untrusted. Setup steps (migrations, topic creation) run once, separately from the API. The topic setup verifies an existing topic's settings instead of accepting it, and after creating a topic it waits (within its timeout) for the new topic's metadata to become readable. That wait was added in Component 6: on this setup a metadata read straight after a successful creation failed in 22 of 150 measured creations.

It is covered by 95 tests (31 configuration, 16 logging, 19 on the infrastructure files, 16 Kafka publisher against a real broker, 13 API wiring against real Postgres and Kafka) and a manual container smoke test (`scripts/smoke.sh`, 14 of 14 checks). Thirty deliberate breakages of the new code and files were each caught by a test. After a Kafka-test instability was traced to addressing the local broker as `localhost` (which can resolve to IPv6 first, which Docker does not publish), the broker is advertised and addressed as `127.0.0.1`; the Kafka and wiring tests then passed 10 of 10 consecutive sessions.

**Infrastructure (Component 7, Phase B): worker deployment.** *Implemented; verification mostly complete; not declared complete.*

- **Images.** `docker/Dockerfile.worker` mirrors the API image: the same digest-pinned base, the locked install without dev dependencies, non-root UID 10001, only `core/` copied. Both images run `tini` as PID 1, so a `SIGTERM` arriving before the worker installs its handler is not ignored (with Python as PID 1 it was, in a measured experiment). `.dockerignore` is an allowlist: only `pyproject.toml`, `uv.lock`, `alembic.ini` and `core/` reach the build context.
- **Compose.** A `worker` service with no fixed name, ports or hostname scales with `docker compose up --scale worker=N`; it waits for migrations and topic setup and gets a 75 s stop grace period (the worker ends itself at most 55 s after `SIGTERM`).
- **Kubernetes (kind).** `k8s/` holds a pinned single-node kind cluster, base manifests (API Deployment and Service, worker Deployment, migration and topic Jobs, a content-hashed ConfigMap, an example Secret) and development-only Postgres and Kafka StatefulSets. `scripts/k8s/deploy.sh` applies configuration, backing services, the setup Jobs (named per deploy, so an earlier success can't count) and then the application, and stops if setup fails. Workers have startup and liveness probes on `/healthz` (never dependent on Postgres or Kafka) and readiness on `/readyz`, requests and limits (250m/1 CPU, 256Mi/768Mi), `terminationGracePeriodSeconds: 75` and a hardened security context.
- **Readiness change in the worker.** Readiness now also requires the jobs topic to exist (a bounded metadata request that never auto-creates the topic). Without it, a worker stayed ready after its topic was deleted.
- **Crash recovery.** Tests kill a worker's process with `SIGKILL` mid-job (not `kubectl delete --force`, which still delivers `SIGTERM`) and verify, from a test-only transition record, that the lease expired, a different worker identity reclaimed the job with a higher attempt number, and exactly one result was stored. A variant requires a different pod. This demonstrates recovery in these scenarios; it is not a universal guarantee, and the computation itself can run more than once.
- **Operational queries.** `ops/job_queries.sql` holds nine read-only SQL queries (status counts, queued breakdown, retries, leases, expired leases, failures, completions, attempt distribution, result integrity), run with `scripts/ops_query.sh compose|k8s <name>`.

**Verification (one machine, local only).** The default test suite: **993 passed, 38 skipped** in three consecutive runs (the 38 are the Docker and Kubernetes tests, skipped with a stated reason unless `STATLOOM_DEPLOY_TESTS` enables them). Image and Compose tests: **20 of 20 in five consecutive sessions**. Kubernetes tests: **18 of 18 in each of three rounds, each on a freshly created cluster**. 21 deliberate breakages of the new code and configuration were each caught by a test. These runs show the pieces coordinate correctly on one laptop; they are not performance or multi-machine measurements.

**Open issue: recovery after a Kafka outage under CPU contention.** When the Kubernetes tests were run once with the node's CPUs deliberately saturated, one test failed: a job submitted while Kafka was down stayed `queued` for the full five minutes after Kafka returned, while a worker kept re-announcing it on Kafka. No job was claimed twice or given a wrong result; the job simply never ran within the test's deadline. The same test passed in all four runs without contention. The cause has not been established yet and is under investigation, so Phase B is not marked complete.

**Other Phase B limitations.** If the jobs topic is deleted and recreated while workers run, they skip part of it until restarted. Deployment is single-node: node loss and network partitions are untested. Postgres and Kafka in Compose and in the cluster are for development only. Secrets reach containers as environment variables.

### The worker service (Component 6)

`core/worker` turns a stored job into a stored result. It is started with `python -m core.worker.main`, reads the same configuration as the API plus `WORKER_*` settings, and joins the Kafka consumer group `statloom-workers`.

**Execution lifecycle.** For each message the worker parses the job id strictly, reads the job, and claims it with one compare-and-set `UPDATE` that also starts a lease and increments the attempt number. It then pauses its partitions (it keeps polling, so it stays in the group) and hands the attempt to its executor thread. The executor loads the pinned metric, engine, and connection, renders the query, runs it read-only against the user's database, runs the engine, and stores the result and `succeeded` in one fenced transaction. Only after that outcome is durable does the main thread commit the Kafka offset. No Statloom transaction is open while the user's query or the engine runs.

**Claims, leases, heartbeats, and fencing.** A lease is set on the database clock. A lease keeper thread renews it with its own connection, and the worker estimates its own deadline conservatively from a monotonic clock, measured from when each request was *sent*. If that local estimate runs out, the worker starts no new step. Whether a write is accepted is decided only by the database: every write is fenced on `(claimed_by, attempt_count)`, so a frozen worker whose job was reclaimed stores nothing. An `AttemptGuard` lets exactly one outcome (complete, fail-and-retry, or a release) begin per attempt.

**Retries.** Typed errors from the connector, metric, and engine layers are classified once: connection failures and query timeouts retry, everything else fails the job. A retry is scheduled in the database: the failure and the requeue are one transaction that sets `available_at` to now plus an equal-jitter exponential backoff (defaults: 10 s base, 300 s cap, exponent clamped). A database trigger refuses to start a job before `available_at` and bounds the delay to one hour. Every attempt counts toward `max_attempts` (default 3), including attempts lost to crashes and shutdowns.

**Recovery.** A recovery thread, which needs only Postgres, fails expired jobs that are already at their attempt cap and then reclaims at most one other expired job per pass and runs it. Recovery comes no sooner than one lease after the last good heartbeat; no upper bound on recovery latency is claimed.

**The dual-write gap.** A dispatcher thread announces queued jobs that were never announced (after a 30 s grace) or whose retry has come due, one job at a time: pick (`FOR UPDATE SKIP LOCKED`), mark by compare-and-set in a `job_announcement` table, then publish. The compare-and-set, not the lock, makes concurrent dispatchers safe. Cycles are bounded in time and stop after two consecutive publish failures. This is a sweeper over a bookkeeping table, chosen instead of a transactional outbox so that the API's submit path stays unchanged.

**Ambiguous database commits.** A connection error during `COMMIT` does not say whether the write applied. The worker never guesses: it reads the job through a new connection and decides from the fence whether the write applied, whether the attempt is still its own (and the same write is offered again), or whether the job has moved on. If it cannot read, the message is not acknowledged.

**Offsets and acknowledgement.** Offsets are committed explicitly and only after a message's disposition is durable and known: the job finished, a retry was scheduled, or a successful read showed there was nothing to do (already finished, still leased by a live owner, not yet due, unknown job, malformed message). A database outage or an unexpected error holds the message and never acknowledges it. A commit never names an offset past a delivered but unprocessed message, and every rebalance starts a new assignment generation whose predecessors can no longer commit. Commits are asynchronous, because a synchronous commit with the broker down blocked the calling thread for 30.25 s in a measurement. Asynchronous commit answers can arrive out of order (reproduced on a real broker), so each commit request carries a unique token in its offset metadata and every answer is matched by that token.

**Shutdown.** `SIGTERM` starts a ladder with one deadline measured from the signal: stop taking work, let the running job finish within a grace period (30 s), otherwise release it with a fenced fail-and-requeue, run bounded cleanup, and if the process is still alive at 55 s, exit with code 3. A second signal exits at once. Database pools are disposed only when no thread that could still use them is alive.

**Health.** `GET /healthz` (liveness, port 8081) fails only when a loop stops making progress or a job exceeds its maximum runtime; it never depends on Postgres or Kafka, so an outage does not cause restarts. `GET /readyz` (readiness) requires fresh evidence: a recent successful Postgres probe, a live broker and a steady consumer-group join from the Kafka client's statistics, and a healthy lease for the running job.

#### Execution guarantees

| | Guarantee | Basis |
|---|---|---|
| Persisted result | At most one result and one final state per job | Database rules (`UNIQUE(job_id)`, fenced writes, result and status committed together); verified by concurrency, crash, zombie and shutdown tests with real processes |
| Statistical computation | **Not** exactly-once. It can run again after a crash or `kill -9` once the query has started, after a lost lease or a frozen worker, after a shutdown release, and when a job is reclaimed | By design: a crashed worker cannot be told apart from a slow one. Only the first fenced outcome is kept |
| Finished jobs | A redelivered message for a job that is already finished is acknowledged by a read and never re-runs the job | Verified (scripted and real-broker consumer tests) |
| Delivery | At least once; duplicates are harmless because the claim decides | Verified |
| Announcement and recovery | Eventual, provided Postgres (and, for announcement, Kafka) are reachable and a worker has capacity | Demonstrated with small parameters; no latency bound |

**Verification.** 467 tests cover Component 6, against real PostgreSQL, real Kafka (including a private broker that a test can stop and restart), a real read-only user database, and real worker processes killed with `SIGKILL` at each step boundary, frozen with `SIGSTOP`, and shut down at each level of the ladder. Ambiguous commits are tested both by simulation and through a TCP fault-injection proxy that severs a real Postgres connection mid-commit. Deliberate breakages (mutations) were applied one at a time and the file restored afterwards: the 48 planned ones plus variants during implementation, 24 in a remediation pass that followed an independent review, and 10 in a final targeted fix. Each was caught by its intended tests, except a handful reported as equivalent or as masked by a second, redundant protection. The Kafka- and process-heavy test files passed 10 consecutive sessions and 3 sessions under deliberate CPU saturation; after the final fix, the consumer test files passed another 10 consecutive sessions and the full suite passed.

**Limitations.** One job per worker process, so a long job blocks its partition (head-of-line blocking), and the partition count (default 6) caps the number of consuming workers. No latency or throughput figures are claimed; nothing was load-tested. A native extension that holds Python's GIL beyond the shutdown deadline can only be ended by the orchestrator's `SIGKILL`. Shutdowns and crashes consume attempts. Some behaviour is established by reasoning rather than tests (for example, that the broker's committed offset can move backwards after a retried commit, which causes only harmless redelivery), and a few relied-on Kafka client behaviours are measured properties of the pinned client version rather than documented contracts. The worker is not yet packaged as an image or deployed on Kubernetes.

The default test suite has **993 tests passing and 38 skipped**: 14 database, 39 connector, 65 metric, 72 engine, 63 API, 104 persistence and security, 95 infrastructure (Component 7 Phase A), 467 worker (Component 6, including 56 for migration 0004 and the announcement service), and 74 added by Component 7 Phase B (manifest, infrastructure, operational-query and topic-readiness tests). The 38 skipped are the opt-in Docker and Kubernetes tests in `tests/deploy/`.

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

# the worker (Component 6)
.venv/bin/pytest tests/invariants/test_job_retry_schema.py tests/invariants/test_worker_messages.py tests/invariants/test_worker_retry.py tests/invariants/test_worker_settings.py tests/invariants/test_worker_partitions.py tests/invariants/test_worker_guard.py -q   # Postgres only, no Kafka
.venv/bin/pytest tests/invariants/test_worker_lease.py tests/invariants/test_worker_reconcile.py tests/invariants/test_pg_fault_proxy.py tests/invariants/test_worker_pipeline.py -q   # Postgres, fault proxy, user database
.venv/bin/pytest tests/invariants/test_worker_consumer_machine.py tests/invariants/test_worker_recovery.py -q   # scripted Kafka client, real Postgres
.venv/bin/pytest tests/invariants/test_worker_consumer.py tests/invariants/test_worker_dispatcher.py tests/invariants/test_worker_remediation.py -q   # real Kafka (Docker)
.venv/bin/pytest tests/invariants/test_worker_processes.py tests/invariants/test_worker_health.py tests/invariants/test_worker_runtime.py -q   # real worker processes; slowest (several minutes)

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

The Compose file starts Postgres, a single-node Kafka (KRaft), a one-shot step that creates or verifies the jobs topic, a one-shot migration step, then the API and a worker, in that order. It is for development only: one broker, plaintext, no authentication, and every published port is bound to `127.0.0.1`.

```bash
cp .env.example .env     # then set POSTGRES_PASSWORD and STATLOOM_SECRET_KEY in .env (see the comments in it)
docker compose up --build
docker compose up -d --scale worker=3   # three workers, sharing the topic's 6 partitions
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

**What the stack does:** it accepts and stores jobs, publishes their ids to Kafka, and runs them in the worker service. The worker's timings can be overridden in `.env` with any `WORKER_*` setting. `scripts/smoke.sh` starts its stack with `--scale worker=0` because it checks the API's publishing in isolation.

### Run a worker

```bash
export DATABASE_URL=... STATLOOM_SECRET_KEY=... KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9094   # the same settings as the API
.venv/bin/python -m core.worker.main
curl -s localhost:8081/healthz; curl -s localhost:8081/readyz
```

The worker does not run migrations: run `alembic upgrade head` first (migration 0004 adds the retry and announcement schema); a worker whose database schema is behind stays alive but not ready, and does not consume. With Postgres or Kafka unreachable the worker stays alive and not ready, and keeps retrying; an invalid setting exits with code 1 and names the variable. `SIGTERM` drains and exits 0; a second signal exits 2; a forced exit at the shutdown deadline is code 3. The test suite starts real worker processes this way; running a worker against the Compose stack from the host has not been part of the verified smoke test.

Worker settings (every default is an initial estimate, not a measured optimum; startup rejects combinations that break the timing arithmetic, for example a heartbeat longer than a third of the lease):

| Variable | Default | Meaning |
|---|---|---|
| `WORKER_LEASE_SECONDS`, `WORKER_HEARTBEAT_SECONDS` | `60`, `15` | Lease length and heartbeat interval |
| `WORKER_RETRY_BASE_SECONDS`, `WORKER_RETRY_CAP_SECONDS` | `10`, `300` | Backoff for transient failures |
| `WORKER_FIRST_ANNOUNCE_GRACE_SECONDS` | `30` | How long a new job may wait for the API's own announcement before the dispatcher announces it |
| `WORKER_RECOVERY_INTERVAL_SECONDS`, `WORKER_DISPATCH_INTERVAL_SECONDS` | `15`, `10` | How often recovery and the dispatcher run (jittered) |
| `WORKER_SHUTDOWN_GRACE_SECONDS` | `30` | Time a running job gets to finish after `SIGTERM`; the hard exit follows at grace + 15 + 10 s |
| `WORKER_QUERY_TIMEOUT_SECONDS`, `WORKER_MAX_ROWS` | `30`, `100000` | Passed to the user-database connector |
| `WORKER_JOB_MAX_RUNTIME_SECONDS`, `WORKER_LIVENESS_STALL_SECONDS` | `3600`, `120` | Liveness thresholds |
| `WORKER_HEALTH_PORT` | `8081` | `/healthz` and `/readyz` |

The full list (timeouts, budgets, batch sizes) and the validation rules are in `core/config.py` (`WorkerSettings`).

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

### Deploy to a local Kubernetes cluster (kind)

Needs Docker, `kubectl` and kind **v0.33.0** (the cluster definition is pinned to it; `up.sh` refuses other versions).

```bash
scripts/k8s/up.sh                         # one-node cluster "statloom"; the API will be on 127.0.0.1:18080
scripts/k8s/deploy.sh kind                # build, load images, then config -> Postgres/Kafka -> setup Jobs -> API + workers
curl -s 127.0.0.1:18080/readyz
kubectl -n statloom scale deployment/worker --replicas=3   # a later deploy resets replicas to the manifest
scripts/ops_query.sh k8s status_counts    # read-only operational queries (ops/job_queries.sql)
scripts/k8s/down.sh                       # deletes the cluster and all its data
```

`deploy.sh` generates the Secret (database password and encryption key) the first time and never prints it; Postgres and Kafka in the cluster are for development only. The overlay `kind-test` uses short worker timings for the tests. To run the deployment tests: `STATLOOM_DEPLOY_TESTS=image,compose,k8s .venv/bin/python -m pytest tests/deploy -rs` (they take tens of minutes and create their own projects and clusters).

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
