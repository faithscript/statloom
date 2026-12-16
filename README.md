# Statloom

Statloom is a distributed platform for running statistical analyses. Bring your own database, SQL metric definitions, and Python statistical engine; Statloom handles job submission, concurrent execution across workers, retries, crash recovery, and traceable result storage.

Teams usually already have their data, their definitions of what to measure, and their preferred statistical methods. What they lack is the infrastructure in between: something that runs many analyses at once, survives crashes and duplicate deliveries, retries what is worth retrying, and stores exactly one result per job, traceable to what produced it. Statloom is that infrastructure, kept separate from the analysis itself. Its scope and acceptance criteria are in the [project specification](version.md).

## Core Capabilities

- **Bring your own database.** A connector interface with a read-only PostgreSQL provider: bound parameters, query timeouts, row caps, and typed errors that are classified as retryable or permanent. Credentials are stored only as encrypted tokens, with key rotation.
- **Metrics as code.** Parameterized SQL templates written against your own schema, validated at registration, rendered to SQL plus bound parameters (values never enter the SQL text), content-hashed, and versioned immutably.
- **Pluggable statistical engines.** Custom Python engines behind one validated input and output contract, plus a reference engine (Welch's t-test, two-proportion z-test).
- **Idempotent submission and traceability.** A REST API with client-supplied idempotency keys. Every job pins the exact metric version, engine version, connection, and parameters, so each result traces back to what produced it.
- **Distributed, fault-tolerant execution.** Workers consume job ids from Kafka, claim jobs atomically in PostgreSQL under leases with fencing, retry transient failures with jittered backoff, and recover jobs from crashed or frozen workers.
- **Exactly one stored result per job**, under duplicate messages, crashes, retries, and ambiguous database commits. The computation itself may run more than once (see [Execution Guarantees](#execution-guarantees)).
- **Deployment.** Locked dependencies, API and worker images (digest-pinned base, `tini` as PID 1, non-root), a Docker Compose stack whose workers scale with `--scale worker=N`, and Kubernetes manifests for a local kind cluster with ordered deploys, health probes, resource limits, and graceful termination.
- **Operational visibility.** JSON logs with allow-listed fields that cannot leak secrets, health and readiness endpoints, and read-only SQL queries for job status, leases, retries, and result integrity.

## Architecture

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
PG[("Statloom Postgres<br/>registries, jobs, results,<br/>announcements")]

Client -->|"Submit / Poll / Fetch"| API
API -->|"1. Store job"| PG
API -.->|"2. Publish job id"| K
W -.->|"2b. Re-announce (dispatcher)"| K
K <-->|"3. Deliver job id<br/>8. Commit offset"| W
W -->|"4. Claim job (lease)"| PG
W -->|"5a. Render metric"| MET
W -->|"5b. Execute SQL"| CONN
CONN --> UDB
W -->|"6. Compute statistics"| ENG
W -->|"7. Save result and status"| PG
```

**Control flows through the queue; truth lives in the database.** Kafka carries only job ids. A worker receives an id, claims the job in Postgres under a lease, renders the metric into a query, fetches the data through a read-only connector, runs the pinned engine, and writes the result and the job's final status in one fenced transaction. Only then does it commit the Kafka offset. The dashed edges are the two ways an id reaches Kafka: the API publishes once after its commit, and the workers' dispatcher re-announces any queued job that was never announced or is due for a retry.

### Inside a worker

One worker is one OS process running one job at a time; scaling out means more processes.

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
H -.-> K
```

Each role has its own small connection pool, so a busy executor cannot starve a heartbeat of a connection. Recovery needs only Postgres, so a Kafka outage cannot stop lease recovery. No Statloom transaction is open while the user's query or the engine runs.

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

The database enforces every edge with triggers, including "never claimed before `available_at`", and checks at commit time that a result exists exactly when its job has succeeded. The rules hold even for code that bypasses the services.

## Distributed Execution

**Claims, leases, and fencing.** A worker claims a job with one compare-and-set `UPDATE` that sets a lease on the database clock and increments the job's attempt number. A lease-keeper thread renews the lease with its own connection; the worker estimates its own deadline from a monotonic clock, measured from when each request was sent, so its estimate can only err early. Every write is fenced on `(claimed_by, attempt_count)`: a worker that froze and lost its job to another worker can neither update the job nor store a result. Only one outcome (complete, fail-and-retry, or release) may begin per attempt.

**Retries.** Errors from the connector, metric, and engine layers are classified once: connection failures and query timeouts retry, everything else fails the job. The failure and the requeue are one transaction that sets `available_at` to now plus an equal-jitter exponential backoff (10 s base, 300 s cap by default); the database refuses to start a job early. Every attempt counts toward `max_attempts` (default 3), including attempts lost to crashes and shutdowns.

**Recovery.** A recovery thread finds jobs whose lease has expired, fails those already at their attempt cap, and reclaims and runs the others under a new attempt number. Recovery comes no sooner than one lease after the last successful heartbeat.

**The dual-write gap.** The API commits a job, then publishes its id. If the publish fails or the process dies in between, the job is stored but never announced. Rather than change the submit path to a transactional outbox, every worker runs a dispatcher: it picks queued jobs that were never announced (after a 30 s grace) or whose retry is due (`FOR UPDATE SKIP LOCKED`), marks them by compare-and-set in a `job_announcement` table, and publishes. The compare-and-set, not the lock, makes concurrent dispatchers safe.

**Ambiguous commits.** A connection error during `COMMIT` doesn't say whether the write happened. The worker never guesses: it reads the job back on a new connection and decides from the fence whether the write applied, whether the attempt is still its own (and offers the same write again), or whether the job has moved on. If it can't read, the message is not acknowledged.

**Offsets.** Offsets are committed only after a message's disposition is durable and known (finished, retry scheduled, or nothing to do), never past a delivered but unprocessed message, and never by a stale partition assignment. An outage holds the message instead of acknowledging it. Commits are asynchronous, because a synchronous commit with the broker down blocked for 30.25 s in a measurement. Asynchronous answers can arrive out of order (reproduced on a real broker), so each commit carries a unique token in its offset metadata and every answer is matched by token.

**Shutdown and health.** `SIGTERM` starts a ladder with one deadline: stop taking work, let the running job finish within 30 s, otherwise release it with a fenced fail-and-requeue, clean up within bounds, and exit by 55 s at the latest (code 3 if forced). Liveness (`/healthz`) fails only when a loop stops making progress, a job exceeds its maximum runtime, or the Kafka consumer stops fetching while its group is up and it has unpaused partitions; never because Postgres or Kafka is down, so an outage causes no restart storm. Readiness (`/readyz`) needs fresh evidence that Postgres and the schema, the Kafka consumer group, and the jobs topic are all usable.

**Containers and Kubernetes.** `tini` runs as PID 1, because Python as PID 1 ignored a `SIGTERM` during start-up in a measured experiment. The Kubernetes worker Deployment uses startup and liveness probes on `/healthz`, readiness on `/readyz`, and `terminationGracePeriodSeconds: 75`: the worker's 55 s shutdown budget plus a 20 s margin. A test derives the budget from each configuration and enforces that rule. Rolling updates start a new worker before stopping an old one. `scripts/k8s/deploy.sh` applies configuration, the backing services, and the migration and topic Jobs (named per deploy, so an earlier success can't stand in for this one) before the application, and stops if setup fails.

## Execution Guarantees

| | Guarantee | Basis |
|---|---|---|
| Persisted result | At most one result and one final state per job | Database rules (`UNIQUE(job_id)`, fenced writes, result and status in one transaction); verified with concurrent, crashed, frozen, and stopped worker processes |
| Computation | **Not** exactly-once: it can run again after a crash, a lost lease, a frozen worker, a shutdown release, or a reclaim | By design: a crashed worker can't be told apart from a slow one. Only the first fenced outcome is kept |
| Delivery | At least once; duplicates are harmless because the claim decides | Verified |
| Finished jobs | A redelivered message for a finished job is acknowledged after a read and never re-runs the job | Verified |
| Announcement and recovery | Eventual, provided Postgres (and, for announcement, Kafka) is reachable and a worker has capacity; no latency bound | Demonstrated with real processes, containers, and pods. **Open:** under deliberate CPU contention a worker's Kafka consumer can stop fetching after an outage; a liveness check restarts it (see [Known Limitations](#known-limitations)) |
| Engine output | A result that violates the output contract (shape, types, non-finite values) fails the job instead of being stored | Validated by the runner. This catches contract violations, **not** statistically wrong but well-formed results from a custom engine |

If two runs of the same job could produce different answers (a non-deterministic engine, or data that changed in between), whichever commits first is kept.

## Extensibility

**A metric** is plain SQL in your own dialect with `:name` placeholders and optional `{% if %}` blocks. Values are bound by the driver, never written into the SQL text.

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

The query must return `variant` and `value` columns (optionally `unit_id`).

**An engine** consumes the same validated input and returns the same validated output as every other engine:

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

A custom engine is a class that declares its name, version, supported metric types, and parameters, implements `run`, and is registered with `@register("name")`. **A connector** implements the provider-neutral interface in `core/connectors` and registers itself the same way. No core code changes in either case.

## Getting Started

**Docker Compose** (development stack: Postgres, single-node Kafka, topic setup, migrations, the API, and workers; every port bound to `127.0.0.1`):

```bash
git clone https://github.com/faithscript/statloom.git && cd statloom
cp .env.example .env                    # set POSTGRES_PASSWORD and STATLOOM_SECRET_KEY (a Fernet key; see the comments)
docker compose up --build -d
docker compose up -d --scale worker=3   # three workers sharing the topic's 6 partitions
curl -s localhost:8000/readyz           # 200 once migrations have run
scripts/ops_query.sh compose status_counts
docker compose down                     # keeps the database volume (down -v removes it)
```

**Kubernetes** (a local one-node kind cluster; needs Docker, `kubectl`, and kind v0.33.0, which the cluster definition is pinned to):

```bash
scripts/k8s/up.sh                       # cluster "statloom"; the API will be on 127.0.0.1:18080
scripts/k8s/deploy.sh kind              # build and load images; config -> Postgres/Kafka -> setup Jobs -> API + workers
curl -s 127.0.0.1:18080/readyz
kubectl -n statloom scale deployment/worker --replicas=3   # the next deploy resets this to the manifest's value
scripts/ops_query.sh k8s expired_leases
scripts/k8s/down.sh                     # deletes the cluster and all its data
```

`deploy.sh` generates the database password and encryption key the first time and never prints them. Postgres and Kafka in both setups are for development only.

**Configuration** comes from the environment and is validated at start-up; an error names the variable, never its value.

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | `postgresql+psycopg://...` (sensitive) |
| `STATLOOM_SECRET_KEY` | required | One or more Fernet keys, newest first (sensitive) |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9094` | Comma-separated `host:port`; use `127.0.0.1`, not `localhost`, for a local broker |
| `KAFKA_JOBS_TOPIC`, `KAFKA_JOBS_PARTITIONS` | `statloom.jobs`, `6` | The jobs topic (key = job id) |
| `PUBLISH_TIMEOUT_SECONDS` | `5` | Bounds a whole publish |
| `KAFKA_CONSUMER_DEBUG` | empty (off) | Diagnostics: librdkafka debug contexts for the worker's consumer (`cgrp`, `consumer`, `fetch`, `broker`, `topic`) |
| `WORKER_LEASE_SECONDS`, `WORKER_HEARTBEAT_SECONDS` | `60`, `15` | Lease length and heartbeat interval |
| `WORKER_RETRY_BASE_SECONDS`, `WORKER_RETRY_CAP_SECONDS` | `10`, `300` | Backoff for transient failures |
| `WORKER_SHUTDOWN_GRACE_SECONDS` | `30` | Time a running job gets after `SIGTERM` (hard exit at grace + 25 s) |
| `WORKER_QUERY_TIMEOUT_SECONDS`, `WORKER_MAX_ROWS` | `30`, `100000` | Limits on the user-database query |
| `WORKER_HEALTH_PORT` | `8081` | `/healthz` and `/readyz` |
| `WORKER_FETCH_STALL_SECONDS` | `120` | Liveness fails after this long without a fetch request while the group is up and a partition is assigned and unpaused (minimum 30) |

Worker defaults are initial estimates, not tuned values; start-up rejects combinations that break the timing arithmetic (for example a heartbeat longer than a third of the lease). The full list is in `core/config.py`.

**Development.** Python 3.12, [`uv`](https://docs.astral.sh/uv/), PostgreSQL tools (`initdb`, `pg_ctl`) or a server you can create databases on, and Docker for the Kafka tests:

```bash
uv sync --frozen --python 3.12          # the exact locked versions, with the dev group
.venv/bin/pytest -q                     # starts a throwaway Postgres and Kafka container automatically
STATLOOM_DEPLOY_TESTS=image,compose,k8s .venv/bin/pytest tests/deploy -rs   # container and cluster tests (tens of minutes)
```

Set `TEST_PG_URL` or `KAFKA_TEST_BOOTSTRAP` to use your own servers; `STATLOOM_SKIP_KAFKA=1` skips the Kafka tests explicitly (otherwise they fail with instructions when no broker is available).

## API Reference

| Endpoint | Behavior |
|---|---|
| `GET /healthz`, `GET /readyz` | Liveness; readiness (Postgres reachable, schema current) |
| `POST /v1/metrics/validate` | Dry run: checks a template and returns its content hash and the SQL and parameters a worker would run |
| `POST /v1/connections`, `GET /v1/connections/{id}` | Register a connection (config checked, never connected to; secret encrypted, never returned); connections are immutable |
| `POST /v1/metrics`, `POST /v1/metrics/{id}/versions`, `GET /v1/metrics/{id}/versions/{n}` | Register a metric and its immutable versions; identical content returns the existing version |
| `POST /v1/engines`, `POST /v1/engines/{id}/versions`, `GET /v1/engines/{id}/versions/{n}` | The same for engines |
| `POST /v1/jobs` | Requires `Idempotency-Key`. Validates everything before storing, commits the job as `queued`, publishes its id, answers **202**. Same key and request → the original job (`Idempotent-Replayed: true`); same key, different request → 409 |
| `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/result` | Status; the result with its traceability record (409 while not finished or after a failure) |

A 202 means the job is recorded, not that it is running. Errors share one format with a stable code and never echo submitted values; request bodies are size-limited and unknown fields are rejected.

## Testing and Verification

Tests run against real systems: PostgreSQL for everything stateful, a real Kafka broker, a real read-only user database, real worker processes, real containers, and a real Kubernetes cluster. There are no database mocks.

| Suite | Result |
|---|---|
| Default suite (`pytest`) | **993 passed, 38 skipped** in three consecutive runs; the 38 are the opt-in container and cluster tests, which report why they were skipped |
| Image and Compose tests | 20 of 20 in five consecutive sessions |
| Kubernetes tests | 18 of 18 in each of three rounds, each on a freshly created kind cluster |
| Kubernetes tests under deliberate CPU contention | 13 of 13 in the latest run; earlier runs hit the consumer stall below |
| Container smoke test (`scripts/smoke.sh`) | 14 of 14 |

**Failure injection.** Worker processes are killed with `SIGKILL` at each step boundary, frozen with `SIGSTOP`, and stopped at each level of the shutdown ladder. A TCP fault-injection proxy severs a real Postgres connection in the middle of a `COMMIT`. A private Kafka broker is stopped and restarted mid-test. In Compose and Kubernetes, Postgres and Kafka are taken down and restored while jobs run, and worker processes are killed mid-job from the node, not with `kubectl delete --force`, which still delivers `SIGTERM`. A test-only transition record (a trigger installed only in the tests' throwaway database) then proves that the lease expired, a different worker identity reclaimed the job under a higher attempt number, and exactly one result was stored. One variant requires recovery by a different pod.

**Mutation testing.** Each layer was deliberately broken, one change at a time (for example removing a fence check, publishing before committing, pointing liveness at readiness, removing `tini`), and the tests were required to fail for the intended reason. Each mutation was caught, except a few reported as equivalent or as masked by a second, redundant protection.

**What this does not show.** These runs show that the pieces coordinate correctly on one machine. Running under deliberate CPU contention checks correctness margins, not performance. No throughput, latency, or recovery-time benchmarks have been done yet.

## Known Limitations

- **Open: consumer stall after an outage under CPU contention.** With the node's CPUs saturated, a worker's Kafka consumer (librdkafka 2.16.0) sometimes stops sending fetch requests after a Kafka or Postgres outage, while its group membership stays healthy, so jobs on its partitions stay `queued`. Nothing is claimed twice or stored wrongly, and a restart clears it. Two mitigations are in place: the consumer re-bootstraps after 30 s instead of librdkafka's 300 s, and liveness fails when the consumer stops fetching for `WORKER_FETCH_STALL_SECONDS` (default 120) while its group is steady and it has unpaused partitions, so Kubernetes restarts it. The root cause in the client library is not identified, and the liveness check has not yet been observed catching a real stall in the cluster.
- **Security:** no authentication, authorization, or rate limiting. Run it on a trusted network only. Secrets reach containers as environment variables.
- **Deployment scope:** a single machine. Kubernetes runs on a one-node kind cluster; node loss, network partitions, and multi-machine behaviour are untested. Postgres and Kafka in Compose and kind are development-only (one broker, replication factor 1, plaintext).
- **Throughput model:** one job per worker process, so a long job blocks its partition, and the partition count (default 6) caps the number of consuming workers.
- **Recreating the jobs topic** under running workers makes them skip messages until they are restarted.
- **Engines run in the worker's process** with no isolation; a native extension holding Python's GIL past the shutdown deadline can only be stopped by `SIGKILL`. Engine code is trusted, and an engine version's identity is not verified against its code.
- **Traceability records configuration and versions,** not a snapshot of the source data; a re-run after the data changes may differ.
- **Statistical scope:** two-sample comparisons of means and rates, with no multiple-comparison correction. Only PostgreSQL is supported as a user database.
- **Credential rotation** means registering a new connection; there is no re-encryption tool.
- Some worker behaviour relies on measured properties of the pinned Kafka client version (for example, commit metadata echoed in answers) rather than documented contracts.

## Technology Stack

| Area | Choice |
|---|---|
| Language and API | Python 3.12, FastAPI, Pydantic |
| Persistence | PostgreSQL, SQLAlchemy 2, Alembic |
| Messaging | Apache Kafka 3.9 (KRaft), `confluent-kafka` |
| Metric templates | Jinja2 (sandboxed, `{% if %}` blocks only) |
| Statistics | NumPy, SciPy |
| Secrets | `cryptography` (Fernet, with key rotation) |
| Dependencies | `uv` with `uv.lock` |
| Containers and orchestration | Docker, Docker Compose, `tini`, Kubernetes (kind), Kustomize |
