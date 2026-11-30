-- ops/job_queries.sql: read-only operational queries over the job tables (Component 7 Phase B, B7).
--
-- Each query starts with a `-- name: <query>` line and ends with a semicolon. They only read, use the DATABASE clock
-- (now()), and need nothing beyond psql. Run one by name with the helper (it extracts the block and runs it in a
-- READ ONLY transaction):
--   Compose:     scripts/ops_query.sh compose status_counts
--   Kubernetes:  scripts/ops_query.sh k8s status_counts
-- or paste a block into any psql session connected to the application database.
--
-- Definitions shared with the worker (core/services/job_state.py):
--   * a lease has EXPIRED when status = 'running' AND lease_expires_at < now() (exactly find_expired's condition);
--   * started_at is set by the FIRST claim and kept, so a duration from started_at covers every attempt and retry wait;
--   * a requeued job keeps its last failure_code and attempt_count, so a queued job with attempt_count > 0 is a retry.
-- Durations are observations of the jobs in this database, not benchmarks.

-- name: status_counts
-- Jobs per status (all four, zero included) and, for 'queued', the age in seconds of the oldest queued job.
SELECT s.status,
       count(j.id) AS jobs,
       CASE WHEN s.status = 'queued'
            THEN round(extract(epoch FROM now() - min(j.created_at))::numeric, 1) END AS oldest_age_seconds
FROM (VALUES (1, 'queued'), (2, 'running'), (3, 'succeeded'), (4, 'failed')) AS s(ord, status)
LEFT JOIN job j ON j.status = s.status
GROUP BY s.ord, s.status
ORDER BY s.ord;

-- name: queued_breakdown
-- Queued jobs split by why they are waiting: available now; a retry still in its back-off (available_at in the
-- future); retries in total (attempt_count > 0); never announced on Kafka (no job_announcement row: the dispatcher's
-- case, e.g. a submit during a Kafka outage).
SELECT count(*)                                                   AS queued,
       count(*) FILTER (WHERE j.available_at <= now())            AS available_now,
       count(*) FILTER (WHERE j.available_at > now())             AS in_retry_backoff,
       count(*) FILTER (WHERE j.attempt_count > 0)                AS retries,
       count(*) FILTER (WHERE a.job_id IS NULL)                   AS never_announced
FROM job j
LEFT JOIN job_announcement a ON a.job_id = j.id
WHERE j.status = 'queued';

-- name: retrying_jobs
-- Queued jobs that already failed at least once: attempts used, the last failure code, and seconds until claimable
-- (0 when claimable now).
SELECT j.id AS job_id,
       j.attempt_count,
       j.max_attempts,
       j.failure_code AS last_failure_code,
       greatest(0, round(extract(epoch FROM j.available_at - now())::numeric, 1)) AS claimable_in_seconds
FROM job j
WHERE j.status = 'queued' AND j.attempt_count > 0
ORDER BY j.available_at, j.id;

-- name: running_leases
-- Running jobs: owner, attempt (the fence), seconds left on the lease (negative once expired), seconds since first claim.
SELECT j.id AS job_id,
       j.claimed_by,
       j.attempt_count AS attempt,
       round(extract(epoch FROM j.lease_expires_at - now())::numeric, 1) AS lease_seconds_left,
       round(extract(epoch FROM now() - j.started_at)::numeric, 1)       AS seconds_since_first_claim
FROM job j
WHERE j.status = 'running'
ORDER BY j.lease_expires_at, j.id;

-- name: expired_leases
-- Running jobs whose lease has expired: the owner is presumed dead or stalled, and recovery should reclaim them within
-- about WORKER_RECOVERY_INTERVAL_SECONDS. Rows that persist much longer mean no worker is running recovery.
SELECT j.id AS job_id,
       j.claimed_by,
       j.attempt_count AS attempt,
       j.max_attempts,
       round(extract(epoch FROM now() - j.lease_expires_at)::numeric, 1) AS expired_seconds_ago
FROM job j
WHERE j.status = 'running' AND j.lease_expires_at < now()
ORDER BY j.lease_expires_at, j.id;

-- name: failed_by_code
-- Terminally failed jobs per failure code (max_attempts_exceeded included), with the most recent failure.
SELECT j.failure_code,
       count(*)          AS jobs,
       max(j.finished_at) AS latest_finished_at
FROM job j
WHERE j.status = 'failed'
GROUP BY j.failure_code
ORDER BY jobs DESC, j.failure_code;

-- name: completed_summary
-- Jobs that succeeded in the last hour (edit the interval to change the window): how many, and the time from first
-- claim to finish in seconds (min, median, p95, max). An observation of these runs, not a benchmark.
SELECT count(*) AS succeeded,
       round(min(extract(epoch FROM j.finished_at - j.started_at))::numeric, 2) AS min_seconds,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM j.finished_at - j.started_at)))::numeric, 2)
           AS median_seconds,
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM j.finished_at - j.started_at)))::numeric, 2)
           AS p95_seconds,
       round(max(extract(epoch FROM j.finished_at - j.started_at))::numeric, 2) AS max_seconds
FROM job j
WHERE j.status = 'succeeded' AND j.finished_at >= now() - interval '1 hour';

-- name: attempt_distribution
-- Finished jobs by status and attempts used: how often work was retried or reclaimed before it ended.
SELECT j.status, j.attempt_count AS attempts, count(*) AS jobs
FROM job j
WHERE j.status IN ('succeeded', 'failed')
GROUP BY j.status, j.attempt_count
ORDER BY j.status DESC, j.attempt_count;

-- name: result_integrity
-- MUST RETURN NO ROWS. A succeeded job without exactly one result, or a result whose job is not succeeded. The UNIQUE
-- constraint on result.job_id and the job triggers make both impossible; this query checks it from the outside.
SELECT j.id AS job_id, j.status, count(r.job_id) AS results
FROM job j
LEFT JOIN result r ON r.job_id = j.id
WHERE j.status = 'succeeded'
GROUP BY j.id, j.status
HAVING count(r.job_id) <> 1
UNION ALL
SELECT j.id, j.status, count(*)
FROM result r
JOIN job j ON j.id = r.job_id
WHERE j.status <> 'succeeded'
GROUP BY j.id, j.status;
