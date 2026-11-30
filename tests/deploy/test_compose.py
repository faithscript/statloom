"""Phase B Compose tier (C1-C10): real containers from docker-compose.yml, one throwaway project per test.

Most tests run the worker with the Component 6 FAST timings (lease 6 s, grace 3 s, hard exit 7 s) passed through the
project's env file. C10 uses the DEFAULT timings on purpose: only the real 55 s shutdown budget can show whether
Compose honours stop_grace_period (a 10 s default would SIGKILL mid-ladder).

Navigation:
  C1   --scale worker=3, 30 jobs: all succeed once; 3 worker identities; the group's 3 members own disjoint partitions
       covering all 6; lag 0 at the end
  C2   G1: SIGTERM while a job runs that ends inside the grace: same owner finishes it, exit 0, shutdown_complete
  C3   G2: SIGTERM while a job outlives the grace: fenced release (worker_shutdown), requeue, another worker finishes it,
       exactly one result
  C4   abrupt `docker kill -s KILL` mid-job: exit 137, no shutdown code ran, the lease EXPIRED and a different worker
       reclaimed (attempt + 1) and completed it; exactly one result
  C5   scale 3 -> 1 -> 3 while jobs flow: every job succeeds once; nothing left running with an expired lease
  C6   Postgres stopped and started, then Kafka (a submit during the Kafka outage): not ready during, never restarted,
       everything completes afterwards (the Kafka-outage job through the dispatcher)
  C7   down/up keeping volumes: data kept, setup steps idempotent; down -v removes the volume
  C8   the Phase A smoke test (scripts/smoke.sh): 14/14
  C9   a second SIGTERM during the drain: exit 2 at once, no release; the job is recovered by lease expiry
  C10  default timings: scaling a busy worker away gets SIGTERM and the full 75 s grace (no SIGKILL at 10 s): it
       releases its job at 30 s and exits on its own
"""
import json
import os
import subprocess
import sys
import time

import pytest

from tests.deploy.harness import ROOT, Audit, ComposeEnv, docker_available, run, save_diag, worker_events
from tests.worker_procs import FAST, wait_for

pytestmark = pytest.mark.deploy_compose
FAST_ENV = {**{k: v for k, v in FAST.items() if k.startswith("WORKER_")}, "PUBLISH_TIMEOUT_SECONDS": "1"}


@pytest.fixture
def stack(request):
    if not docker_available():
        pytest.fail("the Compose tier needs a running Docker daemon", pytrace=False)
    envs = []

    def make(workers=1, timings=FAST_ENV):
        e = ComposeEnv(timings)
        envs.append(e)
        e.up(workers)
        e.pg.install_audit()
        e.pg.install_target(e.reader_password)
        e.fx = e.api.setup_fixture("postgres", 5432, e.reader_password)
        wait_for(lambda: e.ready_workers() == workers, f"{workers} ready workers", 180, diag=e.diag)
        return e
    yield make
    for e in envs:
        if request.node.rep_call.failed if hasattr(request.node, "rep_call") else False:
            print("diagnostics:", save_diag(request.node.name, e.diag()))
        e.down()


@pytest.hookimpl(hookwrapper=True, tryfirst=True)
def pytest_runtest_makereport(item, call):
    out = yield
    rep = out.get_result()
    setattr(item, f"rep_{rep.when}", rep)


def wait_status(e, job_id, status, timeout=120):
    wait_for(lambda: e.pg.job(job_id).get("status") == status, f"job {job_id} to be {status}", timeout,
             diag=lambda: f"{e.pg.job(job_id)}\naudit:\n{Audit(e.pg.audit(job_id))}\n{e.diag()[-6000:]}")


def wait_all_succeeded(e, n, timeout=240):
    def done():
        c = {r["status"]: r["jobs"] for r in e.pg.ops("status_counts")}
        return c.get("succeeded") == n
    wait_for(done, f"all {n} jobs to succeed", timeout, diag=lambda: f"{e.pg.ops('status_counts')}\n{e.diag()[-6000:]}")


def wait_running(e, job_id, timeout=60) -> dict:
    wait_for(lambda: e.pg.job(job_id).get("status") == "running", f"job {job_id} to be running", timeout, diag=e.diag)
    return e.pg.job(job_id)


def exit_code_after(e, cid, timeout=90) -> int:
    """Wait until the container has stopped (or restarted) and return the exit code of that stop."""
    before = e.inspect(cid)["RestartCount"]
    wait_for(lambda: not e.inspect(cid)["State"]["Running"] or e.inspect(cid)["RestartCount"] > before,
             f"container {cid[:12]} to stop", timeout)
    return e.inspect(cid)["State"]["ExitCode"]


# --- C1 ----------------------------------------------------------------------------------------------------------------------
def test_c1_three_workers_share_the_partitions_and_every_job_succeeds_once(stack):
    e = stack(workers=3)
    ids = [e.api.submit(e.fx, "fast") for _ in range(30)]
    wait_all_succeeded(e, 30)
    assert e.pg.ops("result_integrity") == []
    assert all(e.pg.job(j)["results"] == 1 for j in ids)
    identities = {w for ws in e.worker_ids().values() for w in ws}
    assert len(identities) == 3, identities
    members = e.group_members()
    parts = [p for m in members for p in m["partitions"]]
    assert len(members) == 3 and sorted(parts) == list(range(6)), members
    wait_for(lambda: e.lag() == 0, "consumer lag 0 at quiescence", 60)
    print("observed (not a benchmark):", e.pg.ops("completed_summary"), e.pg.ops("attempt_distribution"))


# --- C2 / C3 / C9 ------------------------------------------------------------------------------------------------------------
def test_c2_g1_sigterm_during_a_job_that_ends_inside_the_grace(stack):
    e = stack(workers=1)
    jid = e.api.submit(e.fx, "slow", hold=1.5)                             # grace is 3 s
    j = wait_running(e, jid)
    cid = e.container_of_worker(j["claimed_by"])
    run(["docker", "stop", cid], timeout=120)                             # SIGTERM; waits up to the 75 s StopTimeout
    assert e.inspect(cid)["State"]["ExitCode"] == 0
    wait_status(e, jid, "succeeded")
    a = Audit(e.pg.audit(jid))
    assert [(r["old_status"], r["new_status"]) for r in a.rows] == [("queued", "running"), ("running", "succeeded")], a
    assert a.completion()["old_claimed_by"] == j["claimed_by"] and a.completion()["old_attempt"] == 1
    events = [x.get("message") for x in worker_events(e.logs(cid))]
    assert "shutdown_begin" in events and events[-1] == "shutdown_complete", events[-5:]
    assert e.pg.job(jid)["results"] == 1


def test_c3_g2_sigterm_during_a_job_longer_than_the_grace_releases_it_fenced(stack):
    e = stack(workers=2)
    jid = e.api.submit(e.fx, "slow", hold=8)                               # grace 3 s, hard exit 7 s
    j = wait_running(e, jid)
    x, cid = j["claimed_by"], e.container_of_worker(j["claimed_by"])
    run(["docker", "stop", cid], timeout=120)
    code = e.inspect(cid)["State"]["ExitCode"]
    assert code in (0, 3), f"exit {code}: 0 (executor returned) or 3 (the documented forced exit after the release)"
    wait_status(e, jid, "succeeded", timeout=120)
    a = Audit(e.pg.audit(jid))
    assert len(a.shutdown_releases(x)) == 1, a
    assert not a.reclaims(), f"the release is cooperative: no expired-lease reclaim was needed\n{a}"
    done = a.completion()
    assert done["old_claimed_by"] != x and done["old_attempt"] == 2, a
    assert "shutdown_release" in [m.get("message") for m in worker_events(e.logs(cid))]
    assert e.pg.job(jid)["results"] == 1 and e.pg.ops("result_integrity") == []


def test_c9_a_second_sigterm_exits_2_at_once_and_the_lease_recovers_the_job(stack):
    e = stack(workers=2)
    jid = e.api.submit(e.fx, "slow", hold=8)
    j = wait_running(e, jid)
    x, cid = j["claimed_by"], e.container_of_worker(j["claimed_by"])
    run(["docker", "kill", "-s", "TERM", cid])
    wait_for(lambda: "shutdown_begin" in e.logs(cid), "the first signal to start the shutdown", 30)
    run(["docker", "kill", "-s", "TERM", cid])
    assert exit_code_after(e, cid, 30) == 2
    wait_status(e, jid, "succeeded", timeout=120)
    a = Audit(e.pg.audit(jid))
    assert not a.shutdown_releases(x), f"a second signal must skip the release\n{a}"
    [r] = [r for r in a.reclaims() if r["old_claimed_by"] == x]
    assert r["old_lease_expired"] is True and r["new_attempt"] == r["old_attempt"] + 1, a
    assert e.pg.job(jid)["results"] == 1


# --- C4: the abrupt kill -----------------------------------------------------------------------------------------------------
def assert_expired_lease_recovery(pg, jid, killed_worker, attempt_at_kill):
    """The A6 evidence, from the durable transition record and the job row."""
    a = Audit(pg.audit(jid))
    assert not a.shutdown_releases(killed_worker), f"an abrupt kill must not run the cooperative release\n{a}"
    takeovers = [r for r in a.reclaims() if r["old_claimed_by"] == killed_worker]
    assert len(takeovers) == 1, f"expected exactly one takeover from the killed worker\n{a}"
    r = takeovers[0]
    assert r["old_lease_expired"] is True, f"the reclaim happened before the lease expired\n{a}"
    assert r["old_attempt"] == attempt_at_kill and r["new_attempt"] == attempt_at_kill + 1, f"fence not advanced\n{a}"
    assert r["new_claimed_by"] != killed_worker
    done = a.completion()
    assert done is not None and done["old_claimed_by"] == r["new_claimed_by"] != killed_worker, f"completed by?\n{a}"
    assert pg.job(jid)["results"] == 1
    assert pg.ops("result_integrity") == []
    return r["new_claimed_by"], a


def test_c4_abrupt_kill_mid_job_is_recovered_through_lease_expiry_by_another_worker(stack):
    e = stack(workers=2)
    jid = e.api.submit(e.fx, "slow", hold=8)
    j = wait_running(e, jid)
    x, cid = j["claimed_by"], e.container_of_worker(j["claimed_by"])
    # actively processing: the job row is running under X with a live lease, and its metric query is executing
    assert j["lease_valid"] is True
    wait_for(lambda: e.pg.active_metric_queries() >= 1, "the slow metric query to be executing", 30)
    assert any(ev.get("message") == "job_claimed" and ev.get("job_id") == jid for ev in worker_events(e.logs(cid)))
    run(["docker", "kill", "-s", "KILL", cid])
    assert exit_code_after(e, cid) == 137
    wait_status(e, jid, "succeeded", timeout=120)
    y, a = assert_expired_lease_recovery(e.pg, jid, x, j["attempt_count"])
    killed_log = worker_events(e.logs(cid))
    assert not any(ev.get("message", "").startswith("shutdown_") and ev.get("worker") == x for ev in killed_log), \
        "the killed worker ran shutdown code"
    print(f"killed {x}; reclaimed and completed by {y}\n{a}")


# --- C5 ----------------------------------------------------------------------------------------------------------------------
def test_c5_scaling_down_and_up_while_jobs_flow(stack):
    e = stack(workers=3)
    ids = [e.api.submit(e.fx, "slow", hold=0.5) for _ in range(10)]
    e.scale(1)
    ids += [e.api.submit(e.fx, "slow", hold=0.5) for _ in range(5)]
    e.scale(3)
    ids += [e.api.submit(e.fx, "fast") for _ in range(5)]
    wait_all_succeeded(e, 20, timeout=300)
    assert all(e.pg.job(j)["results"] == 1 for j in ids)
    assert e.pg.ops("expired_leases") == [] and e.pg.ops("result_integrity") == []
    for c in e.worker_containers():
        assert "shutdown_forced" not in e.logs(c)


# --- C6 ----------------------------------------------------------------------------------------------------------------------
def restarts(e) -> dict[str, int]:
    return {c: e.inspect(c)["RestartCount"] for c in e.worker_containers()}


def test_c6_dependency_outages_make_workers_not_ready_without_restarts_and_work_resumes(stack):
    e = stack(workers=2)
    before = restarts(e)
    jid = e.api.submit(e.fx, "fast")
    wait_status(e, jid, "succeeded")
    e.dc("stop", "postgres")
    wait_for(lambda: e.ready_workers() == 0, "workers to go not ready while Postgres is down", 90, diag=e.diag)
    window = 3 * 10 + 10                     # the image HEALTHCHECK: 3 failures x 10 s, plus 10 s: an absence window
    end = time.monotonic() + window
    while time.monotonic() < end:
        assert restarts(e) == before, "a Postgres outage restarted a worker"
        time.sleep(2)
    e.dc("start", "postgres")
    wait_for(lambda: e.ready_workers() == 2, "readiness to return after Postgres", 180, diag=e.diag)
    e.dc("stop", "kafka")
    wait_for(lambda: e.ready_workers() == 0, "workers to go not ready while Kafka is down", 120, diag=e.diag)
    during = e.api.submit(e.fx, "fast")                                    # 202 and queued: the API keeps the job
    assert e.pg.job(during)["status"] == "queued"
    e.dc("start", "kafka")
    wait_status(e, during, "succeeded", timeout=240)
    assert restarts(e) == before
    assert e.pg.job(during)["results"] == 1 and e.pg.ops("result_integrity") == []


# --- C7 ----------------------------------------------------------------------------------------------------------------------
def test_c7_down_and_up_keep_the_data_and_down_v_removes_it(stack):
    e = stack(workers=1)
    jid = e.api.submit(e.fx, "fast")
    wait_status(e, jid, "succeeded")
    e.dc("down")
    e.up(1)
    assert e.pg.job(jid)["status"] == "succeeded" and e.pg.job(jid)["results"] == 1
    for svc in ("migrate", "kafka-init"):
        cid = e.dc("ps", "-a", "-q", svc).stdout.split()[0]
        assert e.inspect(cid)["State"]["ExitCode"] == 0, f"{svc} must be idempotent on an existing database/topic"
    e.dc("down", "-v")
    vols = run(["docker", "volume", "ls", "-q", "--filter", f"name={e.project}_pgdata"]).stdout.split()
    assert vols == []


# --- C8 ----------------------------------------------------------------------------------------------------------------------
def test_c8_the_phase_a_smoke_test_still_passes():
    if not docker_available():
        pytest.fail("needs Docker", pytrace=False)
    r = subprocess.run(["bash", "scripts/smoke.sh"], capture_output=True, text=True, timeout=1200,
                       env={**os.environ, "PYTHON": sys.executable}, cwd=str(ROOT))
    assert r.returncode == 0 and "14 passed, 0 failed" in r.stdout, r.stdout[-3000:] + r.stderr[-1500:]


# --- C10 ---------------------------------------------------------------------------------------------------------------------
def number(e, cid) -> int:
    return int(e.inspect(cid)["Config"]["Labels"]["com.docker.compose.container-number"])


def test_c10_default_timings_scale_down_gets_the_full_grace_and_releases_the_job(stack):
    """E3 as a test: does `docker compose up --scale` honour stop_grace_period when it removes a BUSY worker?
    Compose removes the highest-numbered replica, so the test makes that replica the busy one: replica 1 is stopped
    (replica 2 then owns every partition and claims the job), started again, and the project is scaled to one."""
    # DEFAULT shutdown budget (grace 30, release 15, cleanup 10: hard exit 55). Only the query timeout is raised, so a
    # job can outlive the 30 s grace (with the default 30 s query timeout it could not).
    e = stack(workers=2, timings={"WORKER_QUERY_TIMEOUT_SECONDS": "120"})
    by_num = {number(e, c): c for c in e.worker_containers()}
    first, last = by_num[1], by_num[2]
    run(["docker", "stop", first], timeout=120)
    wait_for(lambda: e.ready_workers() == 1, "one ready worker", 120, diag=e.diag)
    jid = e.api.submit(e.fx, "slow", hold=50)                              # longer than the 30 s grace
    j = wait_running(e, jid, timeout=90)
    x = j["claimed_by"]
    assert e.container_of_worker(x) == last
    run(["docker", "start", first])
    events = subprocess.Popen(["docker", "events", "--filter", f"container={last}", "--filter", "event=die",
                               "--format", "{{json .}}"], stdout=subprocess.PIPE, text=True)
    follow = subprocess.Popen(["docker", "logs", "-f", last], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    t0 = time.monotonic()
    e.scale(1)                                                             # removes replica 2, the busy one
    elapsed = time.monotonic() - t0
    line = events.stdout.readline()
    events.kill()
    follow.wait(30)
    log = follow.stdout.read()
    code = int(json.loads(line)["Actor"]["Attributes"]["exitCode"])
    assert code != 137, f"SIGKILLed after {elapsed:.0f} s: the scale-down did not honour stop_grace_period"
    assert code in (0, 3) and elapsed > 25, f"exit {code} after {elapsed:.0f} s (expected a 30 s drain, then exit 0 or 3)"
    msgs = [m.get("message") for m in worker_events(log)]
    assert "shutdown_release" in msgs and "shutdown_begin" in msgs, msgs[-8:]
    a = Audit(e.pg.audit(jid))
    assert len(a.shutdown_releases(x)) == 1, a
    wait_status(e, jid, "succeeded", timeout=240)
    assert e.pg.job(jid)["results"] == 1
    print(f"scale-down: replica 2 stopped after {elapsed:.1f} s, exit {code}")
