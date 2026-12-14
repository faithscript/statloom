"""Phase B Kubernetes tier (K1-K11, K13): real pods in a kind cluster created for this module and deleted after it.

The cluster is built by the project's own scripts (scripts/k8s/up.sh, deploy.sh kind-test) with a random name and a
free host port, so it never touches a developer's cluster. The kind-test overlay runs the worker with the short
Component 6 test timings (lease 6 s, grace 3 s, hard exit 7 s; terminationGracePeriodSeconds 30).
Repeatability and the A5 deploy-failure scenarios are in test_k8s_lifecycle.py; the default-timing crash demonstration
(D1) is in test_k8s_default_timings.py. Tests run in file order; K10 (destructive) is last.

Navigation:
  K1   fresh deploy: setup Jobs completed before the Deployments existed; all Ready; no restarts; images as loaded;
       hardening and probes live
  K2   one replica, one job: succeeded once; the claimer's identity begins with its pod name
  K3   3 replicas, 30 jobs: every job once; 3 group members with disjoint partitions covering all 6; lag 0
  K4   scale 1 -> 3 -> 7 (one idle member, still Ready) -> 1, then a rollout restart, while jobs flow
  K5   G1 and G2 through `kubectl delete pod` (normal grace): G1 finishes under the same owner; G2 is released
       (worker_shutdown, fenced) and finished elsewhere; the deleted pod's log ends with a completed or documented
       forced shutdown AFTER the release
  K6   abrupt node-level SIGKILL mid-job: exit 137, no shutdown code, the lease expired, a different worker identity
       reclaimed (attempt + 1) and completed it, one result. The container restarts in place: whether the reclaimer
       is the restarted container or another pod is reported
  K6b  as K6, and the pod object is deleted right after the kill so a DIFFERENT POD must recover the job
  K7   a frozen worker (SIGSTOP): liveness fails and the container is restarted; the job is reclaimed after lease expiry
  K8   Postgres scaled to 0 and back mid-job: workers and API not ready, no restarts in the computed window, all complete
  K9   Kafka scaled to 0 and back, a submit during the outage: 202 and queued, completes after; topic and offsets survive
  K11  an invalid WORKER_* value: the new pod crash-loops naming the variable (not the value), the old pod keeps
       serving (maxUnavailable 0); removing the value recovers
  K13  secrets reach pods only by secretKeyRef; no secret value in ConfigMaps, specs or logs
  K10  wrong order on purpose (schema and topic gone, workloads restarted first): live, not ready, no claims, no
       restarts; once the setup Jobs run: ready and jobs complete
"""
import base64
import json
import os
import time
import uuid

import pytest

from tests.deploy.harness import Audit, GroupWatcher, KindEnv, docker_available, free_port, run, save_diag, worker_events
from tests.deploy.test_compose import assert_expired_lease_recovery
from tests.worker_procs import wait_for

pytestmark = pytest.mark.deploy_k8s
TARGET_HOST = "postgres.statloom.svc.cluster.local"
# STATLOOM_K8S_CONSUMER_DEBUG=cgrp,consumer: librdkafka consumer debug output and LOG_LEVEL=DEBUG on the workers for the
# whole module (the open defect in issues.md); K9 also streams the workers' whole logs to files.
CONSUMER_DEBUG = os.environ.get("STATLOOM_K8S_CONSUMER_DEBUG", "")
LIVENESS_WINDOW = 10 * 3 + 10 + 10        # period x failureThreshold + period + 10 s: the absence-check window (K8, K9)


def deploy(cluster, overlay="kind-test", extra=()):
    return run(["bash", "scripts/k8s/deploy.sh", overlay, *extra], env={"STATLOOM_KIND_CLUSTER": cluster}, timeout=1200,
               check=False)


@pytest.fixture(scope="module")
def kenv(request):
    if not docker_available():
        pytest.fail("the Kubernetes tier needs a running Docker daemon", pytrace=False)
    name, port = f"statloom-t{uuid.uuid4().hex[:6]}", free_port()
    env = {"STATLOOM_KIND_CLUSTER": name, "STATLOOM_API_HOST_PORT": str(port)}
    try:
        run(["bash", "scripts/k8s/up.sh"], env=env, timeout=600)
        r = deploy(name)
        assert r.returncode == 0, r.stdout[-3000:] + r.stderr[-3000:]
        e = KindEnv(name, port)
        e.deploy_out = r.stdout
        prepare(e)
        if CONSUMER_DEBUG:                                # diagnostics for the open defect in issues.md: workers only
            e.k("set", "env", "deployment/worker", f"KAFKA_CONSUMER_DEBUG={CONSUMER_DEBUG}", "LOG_LEVEL=DEBUG")
            e.k("rollout", "status", "deployment/worker", "--timeout=300s", timeout=360)
        yield e
    finally:
        if getattr(request.session, "testsfailed", 0):
            d = save_diag(f"kind-{name}", "export")
            run(["kind", "export", "logs", "--name", name, str(d.with_suffix(""))], check=False, timeout=300)
        run(["bash", "scripts/k8s/down.sh"], env=env, check=False, timeout=600)


def prepare(e: KindEnv):
    e.api.wait_ready()
    e.pg.install_audit()
    e.pg.install_target(e.reader_password)
    e.fx = e.api.setup_fixture(TARGET_HOST, 5432, e.reader_password)


def wait_status(e, jid, status, timeout=180):
    wait_for(lambda: e.pg.job(jid).get("status") == status, f"job {jid} to be {status}", timeout,
             diag=lambda: f"{e.pg.job(jid)}\n{Audit(e.pg.audit(jid))}\n{e.diag()[-6000:]}")


def wait_running(e, jid, timeout=90) -> dict:
    wait_for(lambda: e.pg.job(jid).get("status") == "running", f"job {jid} to run", timeout, diag=e.diag)
    return e.pg.job(jid)


def wait_all_succeeded(e, ids, timeout=300):
    wait_for(lambda: all(e.pg.job(j).get("status") == "succeeded" for j in ids), f"{len(ids)} jobs to succeed", timeout,
             diag=lambda: f"{e.pg.ops('status_counts')}\n{e.diag()[-6000:]}")


def at_replicas(e, n):
    e.scale(n)
    e.wait_workers_ready(n)
    wait_for(lambda: len(e.group_members()) == n, f"{n} consumer group members", 120, diag=e.diag)


# --- K1 -------------------------------------------------------------------------------------------------------------------
def test_k1_fresh_deploy_runs_setup_before_the_workloads_and_everything_is_ready(kenv):
    e = kenv
    jobs = e.kj("get", "jobs")["items"]
    assert {j["metadata"]["labels"]["app.kubernetes.io/component"] for j in jobs} == {"migrate", "topic-init"}
    finished = max(j["status"]["completionTime"] for j in jobs)
    for d in ("api", "worker"):
        created = e.kj("get", "deployment", d)["metadata"]["creationTimestamp"]
        assert finished <= created, f"{d} was created at {created}, before the setup Jobs finished at {finished}"
    for p in e.kj("get", "pods")["items"]:
        if p["metadata"]["labels"].get("app.kubernetes.io/component") in ("migrate", "topic-init"):
            assert p["status"]["phase"] == "Succeeded"
            continue
        st = p["status"]["containerStatuses"][0]
        assert st["ready"] and st["restartCount"] == 0, p["metadata"]["name"]
        assert st["imageID"], "the running image is recorded"
        if p["metadata"]["labels"]["app.kubernetes.io/component"] in ("api", "worker"):
            assert ":dev-" in p["spec"]["containers"][0]["image"], "the per-build tag loaded by deploy.sh"
            sc = p["spec"]["containers"][0]["securityContext"]
            assert sc["readOnlyRootFilesystem"] and not sc["allowPrivilegeEscalation"]
            assert p["spec"]["automountServiceAccountToken"] is False


# --- K2 / K3 ----------------------------------------------------------------------------------------------------------------
def test_k2_one_replica_one_job(kenv):
    e = kenv
    at_replicas(e, 1)
    jid = e.api.submit(e.fx, "fast")
    wait_status(e, jid, "succeeded")
    a = Audit(e.pg.audit(jid))
    claimer = a.rows[0]["new_claimed_by"]
    assert claimer.startswith(e.worker_pods()[0]["metadata"]["name"] + "-"), claimer
    assert e.pg.job(jid)["results"] == 1


def test_k3_three_replicas_share_the_partitions(kenv):
    e = kenv
    at_replicas(e, 3)
    ids = [e.api.submit(e.fx, "fast") for _ in range(30)]
    wait_all_succeeded(e, ids)
    assert all(e.pg.job(j)["results"] == 1 for j in ids) and e.pg.ops("result_integrity") == []
    members = e.group_members()
    assert len(members) == 3 and sorted(p for m in members for p in m["partitions"]) == list(range(6)), members
    wait_for(lambda: e.lag() == 0, "lag 0", 60)
    claimers = {Audit(e.pg.audit(j)).rows[0]["new_claimed_by"] for j in ids}
    print("distinct claimers:", len(claimers), "| observed (not a benchmark):", e.pg.ops("completed_summary"))


# --- K4 ---------------------------------------------------------------------------------------------------------------------
def test_k4_scaling_and_a_rolling_restart_while_jobs_flow(kenv):
    e = kenv
    at_replicas(e, 1)
    ids = [e.api.submit(e.fx, "slow", hold=0.5) for _ in range(5)]
    at_replicas(e, 3)
    ids += [e.api.submit(e.fx, "slow", hold=0.5) for _ in range(5)]
    at_replicas(e, 7)
    members = e.group_members()
    idle = [m for m in members if not m["partitions"]]
    assert len(members) == 7 and len(idle) == 1, members           # 6 partitions: one member owns none ...
    assert e.ready_workers() == 7                                   # ... and is still Ready (A4: the topic exists)
    ids += [e.api.submit(e.fx, "fast") for _ in range(5)]
    at_replicas(e, 1)
    ids += [e.api.submit(e.fx, "slow", hold=0.5) for _ in range(5)]
    e.k("rollout", "restart", "deployment/worker")
    e.k("rollout", "status", "deployment/worker", "--timeout=240s", timeout=300)
    ids += [e.api.submit(e.fx, "fast") for _ in range(5)]
    wait_all_succeeded(e, ids, timeout=420)
    assert all(e.pg.job(j)["results"] == 1 for j in ids)
    assert e.pg.ops("expired_leases") == [] and e.pg.ops("result_integrity") == []
    print("attempt distribution (observed):", e.pg.ops("attempt_distribution"))


# --- K5 ---------------------------------------------------------------------------------------------------------------------
def test_k5_graceful_pod_deletion_g1_and_g2(kenv):
    e = kenv
    at_replicas(e, 2)
    # G1: the job ends inside the 3 s grace
    jid = e.api.submit(e.fx, "slow", hold=1.5)
    j = wait_running(e, jid)
    pod = e.pod_of_worker(j["claimed_by"])
    f = e.follow(pod)
    e.k("delete", "pod", pod, "--wait=false")
    wait_status(e, jid, "succeeded")
    f.wait_ended()
    a = Audit(e.pg.audit(jid))
    assert a.completion()["old_claimed_by"] == j["claimed_by"] and not a.shutdown_releases(j["claimed_by"]), a
    msgs = [m.get("message") for m in f.events()]
    assert "shutdown_begin" in msgs and msgs[-1] == "shutdown_complete", msgs[-6:]
    e.wait_workers_ready(2)
    # G2: the job outlives the grace
    jid = e.api.submit(e.fx, "slow", hold=8)
    j = wait_running(e, jid)
    x, pod = j["claimed_by"], e.pod_of_worker(j["claimed_by"])
    f = e.follow(pod)
    e.k("delete", "pod", pod, "--wait=false")
    wait_status(e, jid, "succeeded")
    f.wait_ended()
    a = Audit(e.pg.audit(jid))
    assert len(a.shutdown_releases(x)) == 1 and not a.reclaims(), a
    assert a.completion()["old_claimed_by"] != x
    msgs = [m.get("message") for m in f.events()]
    assert "readiness_changed" in msgs and any(m.get("reason") == "draining" for m in f.events()), "not ready while draining"
    assert "shutdown_release" in msgs, msgs
    tail = msgs[msgs.index("shutdown_release"):]
    assert tail[-1] in ("shutdown_complete", "shutdown_forced"), f"the log was cut off before the ladder ended: {tail}"
    assert e.pg.job(jid)["results"] == 1


# --- K6 / K6b ---------------------------------------------------------------------------------------------------------------
def kill_mid_job(e, then_delete_pod=False):
    at_replicas(e, 2)
    jid = e.api.submit(e.fx, "slow", hold=8)
    j = wait_running(e, jid)
    x, pod = j["claimed_by"], e.pod_of_worker(j["claimed_by"])
    assert j["lease_valid"] is True
    wait_for(lambda: e.pg.active_metric_queries() >= 1, "the slow metric query to be executing", 30)
    assert any(ev.get("message") == "job_claimed" and ev.get("job_id") == jid for ev in worker_events(e.logs(pod)))
    restarts_before = e.container_status(pod)["restartCount"]
    e.sigkill_worker(pod)
    deleted_at = None
    if then_delete_pod:
        e.k("delete", "pod", pod, "--wait=false")
        deleted_at = e.pg.value("SELECT clock_timestamp()::text")
    # Durable evidence first (the transition record): the path the job actually took, whatever happened to the pod.
    wait_status(e, jid, "succeeded")
    y, a = assert_expired_lease_recovery(e.pg, jid, x, j["attempt_count"])
    if not then_delete_pod:
        # Then the container: killed (137), restarted in place, and it ran no shutdown code.
        gone = not [p for p in e.worker_pods(running_only=False) if p["metadata"]["name"] == pod]
        assert not gone, f"pod {pod} no longer exists: the kill went through the API server, not to the process"
        wait_for(lambda: e.container_status(pod)["restartCount"] > restarts_before, "the killed container to restart", 60)
        last = e.container_status(pod)["lastState"]["terminated"]
        assert last["exitCode"] == 137, last
        prev = worker_events(e.logs(pod, previous=True))
        assert not any(m.get("message", "").startswith("shutdown_") for m in prev), "the killed worker ran shutdown code"
        assert any(m.get("message") == "job_claimed" and m.get("job_id") == jid for m in prev), "wrong container"
    return jid, x, y, pod, a, deleted_at


def test_k6_abrupt_kill_is_recovered_by_a_different_worker_identity_after_lease_expiry(kenv):
    jid, x, y, pod, a, _ = kill_mid_job(kenv)
    same_pod = kenv.pod_of_worker(y) == pod
    print(f"killed {x}; recovered by {y} ({'the restarted container of the same pod' if same_pod else 'another pod'})\n{a}")


def test_k6b_abrupt_kill_and_pod_deletion_is_recovered_by_a_different_pod(kenv):
    jid, x, y, pod, a, deleted_at = kill_mid_job(kenv, then_delete_pod=True)
    assert kenv.pod_of_worker(y) != pod, f"the reclaimer {y} is in the killed pod {pod}"
    reclaim = [r for r in a.reclaims() if r["old_claimed_by"] == x][0]
    assert deleted_at < reclaim["at"], f"the pod was deleted at {deleted_at}, after the reclaim at {reclaim['at']}"
    print(f"killed {x} in {pod}, deleted the pod at {deleted_at}; recovered by {y} at {reclaim['at']}")


# --- K7 ---------------------------------------------------------------------------------------------------------------------
def test_k7_a_frozen_worker_fails_liveness_and_its_job_is_reclaimed(kenv):
    e = kenv
    at_replicas(e, 2)
    jid = e.api.submit(e.fx, "slow", hold=8)
    j = wait_running(e, jid)
    x, pod = j["claimed_by"], e.pod_of_worker(j["claimed_by"])
    before = e.container_status(pod)["restartCount"]
    e.node_sh(f"kill -STOP {e.worker_host_pid(pod)}")
    wait_status(e, jid, "succeeded")
    assert_expired_lease_recovery(e.pg, jid, x, j["attempt_count"])
    wait_for(lambda: e.container_status(pod)["restartCount"] > before, "liveness to restart the frozen container", 180,
             diag=e.diag)
    events = e.k("get", "events", "--field-selector", f"involvedObject.name={pod}").stdout
    assert "Liveness probe failed" in events or "Unhealthy" in events, events[-2000:]


# --- K8 / K9 ----------------------------------------------------------------------------------------------------------------
def test_k8_a_postgres_outage_makes_pods_not_ready_without_restarts(kenv):
    e = kenv
    at_replicas(e, 2)
    jid = e.api.submit(e.fx, "slow", hold=4)
    wait_running(e, jid)
    before_w, before_a = e.restart_counts("worker"), e.restart_counts("api")
    e.k("scale", "statefulset/postgres", "--replicas=0")
    wait_for(lambda: e.ready_workers() == 0, "workers not ready during the outage", 120, diag=e.diag)
    wait_for(lambda: not e.api.ready(), "the API not ready during the outage", 60)
    end = time.monotonic() + LIVENESS_WINDOW
    while time.monotonic() < end:
        assert e.restart_counts("worker") == before_w and e.restart_counts("api") == before_a, "an outage restarted a pod"
        time.sleep(2)
    e.k("scale", "statefulset/postgres", "--replicas=1")
    e.k("rollout", "status", "statefulset/postgres", "--timeout=180s", timeout=240)
    e.wait_workers_ready(2)
    e.api.wait_ready()
    wait_status(e, jid, "succeeded", timeout=240)
    ids = [e.api.submit(e.fx, "fast") for _ in range(3)]
    wait_all_succeeded(e, ids)
    assert e.restart_counts("worker") == before_w
    assert e.pg.job(jid)["results"] == 1 and e.pg.ops("result_integrity") == []


def committed_offsets(e) -> dict[int, int]:
    out = e.kafka("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe",
                  "--group", "statloom-workers")
    offs = {}
    for line in out.splitlines():
        p = line.split()
        if len(p) >= 4 and p[0] == "statloom-workers" and p[3].isdigit():
            offs[int(p[2])] = int(p[3])
    return offs


def test_k9_a_kafka_outage_keeps_submits_and_the_topic_and_offsets_survive(kenv):
    e = kenv
    if not CONSUMER_DEBUG:
        return _k9(e)
    at_replicas(e, 2)
    followers = [e.follow(p["metadata"]["name"]) for p in e.worker_pods()]   # whole logs: rotation cannot lose them
    print("worker log streams:", [str(f.path) for f in followers])
    try:
        _k9(e)
    finally:
        for f in followers:
            f.p.terminate()
            f.wait_ended(30)


def _k9(e):
    at_replicas(e, 2)
    wait_all_succeeded(e, [e.api.submit(e.fx, "fast") for _ in range(6)])
    wait_for(lambda: e.lag() == 0, "lag 0 before the outage", 60)
    offsets = committed_offsets(e)
    assert offsets, "committed offsets exist before the outage"
    before = e.restart_counts("worker")
    with GroupWatcher(e, "k9") as watch:                 # the open defect in issues.md: sample the group throughout
        e.k("scale", "statefulset/kafka", "--replicas=0")
        wait_for(lambda: e.ready_workers() == 0, "workers not ready while Kafka is down", 120, diag=e.diag)
        during = e.api.submit(e.fx, "fast")
        assert e.pg.job(during)["status"] == "queued"
        end = time.monotonic() + LIVENESS_WINDOW
        while time.monotonic() < end:
            assert e.restart_counts("worker") == before
            time.sleep(2)
        e.k("scale", "statefulset/kafka", "--replicas=1")
        e.k("rollout", "status", "statefulset/kafka", "--timeout=240s", timeout=300)
        wait_for(lambda: e.pg.job(during).get("status") == "succeeded", f"job {during} to succeed after Kafka returned",
                 300, diag=lambda: f"{e.pg.job(during)}\n{Audit(e.pg.audit(during))}\n"
                                   f"full diagnostics: {e.full_diag('k9')}\ngroup samples: {watch.path}")
    e.wait_workers_ready(2)
    parts = e.kafka("/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--describe",
                    "--topic", "statloom.jobs").count("Partition:")
    assert parts == 6, "the topic survived the broker restart (PVC)"
    after = committed_offsets(e)
    assert all(after.get(p, -1) >= o for p, o in offsets.items()), (offsets, after)
    assert e.restart_counts("worker") == before


# --- K11 --------------------------------------------------------------------------------------------------------------------
def test_k11_an_invalid_setting_crash_loops_the_new_pod_and_the_old_one_keeps_working(kenv):
    e = kenv
    at_replicas(e, 1)
    old = e.worker_pods()[0]["metadata"]["name"]
    e.k("set", "env", "deployment/worker", "WORKER_LEASE_SECONDS=not-a-number-5521")
    def crashing():
        for p in e.worker_pods(running_only=False):
            if p["metadata"]["name"] != old:
                st = (p["status"].get("containerStatuses") or [{}])[0]
                if st.get("restartCount", 0) >= 1 or (st.get("state", {}).get("waiting", {}).get("reason") == "CrashLoopBackOff"):
                    return p["metadata"]["name"]
        return None
    new = wait_for(crashing, "the new pod to crash-loop", 120, diag=e.diag)
    log = e.logs(new, previous=True) + e.logs(new)
    assert "WORKER_LEASE_SECONDS" in log and "not-a-number-5521" not in log, log[-800:]
    assert old in [p["metadata"]["name"] for p in e.worker_pods()] and e.ready_workers() == 1, "maxUnavailable 0 kept it"
    jid = e.api.submit(e.fx, "fast")
    wait_status(e, jid, "succeeded")
    e.k("set", "env", "deployment/worker", "WORKER_LEASE_SECONDS-")
    e.k("rollout", "status", "deployment/worker", "--timeout=240s", timeout=300)
    e.wait_workers_ready(1)


# --- K13 --------------------------------------------------------------------------------------------------------------------
def test_k13_secrets_reach_pods_only_by_reference_and_never_appear_elsewhere(kenv):
    e = kenv
    sec = e.kj("get", "secret", "statloom-secrets")["data"]
    values = {k: base64.b64decode(v).decode() for k, v in sec.items()}
    assert set(values) == {"POSTGRES_PASSWORD", "DATABASE_URL", "STATLOOM_SECRET_KEY"}
    blob = json.dumps(e.kj("get", "configmaps,deployments,statefulsets,jobs"))
    for k, v in values.items():
        assert v not in blob, f"the value of {k} appears in a spec or ConfigMap"
    for p in e.kj("get", "pods")["items"]:
        for c in p["spec"]["containers"]:
            for env in c.get("env", []):
                if env["name"] in values:
                    assert "secretKeyRef" in env.get("valueFrom", {}), (p["metadata"]["name"], env["name"])
        logs = e.logs(p["metadata"]["name"])
        for k in ("POSTGRES_PASSWORD", "STATLOOM_SECRET_KEY"):
            assert values[k] not in logs, f"{k} appears in the logs of {p['metadata']['name']}"


# --- K10 (last: destructive) --------------------------------------------------------------------------------------------------
def test_k10_wrong_order_leaves_workers_live_and_not_ready_until_the_setup_runs(kenv):
    e = kenv
    at_replicas(e, 1)
    e.scale(0)
    e.k("scale", "deployment/api", "--replicas=0")
    wait_for(lambda: not e.worker_pods(running_only=False), "workers gone", 120)
    e.pg.script("DROP DATABASE statloom WITH (FORCE);\nCREATE DATABASE statloom;\n", db="postgres")
    e.kafka("/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--delete", "--topic", "statloom.jobs")
    e.scale(2)                                                    # the workloads first: no schema, no topic
    e.k("scale", "deployment/api", "--replicas=1")
    wait_for(lambda: len(e.worker_pods()) == 2, "two worker pods running", 120)
    end = time.monotonic() + LIVENESS_WINDOW
    while time.monotonic() < end:
        assert e.ready_workers() == 0 and not e.api.ready(), "ready without a schema or a topic"
        assert all(v == 0 for v in e.restart_counts("worker").values()), "restarted for a missing dependency"
        time.sleep(2)
    for p in e.worker_pods():
        assert "worker_started" not in e.logs(p["metadata"]["name"]), "subscribed before the schema existed"
    r = deploy(e.cluster, extra=("--skip-build",))               # now the setup runs (new Jobs), then the app stage
    assert r.returncode == 0, r.stdout[-3000:]
    # The app stage re-applies the manifest's replicas (1): a manual `kubectl scale` does not survive a deploy.
    assert e.kj("get", "deployment", "worker")["spec"]["replicas"] == 1
    e.wait_workers_ready(1)
    prepare(e)
    jid = e.api.submit(e.fx, "fast")
    wait_status(e, jid, "succeeded")
    assert all(v == 0 for v in e.restart_counts("worker").values())
