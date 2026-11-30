"""Phase B Kubernetes tier, lifecycle (K12 and amendment A5): repeated deploys, a failing setup, cleanup, rebuild.

Its own kind cluster (random name, free port), created by scripts/k8s/up.sh and removed by scripts/k8s/down.sh.

Navigation:
  K12a  a second deploy of the same build is idempotent: new setup Jobs (this deploy's id) complete, the earlier ones
        are pruned, the running pods are untouched
  A5a   a deploy whose setup FAILS (an incompatible partition count: topic-init refuses the existing topic) exits non-zero
        and does not change the workloads, although the previous deploy's COMPLETED Jobs are still there: the script
        waited for its own Jobs, so an earlier success could not stand in for this deploy's
  A5b   the operator's retry (the corrected overlay, the same script) succeeds and prunes the failed Job
  K12b  down.sh removes the cluster, its node container and its volumes; up + deploy on the same name works again and
        a job succeeds
"""
import json
import os
import uuid
from pathlib import Path

import pytest

from tests.deploy.harness import ROOT, KindEnv, docker_available, free_port, run
from tests.deploy.test_k8s import TARGET_HOST, prepare, wait_status
from tests.worker_procs import wait_for

pytestmark = pytest.mark.deploy_k8s


@pytest.fixture(scope="module")
def life():
    if not docker_available():
        pytest.fail("needs Docker", pytrace=False)
    name, port = f"statloom-l{uuid.uuid4().hex[:6]}", free_port()
    env = {"STATLOOM_KIND_CLUSTER": name, "STATLOOM_API_HOST_PORT": str(port)}
    try:
        run(["bash", "scripts/k8s/up.sh"], env=env, timeout=600)
        r = run(["bash", "scripts/k8s/deploy.sh", "kind-test"], env=env, timeout=1200, check=False)
        assert r.returncode == 0, r.stdout[-3000:]
        e = KindEnv(name, port)
        e.env = env
        prepare(e)
        yield e
    finally:
        run(["bash", "scripts/k8s/down.sh"], env=env, check=False, timeout=600)


def deploy(e, overlay, *extra):
    return run(["bash", "scripts/k8s/deploy.sh", overlay, *extra], env=e.env, timeout=1200, check=False)


def setup_jobs(e) -> dict[str, dict]:
    return {j["metadata"]["name"]: j for j in e.kj("get", "jobs")["items"]}


def conditions(job) -> set[str]:
    return {c["type"] for c in job["status"].get("conditions", []) if c["status"] == "True"}


def workload_state(e) -> dict:
    out = {}
    for d in ("api", "worker"):
        dep = e.kj("get", "deployment", d)
        # The rollout revision, not metadata.generation: on Kubernetes v1.37.0 a re-apply that changed only a metadata
        # label (the deploy id) raised generation 1 -> 2 with an identical spec and no new revision (observed, archived).
        out[d] = (dep["metadata"]["annotations"].get("deployment.kubernetes.io/revision"),
                  json.dumps(dep["spec"], sort_keys=True))
    out["pods"] = sorted((p["metadata"]["name"], p["status"]["containerStatuses"][0]["restartCount"])
                         for p in e.kj("get", "pods", "-l", "statloom.io/stage!=setup")["items"]
                         if p["metadata"]["labels"].get("app.kubernetes.io/component") in ("api", "worker"))
    return out


def test_k12a_a_repeated_deploy_is_idempotent(life):
    e = life
    before_jobs, before = setup_jobs(e), workload_state(e)
    r = deploy(e, "kind-test", "--skip-build")
    assert r.returncode == 0, r.stdout[-3000:]
    after_jobs = setup_jobs(e)
    assert set(after_jobs).isdisjoint(before_jobs), "this deploy ran its own, newly named setup Jobs"
    assert len(after_jobs) == 2 and all("Complete" in conditions(j) for j in after_jobs.values())
    assert workload_state(e) == before, "the same build and configuration must not restart anything"


def failing_overlay(tmp: Path) -> Path:
    real = Path(os.path.realpath(tmp))
    rel = os.path.relpath(ROOT / "k8s" / "overlays" / "kind-test", real)
    (real / "kustomization.yaml").write_text(f"""apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - {rel}
configMapGenerator:
  - name: statloom-config
    behavior: merge
    literals:
      - KAFKA_JOBS_PARTITIONS=3
patches:
  - target: {{kind: Deployment, name: worker}}
    patch: '[{{"op":"add","path":"/spec/template/metadata/annotations","value":{{"statloom.io/marker":"failing-deploy"}}}}]'
""")
    return real


def test_a5a_a_failed_setup_does_not_roll_out_and_earlier_successes_do_not_count(life, tmp_path):
    e = life
    previous = setup_jobs(e)
    assert previous and all("Complete" in conditions(j) for j in previous.values())
    before = workload_state(e)
    r = deploy(e, str(failing_overlay(tmp_path)), "--skip-build")
    assert r.returncode != 0, r.stdout[-3000:]
    assert "setup failed" in r.stdout and "FAILED" in r.stdout, r.stdout[-3000:]
    jobs = setup_jobs(e)
    failed = [n for n, j in jobs.items() if "Failed" in conditions(j)]
    assert failed and all(n.startswith("topic-init-") and n not in previous for n in failed), jobs.keys()
    assert all(n in jobs and "Complete" in conditions(jobs[n]) for n in previous), "earlier Jobs still Complete"
    assert workload_state(e) == before, "the workloads changed although the setup failed"
    tmpl = e.kj("get", "deployment", "worker")["spec"]["template"]["metadata"]
    assert "statloom.io/marker" not in (tmpl.get("annotations") or {})
    jid = e.api.submit(e.fx, "fast")                              # the previous version keeps working
    wait_status(e, jid, "succeeded")


def test_a5b_the_retry_with_the_corrected_overlay_succeeds_and_prunes_the_failure(life):
    e = life
    r = deploy(e, "kind-test", "--skip-build")
    assert r.returncode == 0, r.stdout[-3000:]
    jobs = setup_jobs(e)
    assert len(jobs) == 2 and all("Complete" in conditions(j) for j in jobs.values()), jobs.keys()
    jid = e.api.submit(e.fx, "fast")
    wait_status(e, jid, "succeeded")


def test_k12b_down_removes_everything_and_up_again_works(life):
    e = life
    node = f"{e.cluster}-control-plane"
    vols = set(json.loads(run(["docker", "inspect", node]).stdout)[0].get("Mounts", []) and
               [m.get("Name") for m in json.loads(run(["docker", "inspect", node]).stdout)[0]["Mounts"] if m.get("Name")])
    run(["bash", "scripts/k8s/down.sh"], env=e.env, timeout=600)
    assert e.cluster not in run(["kind", "get", "clusters"], check=False).stdout.split()
    assert node not in run(["docker", "ps", "-a", "--format", "{{.Names}}"]).stdout.split()
    left = set(run(["docker", "volume", "ls", "-q"]).stdout.split())
    assert not (vols & left), f"volumes of the deleted node remain: {vols & left}"
    run(["bash", "scripts/k8s/up.sh"], env=e.env, timeout=600)
    r = deploy(e, "kind-test", "--skip-build")
    assert r.returncode == 0, r.stdout[-3000:]
    prepare(e)
    e.wait_workers_ready(1)
    jid = e.api.submit(e.fx, "fast")
    wait_status(e, jid, "succeeded")
    assert e.pg.job(jid)["results"] == 1
