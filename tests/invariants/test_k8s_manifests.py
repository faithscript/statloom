"""Component 7 Phase B, test S3: the Kubernetes manifests, as Kustomize renders them for every overlay (no cluster).

The rendered output (`kubectl kustomize k8s/overlays/<overlay>`) is parsed with PyYAML and checked object by object,
so a rule holds for what would actually be applied, patches included.

Navigation:
  render                      kubectl kustomize -> list of objects (skipped, with the reason, if kubectl is absent)
  resources                   every container: CPU and memory requests AND limits
  probes                      API and worker: startup/liveness on /healthz, readiness on /readyz (PB11 numbers)
  grace vs budget             worker terminationGracePeriodSeconds >= hard exit + 15, the hard exit computed by the
                              worker's own load_worker_settings from the ConfigMap the overlay renders
  images                      own images never `latest`, pulled Never in kind overlays; backing images pinned by digest
  hardening                   non-root, no privilege escalation, all capabilities dropped, RuntimeDefault seccomp, no
                              service-account token, read-only root for the app containers and Jobs; no host access
  secrets                     no Secret object rendered; secret-bearing variables only via secretKeyRef; no secret-like
                              key in the ConfigMap; secret.example.yaml never referenced
  structure                   stage labels on every object; Jobs use args (tini stays PID 1), Never restart, bounded;
                              workers have no Service; rolling updates keep old pods until new ones are ready
"""
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
OVERLAYS = ["kind", "kind-test"]
SECRET_VARS = {"DATABASE_URL", "STATLOOM_SECRET_KEY", "POSTGRES_PASSWORD"}


def render(overlay: str) -> list[dict]:
    import yaml
    if not shutil.which("kubectl"):
        pytest.skip("kubectl is not installed: the manifest rules need `kubectl kustomize`")
    out = subprocess.run(["kubectl", "kustomize", str(ROOT / "k8s" / "overlays" / overlay)], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    return [d for d in yaml.safe_load_all(out.stdout) if d]


@pytest.fixture(scope="module", params=OVERLAYS)
def objs(request):
    return request.param, render(request.param)


def pod_specs(objects):
    for o in objects:
        if o["kind"] in ("Deployment", "StatefulSet", "Job"):
            yield o, o["spec"]["template"]["spec"]


def containers(objects):
    for o, spec in pod_specs(objects):
        for c in spec.get("initContainers", []) + spec["containers"]:
            yield o, spec, c


def by(objects, kind, name):
    return next(o for o in objects if o["kind"] == kind and o["metadata"]["name"] == name)


def configmap(objects) -> dict:
    [cm] = [o for o in objects if o["kind"] == "ConfigMap"]
    return cm


# --- resources and probes ---------------------------------------------------------------------------------------------------
def test_every_container_has_cpu_and_memory_requests_and_limits(objs):
    _, objects = objs
    for o, _, c in containers(objects):
        r = c.get("resources", {})
        for part in ("requests", "limits"):
            assert {"cpu", "memory"} <= set(r.get(part, {})), f"{o['metadata']['name']}/{c['name']} {part}"


@pytest.mark.parametrize("name, port", [("api", "http"), ("worker", "health")])
def test_probes_follow_what_the_endpoints_mean(objs, name, port):
    _, objects = objs
    c = by(objects, "Deployment", name)["spec"]["template"]["spec"]["containers"][0]
    for probe, path in (("startupProbe", "/healthz"), ("livenessProbe", "/healthz"), ("readinessProbe", "/readyz")):
        assert c[probe]["httpGet"] == {"path": path, "port": port}, (name, probe)
    assert c["startupProbe"]["periodSeconds"] * c["startupProbe"]["failureThreshold"] >= 60
    assert (c["livenessProbe"]["periodSeconds"], c["livenessProbe"]["failureThreshold"]) == (10, 3)
    assert (c["readinessProbe"]["periodSeconds"], c["readinessProbe"]["failureThreshold"]) == (5, 2)


# --- the grace period against the shutdown budget -----------------------------------------------------------------------------
def test_the_worker_grace_period_covers_its_shutdown_budget_plus_15_seconds(objs, monkeypatch):
    from core.config import load_worker_settings
    overlay, objects = objs
    data = configmap(objects)["data"]
    for k in list(os.environ):
        if k.startswith("WORKER_") or k == "PUBLISH_TIMEOUT_SECONDS":
            monkeypatch.delenv(k)
    for k, v in data.items():
        monkeypatch.setenv(k, v)
    ws = load_worker_settings(float(data.get("PUBLISH_TIMEOUT_SECONDS", "5")))   # also proves the values are valid
    grace = by(objects, "Deployment", "worker")["spec"]["template"]["spec"]["terminationGracePeriodSeconds"]
    assert grace >= ws.hard_exit_after_seconds + 15, (overlay, grace, ws.hard_exit_after_seconds)
    if overlay == "kind":
        assert ws.hard_exit_after_seconds == 55 and grace == 75


# --- images ----------------------------------------------------------------------------------------------------------------------
def test_images_are_pinned_and_never_pulled_for_our_own_builds(objs):
    _, objects = objs
    for o, _, c in containers(objects):
        img = c["image"]
        assert not img.endswith(":latest") and ":" in img, img
        if img.startswith("statloom-"):
            assert c["imagePullPolicy"] == "Never", f"{o['metadata']['name']}: a missing image must fail, not be pulled"
        else:
            assert re.search(r"@sha256:[0-9a-f]{64}$", img), f"{img}: backing images are pinned by digest"


# --- hardening ---------------------------------------------------------------------------------------------------------------------
def test_pods_are_hardened_and_have_no_host_access(objs):
    _, objects = objs
    for o, spec in pod_specs(objects):
        n = o["metadata"]["name"]
        assert spec.get("automountServiceAccountToken") is False, n
        sc = spec["securityContext"]
        assert sc["runAsNonRoot"] is True and sc["seccompProfile"]["type"] == "RuntimeDefault", n
        assert not spec.get("hostNetwork") and not spec.get("hostPID") and not spec.get("hostIPC"), n
        assert not any("hostPath" in v for v in spec.get("volumes", [])), n
        for c in spec["containers"]:
            csc = c["securityContext"]
            assert csc["allowPrivilegeEscalation"] is False and csc["capabilities"]["drop"] == ["ALL"], n
            assert not any("hostPort" in p for p in c.get("ports", [])), n
            if c["image"].startswith("statloom-"):
                assert csc["readOnlyRootFilesystem"] is True, n
                assert sc["runAsUser"] == 10001, n


# --- secrets ---------------------------------------------------------------------------------------------------------------------
def test_no_secret_value_is_rendered_and_secrets_arrive_only_by_reference(objs):
    _, objects = objs
    assert not [o for o in objects if o["kind"] == "Secret"], "the Secret is created by deploy.sh, never rendered"
    data = configmap(objects)["data"]
    assert not [k for k in data if re.search(r"PASSWORD|SECRET|DATABASE_URL|KEY$", k)], data
    for o, _, c in containers(objects):
        for e in c.get("env", []):
            if e["name"] in SECRET_VARS:
                assert "value" not in e and "secretKeyRef" in e.get("valueFrom", {}), (o["metadata"]["name"], e["name"])
    base = (ROOT / "k8s" / "base" / "kustomization.yaml").read_text()
    assert "secret.example.yaml" not in base.split("resources:")[1].split("configMapGenerator")[0]


def test_the_example_secret_holds_placeholders_only():
    text = (ROOT / "k8s" / "base" / "secret.example.yaml").read_text()
    for value in re.findall(r'^\s+\w+:\s*"([^"]*)"', text, re.M):
        assert "<" in value and ">" in value, value


# --- structure ---------------------------------------------------------------------------------------------------------------------
def test_every_object_carries_a_deploy_stage(objs):
    _, objects = objs
    stages = {o["metadata"].get("labels", {}).get("statloom.io/stage") for o in objects}
    assert stages == {"config", "backing", "setup", "app"}
    for o in objects:
        assert o["metadata"]["labels"]["statloom.io/stage"], o["metadata"]["name"]
    for o in objects:
        expected = {"Job": "setup", "StatefulSet": "backing", "Namespace": "config", "ConfigMap": "config"}.get(o["kind"])
        if expected:
            assert o["metadata"]["labels"]["statloom.io/stage"] == expected, o["metadata"]["name"]
    for name in ("api", "worker"):
        assert by(objects, "Deployment", name)["metadata"]["labels"]["statloom.io/stage"] == "app"


def test_setup_jobs_keep_tini_as_pid_1_and_are_bounded(objs):
    _, objects = objs
    for o in [o for o in objects if o["kind"] == "Job"]:
        spec = o["spec"]
        c = spec["template"]["spec"]["containers"][0]
        assert "command" not in c and c["args"], "args, not command: command would replace the tini ENTRYPOINT"
        assert spec["template"]["spec"]["restartPolicy"] == "Never"
        assert spec["backoffLimit"] <= 2 and spec["activeDeadlineSeconds"] <= 600


def test_the_configmap_is_content_hashed_and_every_reference_uses_that_name(objs):
    _, objects = objs
    name = configmap(objects)["metadata"]["name"]
    assert re.fullmatch(r"statloom-config-[a-z0-9]{10}", name), name
    for o, _, c in containers(objects):
        for ef in c.get("envFrom", []):
            assert ef["configMapRef"]["name"] == name, o["metadata"]["name"]


def test_workers_have_no_service_and_roll_out_without_losing_capacity(objs):
    _, objects = objs
    for s in [o for o in objects if o["kind"] == "Service"]:
        assert s["spec"]["selector"].get("app.kubernetes.io/component") != "worker"
    for name in ("api", "worker"):
        ru = by(objects, "Deployment", name)["spec"]["strategy"]["rollingUpdate"]
        assert ru["maxUnavailable"] == 0 and ru["maxSurge"] == 1


def test_the_api_is_published_on_localhost_only_by_the_kind_cluster():
    text = (ROOT / "k8s" / "kind" / "cluster.yaml").read_text()
    assert 'listenAddress: "127.0.0.1"' in text and 'apiServerAddress: "127.0.0.1"' in text
    assert re.search(r"image: kindest/node:v1\.37\.0@sha256:[0-9a-f]{64}", text)
