"""Phase B Kubernetes tier, D1: the crash-recovery demonstration with the DEFAULT timings (the `kind` overlay).

The same evidence as K6, with the real lease (60 s) and recovery interval (15 s), and the elapsed times recorded as
OBSERVATIONS of this run (kill -> reclaim, reclaim -> completion), not as a benchmark. The only timing assertions are
the ones the design implies: the reclaim cannot come before the lease expired, and it should come within one lease plus
one recovery interval plus a stated slack after the last heartbeat.
"""
import uuid

import pytest

from tests.deploy.harness import KindEnv, docker_available, free_port, run, worker_events
from tests.deploy.test_compose import assert_expired_lease_recovery
from tests.deploy.test_k8s import TARGET_HOST, at_replicas, prepare, wait_running, wait_status  # noqa: F401
from tests.worker_procs import wait_for

pytestmark = pytest.mark.deploy_k8s
LEASE, RECOVERY_INTERVAL, SLACK = 60, 15, 30


@pytest.fixture(scope="module")
def denv():
    if not docker_available():
        pytest.fail("needs Docker", pytrace=False)
    name, port = f"statloom-d{uuid.uuid4().hex[:6]}", free_port()
    env = {"STATLOOM_KIND_CLUSTER": name, "STATLOOM_API_HOST_PORT": str(port)}
    try:
        run(["bash", "scripts/k8s/up.sh"], env=env, timeout=600)
        r = run(["bash", "scripts/k8s/deploy.sh", "kind"], env=env, timeout=1200, check=False)
        assert r.returncode == 0, r.stdout[-3000:]
        e = KindEnv(name, port)
        prepare(e)
        yield e
    finally:
        run(["bash", "scripts/k8s/down.sh"], env=env, check=False, timeout=600)


def test_d1_default_timings_abrupt_kill_is_recovered_after_the_real_lease(denv):
    e = denv
    at_replicas(e, 2)
    jid = e.api.submit(e.fx, "slow", hold=20)                     # under the default 30 s query timeout
    j = wait_running(e, jid)
    x, pod = j["claimed_by"], e.pod_of_worker(j["claimed_by"])
    wait_for(lambda: e.pg.active_metric_queries() >= 1, "the slow metric query to be executing", 30)
    killed_at = e.pg.value("SELECT extract(epoch FROM clock_timestamp())")
    lease_left = e.pg.value(f"SELECT extract(epoch FROM lease_expires_at - clock_timestamp()) FROM job WHERE id = '{jid}'")
    e.sigkill_worker(pod)
    wait_status(e, jid, "succeeded", timeout=LEASE + RECOVERY_INTERVAL + 20 + SLACK + 60)
    y, a = assert_expired_lease_recovery(e.pg, jid, x, j["attempt_count"])
    reclaim = [r for r in a.reclaims() if r["old_claimed_by"] == x][0]
    reclaim_at = e.pg.value(f"SELECT extract(epoch FROM '{reclaim['at']}'::timestamptz)")
    done_at = e.pg.value(f"SELECT extract(epoch FROM '{a.completion()['at']}'::timestamptz)")
    to_reclaim, to_done = reclaim_at - killed_at, done_at - killed_at
    assert to_reclaim >= lease_left - 1, "reclaimed before the lease could have expired"
    assert to_reclaim <= lease_left + RECOVERY_INTERVAL + SLACK, f"reclaim took {to_reclaim:.1f} s"
    prev = worker_events(e.logs(pod, previous=True))
    assert not any(m.get("message", "").startswith("shutdown_") for m in prev)
    print(f"D1 observation (not a benchmark): lease left at kill {lease_left:.1f} s; kill -> reclaim {to_reclaim:.1f} s; "
          f"kill -> completion {to_done:.1f} s; reclaimer {y} "
          f"({'same pod, restarted container' if e.pod_of_worker(y) == pod else 'another pod'})")
