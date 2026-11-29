"""tests/worker_harness.py: run one real worker PROCESS with test-only step hooks (test code, never imported by core).

Usage: `python -m tests.worker_harness` with the usual environment (DATABASE_URL, STATLOOM_SECRET_KEY, KAFKA_*, WORKER_*)
and WORKER_TEST_PLAN = a JSON file:
  {"hooks": {"<step>": {"action": "hold" | "kill" | "stubborn" | "raise", "job": "<job id, optional>"}},
   "dispatcher": true, "recovery": true, "group": "<consumer group>", "marker_dir": "<dir>", "ledger": "<file>"}
  hold      write <marker_dir>/<step>.reached, then wait until <marker_dir>/<step>.go exists
  kill      SIGKILL this process at the step (a crash at that exact boundary)
  stubborn  write <step>.reached, then sleep forever (an executor that will not return)
  raise     raise RuntimeError at the step
The ledger file gets one line per user-database query started (an execution ledger). Production main has none of this.
"""
import json
import os
import signal
import sys
import time

from core.config import load_settings, load_worker_settings
from core.connectors import create_connector
from core.logging import configure_logging
from core.worker.pipeline import StepHooks
from core.worker.runtime import Worker


class PlanHooks(StepHooks):
    def __init__(self, plan: dict, marker_dir: str):
        self.plan, self.dir = plan, marker_dir

    def at(self, step, attempt):
        spec = self.plan.get(step)
        if not spec or (spec.get("job") and spec["job"] != str(attempt.job_id)):
            return
        open(os.path.join(self.dir, f"{step}.reached"), "w").write(str(attempt.job_id))
        action = spec["action"]
        if action == "kill":
            os.kill(os.getpid(), signal.SIGKILL)
        elif action == "hold":
            go = os.path.join(self.dir, f"{step}.go")
            while not os.path.exists(go):
                time.sleep(0.05)
        elif action == "stubborn":
            while True:
                time.sleep(3600)
        elif action == "raise":
            raise RuntimeError("planned failure")


def main() -> int:
    plan = json.load(open(os.environ["WORKER_TEST_PLAN"]))
    settings = load_settings()
    ws = load_worker_settings(settings.kafka.publish_timeout_seconds)
    configure_logging(settings.log_level)
    ledger = plan.get("ledger")

    def connector_factory(spec):
        if ledger:
            with open(ledger, "a") as f:
                f.write(f"{os.getpid()} {time.time()}\n")
        return create_connector(spec)
    w = Worker(database_url=settings.database_url, kafka=settings.kafka, settings=ws,
               group_id=plan.get("group", "statloom-workers"),
               hooks=PlanHooks(plan.get("hooks", {}), plan.get("marker_dir", ".")), connector_factory=connector_factory,
               enable_dispatcher=plan.get("dispatcher", True), enable_recovery=plan.get("recovery", True),
               health_host="127.0.0.1")
    return w.run()


if __name__ == "__main__":
    sys.exit(main())
