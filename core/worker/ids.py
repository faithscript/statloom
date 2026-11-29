"""core/worker/ids.py: a worker's identity (D13).

`{hostname}-{pid}-{8 random hex}`, created once per process start. A restarted process never shares an
identity with its predecessor, so the fence (claimed_by, attempt_count) cannot be satisfied by a worker that
merely shares a name with a dead one; and a job row whose claimed_by equals this id can only have been
claimed by this process life (what makes reconciliation after an unconfirmed claim sound).
The result always matches the logging allow-list shape `[A-Za-z0-9._-]{1,64}`.
"""
import os
import re
import secrets
import socket

_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")
_HOST_MAX = 40


def new_worker_id(hostname: str | None = None, pid: int | None = None) -> str:
    host = _UNSAFE.sub("-", (hostname if hostname is not None else socket.gethostname()))[:_HOST_MAX].strip("-.") or "host"
    return f"{host}-{os.getpid() if pid is None else pid}-{secrets.token_hex(4)}"
