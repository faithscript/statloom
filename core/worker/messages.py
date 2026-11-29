"""core/worker/messages.py: strict parsing of a Kafka job message (W13, W24).

Navigation:
  parse_message   bytes -> job id (UUID), or MalformedMessage(reason)
  MalformedMessage  carries ONLY a reason code from REASONS; never any part of the payload
  fingerprint     (length, short hash) of a payload, for logs: enough to correlate, nothing to leak

The value must be UTF-8 JSON, an object with exactly one key `job_id` (a duplicate key counts as an
unexpected field), whose value is a canonical hyphenated UUID string; at most 1 KiB. This is exactly what
the API's KafkaJobPublisher writes (a test feeds the real publisher's bytes through this parser).
"""
import hashlib
import json
import re
import uuid

MAX_BYTES = 1024
REASONS = frozenset({"empty", "too_large", "not_utf8", "not_json", "not_object", "missing_job_id",
                     "unexpected_fields", "bad_job_id"})
_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z")


class MalformedMessage(Exception):
    def __init__(self, reason: str):
        assert reason in REASONS
        super().__init__(reason)
        self.reason = reason


def _no_duplicates(pairs):
    keys = [k for k, _ in pairs]
    if len(keys) != len(set(keys)):
        raise MalformedMessage("unexpected_fields")
    return dict(pairs)


def parse_message(value: bytes | None) -> uuid.UUID:
    if not value:
        raise MalformedMessage("empty")
    if len(value) > MAX_BYTES:
        raise MalformedMessage("too_large")
    try:
        text = value.decode("utf-8")
    except UnicodeDecodeError:
        raise MalformedMessage("not_utf8") from None
    try:
        obj = json.loads(text, object_pairs_hook=_no_duplicates, parse_constant=_reject_constant)
    except MalformedMessage:
        raise
    except (ValueError, RecursionError):       # JSONDecodeError is a ValueError; deep nesting is a RecursionError
        raise MalformedMessage("not_json") from None
    if not isinstance(obj, dict):
        raise MalformedMessage("not_object")
    if "job_id" not in obj:
        raise MalformedMessage("missing_job_id" if not obj else "unexpected_fields")
    if len(obj) != 1:
        raise MalformedMessage("unexpected_fields")
    raw = obj["job_id"]
    if not isinstance(raw, str) or not _UUID.match(raw):
        raise MalformedMessage("bad_job_id")
    return uuid.UUID(raw)


def _reject_constant(_name):
    raise ValueError("NaN or Infinity")


def fingerprint(value: bytes | None) -> tuple[int, str]:
    data = value or b""
    return len(data), hashlib.sha256(data).hexdigest()[:12]
