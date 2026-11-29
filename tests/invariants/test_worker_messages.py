"""Component 6, P2: worker identity and strict Kafka message parsing (pure; no Kafka or database needed).

Navigation:
  identity     unique per process life, safe for logs and for the claimed_by column
  parsing      every malformed form maps to its reason code; nothing of the payload ever escapes
  contract     the bytes the API's real KafkaJobPublisher writes parse successfully
"""
import json
import logging
import re
import uuid

import pytest

from core.api.kafka_publisher import KafkaJobPublisher
from core.logging import configure_logging
from core.worker.ids import new_worker_id
from core.worker.messages import MAX_BYTES, REASONS, MalformedMessage, fingerprint, parse_message

JOB = uuid.uuid4()
CANARY = "CANARY-SECRET-9f3a"


# --- identity ----------------------------------------------------------------------------------
def test_worker_ids_are_unique_per_call_and_log_safe():
    ids = {new_worker_id() for _ in range(500)}
    assert len(ids) == 500
    for i in ids:
        assert re.fullmatch(r"[A-Za-z0-9._-]{1,64}", i) and re.fullmatch(r".+-\d+-[0-9a-f]{8}", i)


def test_a_restarted_process_with_the_same_host_and_pid_still_gets_a_new_identity():
    a, b = new_worker_id("pod-1", 7), new_worker_id("pod-1", 7)
    assert a != b and a.startswith("pod-1-7-") and b.startswith("pod-1-7-")


@pytest.mark.parametrize("host", ["", "bad host!\n", "é" * 100, "a" * 500, "..", "---"])
def test_hostnames_cannot_break_the_id_shape(host):
    assert re.fullmatch(r"[A-Za-z0-9._-]{1,64}", new_worker_id(host, 1))


# --- parsing -------------------------------------------------------------------------------------
def good(**over):
    return json.dumps({"job_id": str(JOB), **over}, separators=(",", ":")).encode()


def test_a_valid_message_parses():
    assert parse_message(good()) == JOB
    assert parse_message(('{"job_id":"%s"}' % str(JOB).upper()).encode()) == JOB      # uppercase hex is still a UUID


@pytest.mark.parametrize("value, reason", [
    (b"", "empty"), (None, "empty"),
    (b"x" * (MAX_BYTES + 1), "too_large"),
    (b'{"job_id":"\xff\xfe"}', "not_utf8"),
    (b"{not json", "not_json"), (b"NaN", "not_json"), (b'{"job_id": NaN}', "not_json"),
    (b"[" * 100000, "too_large"),                                  # size is checked before parsing
    (b"[" * 900, "not_json"),                                      # deep nesting must not crash the worker
    (b"[]", "not_object"), (b'"x"', "not_object"), (b"123", "not_object"), (b"null", "not_object"),
    (b"{}", "missing_job_id"),
    (b'{"other":1}', "unexpected_fields"),
    (good(extra=1), "unexpected_fields"),
    (('{"job_id":"%s","job_id":"%s"}' % (JOB, JOB)).encode(), "unexpected_fields"),     # a duplicate key
    (b'{"job_id":5}', "bad_job_id"), (b'{"job_id":null}', "bad_job_id"), (b'{"job_id":["x"]}', "bad_job_id"),
    (b'{"job_id":"not-a-uuid"}', "bad_job_id"),
    (('{"job_id":"%s"}' % JOB.hex).encode(), "bad_job_id"),                         # no hyphens
    (('{"job_id":"{%s}"}' % JOB).encode(), "bad_job_id"),                           # braces
    (('{"job_id":"urn:uuid:%s"}' % JOB).encode(), "bad_job_id"),
    (('{"job_id":" %s"}' % JOB).encode(), "bad_job_id"),
    (('{"job_id":"%s\\n"}' % JOB).encode(), "bad_job_id"),
])
def test_every_malformed_form_maps_to_its_reason(value, reason):
    with pytest.raises(MalformedMessage) as e:
        parse_message(value)
    assert e.value.reason == reason and reason in REASONS
    assert str(e.value) == reason                                   # the exception text is the reason code, nothing else


def test_the_exact_size_limit_is_accepted_and_one_byte_more_is_not():
    pad = b" " * (MAX_BYTES - len(good()))
    assert parse_message(good() + pad) == JOB                        # exactly the limit
    with pytest.raises(MalformedMessage):
        parse_message(good() + pad + b" ")


def test_nothing_of_a_hostile_payload_reaches_the_exception_or_the_logs(capsys):
    configure_logging("DEBUG")
    payloads = [f'{{"job_id":"{CANARY}"}}'.encode(), f'{{"x":"{CANARY}"}}'.encode(), CANARY.encode(),
                f'["{CANARY}"]'.encode(), f'{{"job_id":"{JOB}","{CANARY}":1}}'.encode()]
    for p in payloads:
        with pytest.raises(MalformedMessage) as e:
            parse_message(p)
        assert CANARY not in str(e.value) and CANARY not in repr(e.value) and CANARY not in repr(e.value.args)
        logging.getLogger("statloom.worker").warning("skipped: %s", e.value.reason)
    n, h = fingerprint(payloads[0])
    assert n == len(payloads[0]) and re.fullmatch(r"[0-9a-f]{12}", h) and CANARY not in h
    assert CANARY not in capsys.readouterr().out


# --- contract with the producer -----------------------------------------------------------------
class _CapturingProducer:
    """Stands in for the Kafka producer: records what would be produced and confirms delivery at once."""
    def __init__(self):
        self.produced = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.produced.append((topic, key, value))
        on_delivery(None, None)

    def poll(self, t=0):
        return 0

    def flush(self, t=0):
        return 0

    def purge(self, **kw):
        return None


def test_the_bytes_the_real_publisher_writes_parse_back_to_the_same_job_id():
    prod = _CapturingProducer()
    pub = KafkaJobPublisher("127.0.0.1:1", "t", timeout_seconds=1, producer=prod)
    try:
        ids = [uuid.uuid4() for _ in range(25)]
        for i in ids:
            pub.publish(str(i))
    finally:
        pub.close(timeout=1)
    assert [parse_message(v) for _, _, v in prod.produced] == ids
    assert all(k == str(i).encode() for (_, k, _), i in zip(prod.produced, ids))      # key = the job id too
