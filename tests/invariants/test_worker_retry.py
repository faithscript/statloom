"""Component 6, P2: failure classification, backoff and the retry decision (pure).

Navigation:
  classification   every typed error is mapped; a NEW error class fails this file until it is mapped
  messages         connector failures carry fixed text; a secret in an exception never reaches a failure message
  backoff          equal jitter: a floor, a cap, monotone bounds, no overflow for any attempt number
  decide           retry only transient failures while attempts remain
"""
import random
import re

import pytest

from core.connectors import errors as cerrors
from core.engines import errors as eerrors
from core.metrics import errors as merrors
from core.security import SecretsConfigError
from core.security.secrets import SecretDecryptionError
from core.worker.retry import MAPPING, Failure, Retry, Terminal, backoff, classify, decide

CODE = re.compile(r"[a-z][a-z0-9_]{0,63}\Z")        # the database's failure_code check
BASES = (cerrors.ConnectorError, eerrors.EngineError, merrors.MetricError)


def _all_subclasses(base):
    out = []
    for c in base.__subclasses__():
        out.append(c)
        out += _all_subclasses(c)
    return out


def _core_error_classes():
    found = []
    for base in BASES:
        found += [c for c in _all_subclasses(base) if c.__module__.startswith("core.")]
    return found


def test_every_core_error_class_is_mapped_so_a_new_one_cannot_slip_through():
    unmapped = [c.__name__ for c in _core_error_classes() if c not in MAPPING]
    assert unmapped == [], f"classify() has no entry for {unmapped}: add it to MAPPING"
    for base in BASES:                                   # a bare base class is a bug, not a user error
        assert classify(base("detail")).code == "internal_error"


@pytest.mark.parametrize("cls", _core_error_classes(), ids=lambda c: c.__name__)
def test_each_mapped_error_classifies_consistently(cls):
    f = classify(cls("detail"))
    assert CODE.fullmatch(f.code) and 0 < len(f.message) <= 500
    assert f.transient is bool(getattr(cls, "transient", False)), "the flag on the class and the table disagree"


def test_only_the_two_connector_errors_that_can_succeed_later_are_transient():
    transient = sorted(c.__name__ for c in MAPPING if classify(c("x")).transient)
    assert transient == ["ConnectionFailed", "QueryTimeout"]
    assert classify(cerrors.ConnectionFailed("x")).code == "connection_failed"
    assert classify(cerrors.QueryTimeout("x")).code == "query_timeout"


def test_the_security_errors_are_permanent_credential_failures():
    for exc in (SecretDecryptionError("k"), SecretsConfigError("k")):
        f = classify(exc)
        assert (f.code, f.transient) == ("credential_unavailable", False)


@pytest.mark.parametrize("exc", [ValueError("hunter2"), KeyError("hunter2"), RuntimeError("password=hunter2"),
                                 ZeroDivisionError(), OSError("hunter2")])
def test_an_unexpected_exception_is_permanent_and_records_only_its_type(exc):
    f = classify(exc)
    assert (f.code, f.transient) == ("internal_error", False)
    assert f.message == f"unexpected {type(exc).__name__}" and "hunter2" not in f.message


def test_connector_failures_never_carry_exception_text():
    for cls in (cerrors.ConnectionFailed, cerrors.AuthenticationFailed, cerrors.QueryRejected, cerrors.QueryTimeout):
        f = classify(cls("host=db.internal password=hunter2"))
        assert "hunter2" not in f.message and "db.internal" not in f.message


def test_engine_and_metric_messages_pass_through_but_are_truncated():
    f = classify(eerrors.InsufficientData("variant 'b' has 1 observation; at least 2 required"))
    assert f.message == "variant 'b' has 1 observation; at least 2 required"
    assert len(classify(eerrors.InputInvalid("x" * 5000)).message) == 500


def test_a_subclass_of_a_mapped_error_uses_the_most_specific_mapping():
    class MyTimeout(cerrors.QueryTimeout):
        pass
    assert classify(MyTimeout("x")).code == "query_timeout"


# --- backoff --------------------------------------------------------------------------------------
def test_backoff_stays_within_its_floor_and_cap_and_the_bound_never_decreases():
    rng = random.Random(1234)
    base, cap = 10.0, 300.0
    prev = 0.0
    for attempt in range(1, 60):
        d = min(cap, base * 2 ** (attempt - 1))
        draws = [backoff(attempt, base, cap, rng) for _ in range(300)]
        assert min(draws) >= d / 2 and max(draws) <= d, (attempt, d)
        assert d >= prev
        prev = d
    assert prev == cap


def test_the_documented_schedule():
    rng = random.Random(0)
    first = [backoff(1, 10, 300, rng) for _ in range(500)]
    second = [backoff(2, 10, 300, rng) for _ in range(500)]
    assert 5 <= min(first) and max(first) <= 10 and 10 <= min(second) and max(second) <= 20
    assert max(first) > 9 and min(first) < 6          # and the jitter really spans the range


@pytest.mark.parametrize("attempt", [31, 100, 1_000, 10**6, 10**18, 2**63])
def test_no_attempt_number_can_overflow(attempt):
    assert 150 <= backoff(attempt, 10, 300, random.Random(1)) <= 300


def test_backoff_rejects_nonsense():
    for args in ((0, 10, 300), (-1, 10, 300), (1, 0, 300), (1, -1, 300), (1, 400, 300)):
        with pytest.raises(ValueError):
            backoff(*args)


def test_jitter_actually_varies_with_the_default_rng():
    assert len({backoff(3, 10, 300) for _ in range(50)}) > 40       # not lock-step


# --- the decision -----------------------------------------------------------------------------------
TRANSIENT = Failure("connection_failed", "m", True)
PERMANENT = Failure("input_invalid", "m", False)


def test_decide_retries_a_transient_failure_only_while_attempts_remain():
    rng = random.Random(5)
    assert isinstance(decide(TRANSIENT, 1, 3, 10, 300, rng), Retry)
    assert isinstance(decide(TRANSIENT, 2, 3, 10, 300, rng), Retry)
    assert decide(TRANSIENT, 3, 3, 10, 300, rng) == Terminal()          # the cap: attempts exhausted
    assert decide(TRANSIENT, 5, 3, 10, 300, rng) == Terminal()
    assert decide(TRANSIENT, 1, 1, 10, 300, rng) == Terminal()          # a single-attempt job never retries


def test_decide_never_retries_a_permanent_failure():
    assert decide(PERMANENT, 1, 3, 10, 300) == Terminal()


def test_the_retry_delay_lies_in_the_documented_window():
    for attempt, lo, hi in ((1, 5, 10), (2, 10, 20)):
        for seed in range(100):
            r = decide(TRANSIENT, attempt, 3, 10, 300, random.Random(seed))
            assert lo <= r.delay_seconds <= hi
