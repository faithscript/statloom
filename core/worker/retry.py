"""core/worker/retry.py: which failures retry, how long to wait, and when to stop (D9, W19, W21).

Navigation:
  Failure     code, message, transient
  classify    exception -> Failure (made once, at the source: the typed errors of Components 2 to 4)
  backoff     equal-jitter delay with a clamped exponent (pure; the RNG is injected)
  decide      Retry(delay) or Terminal
  MAPPING     the table, exported so a test can prove it covers every error class

Only ConnectionFailed and QueryTimeout are transient. Everything else is permanent, including an
unexpected exception (a bug fails the same way again; retrying only amplifies load). A database error while
RECORDING an outcome is not a job failure at all (the worker reconciles instead); it is not classified here.
Messages: connector and security failures use fixed text (never exception text); engine and metric failures
use their own messages, which name the rule and the field and never a value (their modules guarantee this).
"""
import random
from dataclasses import dataclass

from core.connectors.errors import (AuthenticationFailed, ConfigInvalid, ConnectionFailed, ConnectorError, QueryRejected,
                                    QueryTimeout, ResultTooLarge, UnknownConnectorType)
from core.engines.errors import (DegenerateData, EngineCrashed, EngineDeclarationInvalid, EngineError, EngineMismatch,
                                 InputInvalid, InsufficientData, OutputInvalid, UnknownEngine)
from core.metrics.errors import MetricError, OutputContractViolation, ParameterInvalid, TemplateInvalid
from core.security import SecretsConfigError
from core.security.secrets import SecretDecryptionError

MAX_MESSAGE = 500
MAX_EXPONENT = 30

# error class -> (failure code, fixed message or None to use the error's own value-free message)
MAPPING: dict[type, tuple[str, str | None]] = {
    ConnectionFailed: ("connection_failed", "could not reach the user database"),
    QueryTimeout: ("query_timeout", "the query exceeded its time limit"),
    AuthenticationFailed: ("authentication_failed", "the user database rejected the credentials"),
    QueryRejected: ("query_rejected", "the user database rejected the query"),
    ResultTooLarge: ("result_too_large", "the query result exceeded the row limit"),
    ConfigInvalid: ("connection_config_invalid", "the connection configuration is invalid"),
    UnknownConnectorType: ("connection_config_invalid", "the connection type is not supported"),
    TemplateInvalid: ("metric_invalid", None),
    ParameterInvalid: ("metric_invalid", None),
    OutputContractViolation: ("query_output_invalid", None),
    InputInvalid: ("input_invalid", None),
    InsufficientData: ("insufficient_data", None),
    DegenerateData: ("degenerate_data", None),
    OutputInvalid: ("output_invalid", None),
    EngineMismatch: ("engine_mismatch", None),
    EngineCrashed: ("engine_crashed", None),
    UnknownEngine: ("unknown_engine", None),
    EngineDeclarationInvalid: ("engine_declaration_invalid", None),
    SecretDecryptionError: ("credential_unavailable", "the stored credential could not be decrypted"),
    SecretsConfigError: ("credential_unavailable", "the credential encryption key is not configured"),
}


@dataclass(frozen=True)
class Failure:
    code: str
    message: str
    transient: bool


def classify(exc: BaseException) -> Failure:
    for cls in type(exc).__mro__:                     # most specific mapped class wins
        if cls in MAPPING:
            code, fixed = MAPPING[cls]
            message = fixed if fixed is not None else (getattr(exc, "message", None) or str(exc) or code)
            return Failure(code, message[:MAX_MESSAGE], bool(getattr(exc, "transient", False)))
    return Failure("internal_error", f"unexpected {type(exc).__name__}", False)      # the type only


def backoff(attempt: int, base: float, cap: float, rng: random.Random | None = None) -> float:
    """Equal jitter: half the (capped) exponential delay is guaranteed, the other half is random.
    The exponent is clamped, so no attempt number (however large) can overflow."""
    if attempt < 1:
        raise ValueError("attempt starts at 1")
    if not (0 < base <= cap):
        raise ValueError("require 0 < base <= cap")
    d = min(cap, base * 2.0 ** min(attempt - 1, MAX_EXPONENT))
    half = d / 2.0
    return half + (rng or random).uniform(0.0, half)


@dataclass(frozen=True)
class Retry:
    delay_seconds: float


@dataclass(frozen=True)
class Terminal:
    pass


def decide(failure: Failure, attempt: int, max_attempts: int, base: float, cap: float,
           rng: random.Random | None = None) -> Retry | Terminal:
    """Retry only a transient failure while attempts remain (attempt is the one that just failed)."""
    if failure.transient and attempt < max_attempts:
        return Retry(backoff(attempt, base, cap, rng))
    return Terminal()
