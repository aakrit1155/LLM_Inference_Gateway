import hmac
import json
import os
from dataclasses import dataclass, field


class ConfigurationError(ValueError):
    """Raised when gateway environment configuration is invalid."""


@dataclass(frozen=True, slots=True)
class CallerConfig:
    caller_id: str
    api_key: str = field(repr=False)
    allow_high_priority: bool = False


@dataclass(frozen=True, slots=True)
class Settings:
    callers: tuple[CallerConfig, ...] = field(repr=False)
    redis_url: str = field(default="redis://127.0.0.1:6379/0", repr=False)
    redis_key_prefix: str = "llm_gw:dev"
    bucket_capacity: int = 10
    bucket_refill_per_sec: float = 2.0
    max_pending_jobs: int = 128
    worker_count: int = 4
    max_reply_waiters: int = 132
    max_attempts: int = 2
    per_attempt_timeout_s: float = 2.0
    reply_reserve_s: float = 0.02
    min_retry_budget_s: float = 0.1
    retry_jitter_max_s: float = 0.1
    breaker_failure_threshold: int = 5
    breaker_cooldown_s: float = 30.0
    reply_ttl_s: int = 30
    queue_ttl_s: int = 60
    shutdown_grace_s: float = 5.0
    mock_a_delay_ms: int = 0
    mock_b_delay_ms: int = 0
    mock_a_reply: str = "Synthetic response from mock_a."
    mock_b_reply: str = "Synthetic response from mock_b."

    def __post_init__(self) -> None:
        if not self.callers:
            raise ConfigurationError("At least one caller API key must be configured.")
        seen_ids: set[str] = set()
        for caller in self.callers:
            if not caller.caller_id or not caller.caller_id.strip():
                raise ConfigurationError("Caller ID must not be blank.")
            if not caller.api_key or not caller.api_key.strip():
                raise ConfigurationError("Caller API key must not be blank.")
            if caller.caller_id in seen_ids:
                raise ConfigurationError("Caller IDs must be unique.")
            seen_ids.add(caller.caller_id)
        if not self.redis_key_prefix or not self.redis_key_prefix.strip():
            raise ConfigurationError("REDIS_KEY_PREFIX must not be blank.")
        if self.bucket_capacity < 1:
            raise ConfigurationError("BUCKET_CAPACITY must be >= 1.")
        if self.bucket_refill_per_sec <= 0:
            raise ConfigurationError("BUCKET_REFILL_PER_SEC must be > 0.")
        if self.max_pending_jobs < 1:
            raise ConfigurationError("MAX_PENDING_JOBS must be >= 1.")
        if self.worker_count < 1:
            raise ConfigurationError("WORKER_COUNT must be >= 1.")
        if self.max_reply_waiters < 1:
            raise ConfigurationError("MAX_REPLY_WAITERS must be >= 1.")
        if self.max_attempts < 1:
            raise ConfigurationError("MAX_ATTEMPTS must be >= 1.")
        if self.per_attempt_timeout_s <= 0:
            raise ConfigurationError("PER_ATTEMPT_TIMEOUT_S must be > 0.")
        if self.reply_reserve_s < 0:
            raise ConfigurationError("REPLY_RESERVE_S must be >= 0.")
        if self.min_retry_budget_s <= 0:
            raise ConfigurationError("MIN_RETRY_BUDGET_S must be > 0.")
        if self.retry_jitter_max_s < 0:
            raise ConfigurationError("RETRY_JITTER_MAX_S must be >= 0.")
        if self.breaker_failure_threshold < 1:
            raise ConfigurationError("BREAKER_FAILURE_THRESHOLD must be >= 1.")
        if self.breaker_cooldown_s <= 0:
            raise ConfigurationError("BREAKER_COOLDOWN_S must be > 0.")
        if self.reply_ttl_s < 1:
            raise ConfigurationError("REPLY_TTL_S must be >= 1.")
        if self.queue_ttl_s < 1:
            raise ConfigurationError("QUEUE_TTL_S must be >= 1.")
        if self.shutdown_grace_s < 0:
            raise ConfigurationError("SHUTDOWN_GRACE_S must be >= 0.")
        if self.mock_a_delay_ms < 0 or self.mock_b_delay_ms < 0:
            raise ConfigurationError("Mock delay values must be >= 0.")

    def authenticate(self, candidate_key: str) -> CallerConfig | None:
        """Match candidate key in constant time across all configured callers."""
        if not candidate_key:
            return None
        matched: CallerConfig | None = None
        for caller in self.callers:
            if hmac.compare_digest(candidate_key, caller.api_key):
                matched = caller
        return matched

    @classmethod
    def from_env(cls, environ: dict[str, str] | None = None) -> "Settings":
        env = os.environ if environ is None else environ
        callers = _load_callers(env)
        max_pending_jobs = _parse_int(env, "MAX_PENDING_JOBS", 128)
        worker_count = _parse_int(env, "WORKER_COUNT", 4)
        max_reply_waiters = _parse_int(
            env,
            "MAX_REPLY_WAITERS",
            max_pending_jobs + worker_count,
        )
        return cls(
            callers=callers,
            redis_url=env.get("REDIS_URL", "redis://127.0.0.1:6379/0"),
            redis_key_prefix=env.get("REDIS_KEY_PREFIX", "llm_gw:dev"),
            bucket_capacity=_parse_int(env, "BUCKET_CAPACITY", 10),
            bucket_refill_per_sec=_parse_float(env, "BUCKET_REFILL_PER_SEC", 2.0),
            max_pending_jobs=max_pending_jobs,
            worker_count=worker_count,
            max_reply_waiters=max_reply_waiters,
            max_attempts=_parse_int(env, "MAX_ATTEMPTS", 2),
            per_attempt_timeout_s=_parse_float(env, "PER_ATTEMPT_TIMEOUT_S", 2.0),
            reply_reserve_s=_parse_float(env, "REPLY_RESERVE_S", 0.02),
            min_retry_budget_s=_parse_float(env, "MIN_RETRY_BUDGET_S", 0.1),
            retry_jitter_max_s=_parse_float(env, "RETRY_JITTER_MAX_S", 0.1),
            breaker_failure_threshold=_parse_int(env, "BREAKER_FAILURE_THRESHOLD", 5),
            breaker_cooldown_s=_parse_float(env, "BREAKER_COOLDOWN_S", 30.0),
            reply_ttl_s=_parse_int(env, "REPLY_TTL_S", 30),
            queue_ttl_s=_parse_int(env, "QUEUE_TTL_S", 60),
            shutdown_grace_s=_parse_float(env, "SHUTDOWN_GRACE_S", 5.0),
            mock_a_delay_ms=_parse_int(env, "MOCK_A_DELAY_MS", 0),
            mock_b_delay_ms=_parse_int(env, "MOCK_B_DELAY_MS", 0),
            mock_a_reply=env.get("MOCK_A_REPLY", "Synthetic response from mock_a."),
            mock_b_reply=env.get("MOCK_B_REPLY", "Synthetic response from mock_b."),
        )


def _load_callers(env: dict[str, str] | os._Environ[str]) -> tuple[CallerConfig, ...]:
    raw_multi = env.get("GATEWAY_API_KEYS")
    if raw_multi:
        try:
            parsed = json.loads(raw_multi)
        except json.JSONDecodeError as exc:
            raise ConfigurationError("GATEWAY_API_KEYS must be valid JSON.") from exc
        if not isinstance(parsed, dict) or not parsed:
            raise ConfigurationError("GATEWAY_API_KEYS must be a non-empty JSON object.")
        callers: list[CallerConfig] = []
        for caller_id, entry in parsed.items():
            if not isinstance(caller_id, str) or not isinstance(entry, dict):
                raise ConfigurationError("Invalid caller entry in GATEWAY_API_KEYS.")
            api_key = entry.get("api_key")
            allow_high = entry.get("allow_high_priority", False)
            if not isinstance(api_key, str) or not isinstance(allow_high, bool):
                raise ConfigurationError("Invalid caller fields in GATEWAY_API_KEYS.")
            callers.append(
                CallerConfig(
                    caller_id=caller_id,
                    api_key=api_key,
                    allow_high_priority=allow_high,
                )
            )
        return tuple(callers)

    single_key = env.get("GATEWAY_API_KEY", "")
    if not single_key:
        raise ConfigurationError(
            "Set GATEWAY_API_KEY or GATEWAY_API_KEYS before starting the gateway."
        )
    allow_high = _parse_bool(env, "GATEWAY_DEFAULT_HIGH_PRIORITY", False)
    return (
        CallerConfig(
            caller_id="default",
            api_key=single_key,
            allow_high_priority=allow_high,
        ),
    )


def _parse_int(env: dict[str, str] | os._Environ[str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigurationError(f"{name} must be an integer.") from exc


def _parse_float(
    env: dict[str, str] | os._Environ[str], name: str, default: float
) -> float:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigurationError(f"{name} must be a number.") from exc


def _parse_bool(env: dict[str, str] | os._Environ[str], name: str, default: bool) -> bool:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    lowered = raw.strip().lower()
    if lowered in {"1", "true", "yes"}:
        return True
    if lowered in {"0", "false", "no"}:
        return False
    raise ConfigurationError(f"{name} must be true or false.")
