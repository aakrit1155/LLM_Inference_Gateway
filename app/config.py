import hmac
import json
import os
from dataclasses import dataclass, field
from typing import Literal

VALID_REASONING_EFFORTS = frozenset({"", "none", "minimal", "low", "medium", "high"})


class ConfigurationError(ValueError):
    """Raised when gateway environment configuration is invalid."""


@dataclass(frozen=True, slots=True)
class ProviderConfig:
    name: str
    kind: Literal["openai_compat", "mock"]
    base_url: str = ""
    model: str = ""
    max_tokens: int = 128
    reasoning_effort: str = ""
    api_key: str = field(default="", repr=False)
    reply: str = "Synthetic response."
    delay_ms: int = 0
    failure_rate: float = 0.0
    failure_seed: int | None = None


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
    min_claim_budget_ms: int = 300
    mock_a_delay_ms: int = 0
    mock_b_delay_ms: int = 0
    mock_a_failure_rate: float = 0.0
    mock_b_failure_rate: float = 0.0
    mock_failure_seed: int | None = None
    mock_a_reply: str = "Synthetic response from mock_a."
    mock_b_reply: str = "Synthetic response from mock_b."
    ollama_base_url: str = ""
    ollama_model: str = ""
    ollama_max_tokens: int = 128
    ollama_api_key: str = field(default="", repr=False)
    ollama_reasoning_effort: str = ""
    providers: tuple[ProviderConfig, ...] = ()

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
        if self.min_claim_budget_ms < 0:
            raise ConfigurationError("MIN_CLAIM_BUDGET_MS must be >= 0.")
        if self.mock_a_delay_ms < 0 or self.mock_b_delay_ms < 0:
            raise ConfigurationError("Mock delay values must be >= 0.")
        if not 0.0 <= self.mock_a_failure_rate <= 1.0:
            raise ConfigurationError("MOCK_A_FAILURE_RATE must be between 0.0 and 1.0.")
        if not 0.0 <= self.mock_b_failure_rate <= 1.0:
            raise ConfigurationError("MOCK_B_FAILURE_RATE must be between 0.0 and 1.0.")
        has_ollama_url = bool(self.ollama_base_url.strip())
        has_ollama_model = bool(self.ollama_model.strip())
        if has_ollama_url != has_ollama_model:
            raise ConfigurationError(
                "Set both OLLAMA_BASE_URL and OLLAMA_MODEL together."
            )
        if has_ollama_url and not self.ollama_base_url.startswith(
            ("http://", "https://")
        ):
            raise ConfigurationError(
                "OLLAMA_BASE_URL must start with http:// or https://."
            )
        if self.ollama_max_tokens < 1:
            raise ConfigurationError("OLLAMA_MAX_TOKENS must be >= 1.")
        if self.ollama_reasoning_effort not in VALID_REASONING_EFFORTS:
            raise ConfigurationError(
                "OLLAMA_REASONING_EFFORT must be one of none, minimal, low, medium, or high."
            )
        seen_provider_names: set[str] = set()
        for provider in self.providers:
            if not provider.name or not provider.name.strip():
                raise ConfigurationError("Provider name must not be blank.")
            if provider.name in seen_provider_names:
                raise ConfigurationError("Provider names must be unique.")
            seen_provider_names.add(provider.name)
            if provider.kind == "openai_compat":
                if not provider.base_url.startswith(("http://", "https://")):
                    raise ConfigurationError(
                        f"Provider {provider.name} base_url must start with http:// or https://."
                    )
                if not provider.model.strip():
                    raise ConfigurationError(
                        f"Provider {provider.name} requires a non-blank model."
                    )
                if provider.max_tokens < 1:
                    raise ConfigurationError(
                        f"Provider {provider.name} max_tokens must be >= 1."
                    )
                if provider.reasoning_effort not in VALID_REASONING_EFFORTS:
                    raise ConfigurationError(
                        f"Provider {provider.name} reasoning_effort is invalid."
                    )
            elif provider.delay_ms < 0:
                raise ConfigurationError(
                    f"Provider {provider.name} delay_ms must be >= 0."
                )
            elif not 0.0 <= provider.failure_rate <= 1.0:
                raise ConfigurationError(
                    f"Provider {provider.name} failure_rate must be between 0.0 and 1.0."
                )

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
            min_claim_budget_ms=_parse_int(env, "MIN_CLAIM_BUDGET_MS", 300),
            mock_a_delay_ms=_parse_int(env, "MOCK_A_DELAY_MS", 0),
            mock_b_delay_ms=_parse_int(env, "MOCK_B_DELAY_MS", 0),
            mock_a_failure_rate=_parse_float(env, "MOCK_A_FAILURE_RATE", 0.0),
            mock_b_failure_rate=_parse_float(env, "MOCK_B_FAILURE_RATE", 0.0),
            mock_failure_seed=_parse_optional_int(env, "MOCK_FAILURE_SEED"),
            mock_a_reply=env.get("MOCK_A_REPLY", "Synthetic response from mock_a."),
            mock_b_reply=env.get("MOCK_B_REPLY", "Synthetic response from mock_b."),
            ollama_base_url=env.get("OLLAMA_BASE_URL", "").strip(),
            ollama_model=env.get("OLLAMA_MODEL", "").strip(),
            ollama_max_tokens=_parse_int(env, "OLLAMA_MAX_TOKENS", 128),
            ollama_api_key=env.get("OLLAMA_API_KEY", "").strip(),
            ollama_reasoning_effort=env.get("OLLAMA_REASONING_EFFORT", "").strip().lower(),
            providers=_load_providers(env),
        )


def _load_providers(
    env: dict[str, str] | os._Environ[str],
) -> tuple[ProviderConfig, ...]:
    raw_providers = env.get("PROVIDERS_JSON", "").strip()
    if not raw_providers:
        return ()
    try:
        parsed = json.loads(raw_providers)
    except json.JSONDecodeError as exc:
        raise ConfigurationError("PROVIDERS_JSON must be valid JSON.") from exc
    if not isinstance(parsed, list) or not parsed:
        raise ConfigurationError("PROVIDERS_JSON must be a non-empty JSON array.")

    providers: list[ProviderConfig] = []
    for entry in parsed:
        if not isinstance(entry, dict):
            raise ConfigurationError("Each entry in PROVIDERS_JSON must be an object.")
        name = entry.get("name")
        kind = entry.get("kind", "openai_compat")
        if not isinstance(name, str) or kind not in {"openai_compat", "mock"}:
            raise ConfigurationError("Invalid provider name or kind in PROVIDERS_JSON.")
        if kind == "mock":
            delay_ms = entry.get("delay_ms", 0)
            reply = entry.get("reply", f"Synthetic response from {name}.")
            failure_rate = entry.get("failure_rate", 0.0)
            failure_seed = entry.get("failure_seed")
            if (
                not isinstance(delay_ms, int)
                or isinstance(delay_ms, bool)
                or not isinstance(reply, str)
                or not isinstance(failure_rate, (int, float))
                or isinstance(failure_rate, bool)
                or (
                    failure_seed is not None
                    and (not isinstance(failure_seed, int) or isinstance(failure_seed, bool))
                )
            ):
                raise ConfigurationError(f"Invalid mock provider config for {name}.")
            providers.append(
                ProviderConfig(
                    name=name,
                    kind="mock",
                    reply=reply,
                    delay_ms=delay_ms,
                    failure_rate=float(failure_rate),
                    failure_seed=failure_seed,
                )
            )
            continue

        base_url = entry.get("base_url")
        model = entry.get("model")
        max_tokens = entry.get("max_tokens", 128)
        reasoning_effort = entry.get("reasoning_effort", "")
        api_key_env = entry.get("api_key_env", "")
        if (
            not isinstance(base_url, str)
            or not isinstance(model, str)
            or not isinstance(max_tokens, int)
            or isinstance(max_tokens, bool)
            or not isinstance(reasoning_effort, str)
            or not isinstance(api_key_env, str)
        ):
            raise ConfigurationError(f"Invalid provider fields for {name}.")

        api_key = ""
        if api_key_env:
            api_key = env.get(api_key_env, "").strip()
            if not api_key:
                raise ConfigurationError(
                    f"Environment variable {api_key_env} is required for provider {name}."
                )

        providers.append(
            ProviderConfig(
                name=name,
                kind="openai_compat",
                base_url=base_url.strip(),
                model=model.strip(),
                max_tokens=max_tokens,
                reasoning_effort=reasoning_effort.strip().lower(),
                api_key=api_key,
            )
        )
    return tuple(providers)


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


def _parse_optional_int(
    env: dict[str, str] | os._Environ[str], name: str
) -> int | None:
    raw = env.get(name)
    if raw is None or raw == "":
        return None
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
