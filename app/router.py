import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from app.breaker import BreakerState, CircuitBreaker
from app.metrics import GatewayMetrics
from app.providers.base import (
    ChatProvider,
    Completion,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
)

RETRYABLE_ERROR_KINDS: frozenset[ProviderErrorKind] = frozenset(
    {"connection", "timeout", "rate_limit", "server"}
)


class RoutingError(Exception):
    """Normalized failure returned by the router to callers/workers."""

    def __init__(self, code: str, message: str, status_code: int, *, attempts: int, provider_ms: int) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.attempts = attempts
        self.provider_ms = provider_ms


@dataclass(frozen=True, slots=True)
class RouteResult:
    completion: Completion
    attempts: int
    provider_ms: int
    used_fallback: bool


@dataclass(slots=True)
class _ProviderSlot:
    provider: ChatProvider
    breaker: CircuitBreaker


class ProviderRouter:
    """Owns provider selection, attempt budget, backoff, and breaker updates."""

    def __init__(
        self,
        providers: list[ChatProvider],
        *,
        max_attempts: int = 2,
        per_attempt_timeout_s: float = 2.0,
        reply_reserve_s: float = 0.02,
        min_retry_budget_s: float = 0.1,
        retry_jitter_max_s: float = 0.1,
        breaker_failure_threshold: int = 5,
        breaker_cooldown_s: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rng: random.Random | None = None,
        metrics: GatewayMetrics | None = None,
    ) -> None:
        if not providers:
            raise ValueError("At least one provider is required.")
        self._max_attempts = max_attempts
        self._per_attempt_timeout_s = per_attempt_timeout_s
        self._reply_reserve_s = reply_reserve_s
        self._min_retry_budget_s = min_retry_budget_s
        self._retry_jitter_max_s = retry_jitter_max_s
        self._clock = clock
        self._sleeper = sleeper
        self._rng = rng if rng is not None else random.Random()
        self._metrics = metrics
        self._slots = [
            self._build_slot(
                provider,
                failure_threshold=breaker_failure_threshold,
                cooldown_s=breaker_cooldown_s,
            )
            for provider in providers
        ]

    def _build_slot(
        self,
        provider: ChatProvider,
        *,
        failure_threshold: int,
        cooldown_s: float,
    ) -> _ProviderSlot:
        def on_state_change(new_state: BreakerState) -> None:
            if self._metrics is not None:
                self._metrics.set_breaker_state(provider.name, int(new_state))

        if self._metrics is not None:
            self._metrics.set_breaker_state(provider.name, int(BreakerState.CLOSED))

        breaker = CircuitBreaker(
            failure_threshold=failure_threshold,
            cooldown_s=cooldown_s,
            clock=self._clock,
            on_state_change=on_state_change,
        )
        return _ProviderSlot(provider=provider, breaker=breaker)

    @property
    def provider_names(self) -> tuple[str, ...]:
        return tuple(slot.provider.name for slot in self._slots)

    def breaker_state(self, provider_name: str) -> BreakerState:
        for slot in self._slots:
            if slot.provider.name == provider_name:
                return slot.breaker.state
        raise KeyError(provider_name)

    async def _acquire_candidate(
        self,
        *,
        full_cap_available: bool,
        preferred_other_than: int | None,
    ) -> tuple[int, _ProviderSlot, int] | None:
        indices = list(range(len(self._slots)))
        if preferred_other_than is not None and len(indices) > 1:
            others = [index for index in indices if index != preferred_other_than]
            indices = others + [preferred_other_than]

        for index in indices:
            slot = self._slots[index]
            generation = await slot.breaker.try_acquire(
                full_cap_available=full_cap_available
            )
            if generation is not None:
                return index, slot, generation
        return None

    def _map_final_error(
        self,
        kind: ProviderErrorKind | None,
        *,
        deadline_s: float,
        attempts: int,
        provider_ms: int,
    ) -> RoutingError:
        if self._clock() >= deadline_s:
            return RoutingError(
                "deadline_exceeded",
                "Request deadline exceeded.",
                504,
                attempts=attempts,
                provider_ms=provider_ms,
            )
        if kind == "timeout":
            return RoutingError(
                "upstream_timeout",
                "Provider call timed out.",
                504,
                attempts=attempts,
                provider_ms=provider_ms,
            )
        if kind in {"client", "malformed"}:
            return RoutingError(
                "upstream_error",
                "Upstream provider failed to process the request.",
                502,
                attempts=attempts,
                provider_ms=provider_ms,
            )
        return RoutingError(
            "providers_unavailable",
            "No eligible provider could complete the request.",
            503,
            attempts=attempts,
            provider_ms=provider_ms,
        )

    async def route(
        self,
        request: ProviderRequest,
        *,
        deadline_s: float,
    ) -> RouteResult:
        attempts = 0
        total_provider_s = 0.0
        last_index: int | None = None
        last_error_kind: ProviderErrorKind | None = None
        last_retry_after_s: float | None = None
        used_fallback = False

        while attempts < self._max_attempts:
            available_s = (deadline_s - self._clock()) - self._reply_reserve_s
            if available_s <= 0:
                raise RoutingError(
                    "deadline_exceeded",
                    "Request deadline exceeded.",
                    504,
                    attempts=attempts,
                    provider_ms=max(0, round(total_provider_s * 1000)),
                )

            if attempts > 0 and available_s < self._min_retry_budget_s:
                raise self._map_final_error(
                    last_error_kind,
                    deadline_s=deadline_s,
                    attempts=attempts,
                    provider_ms=max(0, round(total_provider_s * 1000)),
                )

            attempt_timeout_s = min(self._per_attempt_timeout_s, available_s)
            full_cap_available = attempt_timeout_s >= self._per_attempt_timeout_s

            acquired = await self._acquire_candidate(
                full_cap_available=full_cap_available,
                preferred_other_than=last_index,
            )
            if acquired is None:
                raise self._map_final_error(
                    last_error_kind,
                    deadline_s=deadline_s,
                    attempts=attempts,
                    provider_ms=max(0, round(total_provider_s * 1000)),
                )

            index, slot, generation = acquired
            # Same-adapter retry requires backoff with jitter before attempt 2.
            if attempts > 0 and index == last_index:
                jitter_s = self._rng.uniform(0.0, self._retry_jitter_max_s)
                delay_s = max(jitter_s, last_retry_after_s or 0.0)
                budget_after_delay_s = (
                    (deadline_s - self._clock()) - self._reply_reserve_s - delay_s
                )
                if budget_after_delay_s < self._min_retry_budget_s:
                    await slot.breaker.record_probe_cancelled(generation)
                    raise self._map_final_error(
                        last_error_kind,
                        deadline_s=deadline_s,
                        attempts=attempts,
                        provider_ms=max(0, round(total_provider_s * 1000)),
                    )
                if self._metrics is not None:
                    self._metrics.record_retry(slot.provider.name)
                await self._sleeper(delay_s)
                available_s = (deadline_s - self._clock()) - self._reply_reserve_s
                if available_s <= 0:
                    await slot.breaker.record_probe_cancelled(generation)
                    raise RoutingError(
                        "deadline_exceeded",
                        "Request deadline exceeded.",
                        504,
                        attempts=attempts,
                        provider_ms=max(0, round(total_provider_s * 1000)),
                    )
                attempt_timeout_s = min(self._per_attempt_timeout_s, available_s)
                full_cap_available = attempt_timeout_s >= self._per_attempt_timeout_s
            elif index != 0:
                used_fallback = True
                if self._metrics is not None and attempts > 0:
                    self._metrics.record_fallback()

            attempts += 1
            last_index = index
            attempt_start_s = self._clock()
            error_kind: ProviderErrorKind | None = None
            retry_after_s: float | None = None

            try:
                async with asyncio.timeout(attempt_timeout_s):
                    completion = await slot.provider.complete(
                        request,
                        timeout_s=attempt_timeout_s,
                    )
                if (
                    not isinstance(completion.content, str)
                    or not completion.content.strip()
                ):
                    raise ProviderError(
                        "malformed", "provider returned empty content"
                    )
            except asyncio.CancelledError:
                await slot.breaker.record_probe_cancelled(generation)
                raise
            except TimeoutError:
                error_kind = "timeout"
            except ProviderError as exc:
                error_kind = exc.kind
                retry_after_s = exc.retry_after_s
            except Exception:
                error_kind = "server"
            finally:
                elapsed_s = max(0.0, self._clock() - attempt_start_s)
                total_provider_s += elapsed_s
                if self._metrics is not None:
                    self._metrics.observe_provider_duration(
                        slot.provider.name, elapsed_s
                    )

            if error_kind is None:
                await slot.breaker.record_success(generation)
                if self._metrics is not None:
                    self._metrics.record_provider_attempt(slot.provider.name, "success")
                return RouteResult(
                    completion=completion,
                    attempts=attempts,
                    provider_ms=max(0, round(total_provider_s * 1000)),
                    used_fallback=used_fallback,
                )

            counts_toward_breaker = error_kind in {"connection", "server"} or (
                error_kind == "timeout" and full_cap_available
            )
            await slot.breaker.record_failure(
                generation,
                counts_toward_breaker=counts_toward_breaker,
            )
            if self._metrics is not None:
                self._metrics.record_provider_attempt(slot.provider.name, error_kind)

            last_error_kind = error_kind
            last_retry_after_s = retry_after_s

            if error_kind not in RETRYABLE_ERROR_KINDS:
                raise self._map_final_error(
                    error_kind,
                    deadline_s=deadline_s,
                    attempts=attempts,
                    provider_ms=max(0, round(total_provider_s * 1000)),
                )

        raise self._map_final_error(
            last_error_kind,
            deadline_s=deadline_s,
            attempts=attempts,
            provider_ms=max(0, round(total_provider_s * 1000)),
        )
