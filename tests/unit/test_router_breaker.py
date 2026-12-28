import asyncio
import random

import pytest

from app.breaker import BreakerState, CircuitBreaker
from app.providers.base import (
    Completion,
    ProviderClientError,
    ProviderMalformedResponseError,
    ProviderRateLimitError,
    ProviderRequest,
    ProviderMessage,
    ProviderServerError,
    ProviderTimeoutError,
)
from app.providers.mock import DeterministicMockProvider
from app.router import ProviderRouter, RoutingError

REQ = ProviderRequest(messages=(ProviderMessage(role="user", content="hello"),))


class FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.mark.asyncio
async def test_primary_outage_falls_back_within_budget() -> None:
    clock = FakeClock()
    primary = DeterministicMockProvider(
        name="mock_a", outcomes=[ProviderServerError("500")]
    )
    fallback = DeterministicMockProvider(
        name="mock_b", reply="Recovered via mock_b."
    )
    router = ProviderRouter([primary, fallback], clock=clock)

    result = await router.route(REQ, deadline_s=clock.now + 5.0)
    assert result.completion.provider == "mock_b"
    assert result.completion.content == "Recovered via mock_b."
    assert result.attempts == 2
    assert result.used_fallback is True
    assert primary.call_count == 1
    assert fallback.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        ProviderClientError("bad input"),
        ProviderMalformedResponseError("bad json"),
        Completion(content="   ", provider="mock_a"),
    ],
)
async def test_permanent_or_malformed_error_is_attempted_once(
    error: Exception | Completion,
) -> None:
    clock = FakeClock()
    primary = DeterministicMockProvider(name="mock_a", outcomes=[error])
    fallback = DeterministicMockProvider(name="mock_b")
    router = ProviderRouter([primary, fallback], clock=clock)

    with pytest.raises(RoutingError) as exc_info:
        await router.route(REQ, deadline_s=clock.now + 5.0)

    assert exc_info.value.status_code == 502
    assert exc_info.value.code == "upstream_error"
    assert exc_info.value.attempts == 1
    assert primary.call_count == 1
    assert fallback.call_count == 0


@pytest.mark.asyncio
async def test_same_adapter_retry_uses_jitter_and_respects_retry_after() -> None:
    clock = FakeClock()
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        clock.advance(delay)

    primary = DeterministicMockProvider(
        name="mock_a",
        outcomes=[
            ProviderRateLimitError("429", retry_after_s=0.5),
            Completion(content="ok", provider="mock_a"),
        ],
    )
    router = ProviderRouter(
        [primary],
        clock=clock,
        sleeper=fake_sleep,
        rng=random.Random(0),
    )

    result = await router.route(REQ, deadline_s=clock.now + 5.0)
    assert result.attempts == 2
    assert sleeps == [0.5]
    assert router.breaker_state("mock_a") is BreakerState.CLOSED


@pytest.mark.asyncio
async def test_same_adapter_retry_stops_when_retry_after_exceeds_budget() -> None:
    clock = FakeClock()
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    primary = DeterministicMockProvider(
        name="mock_a",
        outcomes=[ProviderRateLimitError("429", retry_after_s=3.0)],
    )
    router = ProviderRouter([primary], clock=clock, sleeper=fake_sleep)

    with pytest.raises(RoutingError) as exc_info:
        await router.route(REQ, deadline_s=clock.now + 1.0)

    assert exc_info.value.attempts == 1
    assert sleeps == []


@pytest.mark.asyncio
async def test_breaker_opens_after_five_failures_and_ignores_429_and_partial_timeouts() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(failure_threshold=5, cooldown_s=30.0, clock=clock)

    for _ in range(4):
        gen = await breaker.try_acquire(full_cap_available=True)
        assert gen is not None
        await breaker.record_failure(gen, counts_toward_breaker=True)
        assert breaker.state is BreakerState.CLOSED

    # Non-counting failures (e.g. 429 or partial-budget timeout) leave breaker closed.
    gen = await breaker.try_acquire(full_cap_available=False)
    assert gen is not None
    await breaker.record_failure(gen, counts_toward_breaker=False)
    assert breaker.state is BreakerState.CLOSED

    # Fifth qualifying failure opens the breaker for 30s.
    gen = await breaker.try_acquire(full_cap_available=True)
    assert gen is not None
    await breaker.record_failure(gen, counts_toward_breaker=True)
    assert breaker.state is BreakerState.OPEN
    assert await breaker.try_acquire(full_cap_available=True) is None

    # After cooldown, a partial cap must NOT start a half-open probe.
    clock.advance(30.0)
    assert await breaker.try_acquire(full_cap_available=False) is None
    assert breaker.state is BreakerState.OPEN


@pytest.mark.asyncio
async def test_concurrent_half_open_probe_allows_only_one_caller() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(failure_threshold=1, cooldown_s=30.0, clock=clock)
    gen0 = await breaker.try_acquire(full_cap_available=True)
    assert gen0 is not None
    await breaker.record_failure(gen0, counts_toward_breaker=True)
    assert breaker.state is BreakerState.OPEN

    clock.advance(30.0)
    barrier = asyncio.Barrier(5)

    async def attempt() -> int | None:
        await barrier.wait()
        return await breaker.try_acquire(full_cap_available=True)

    results = await asyncio.gather(*(attempt() for _ in range(5)))
    acquired = [value for value in results if value is not None]
    assert len(acquired) == 1
    assert breaker.state is BreakerState.HALF_OPEN

    # Cancelled probe reopens breaker for another cooldown.
    await breaker.record_probe_cancelled(acquired[0])
    assert breaker.state is BreakerState.OPEN

    # Stale completion from an older generation is ignored.
    await breaker.record_success(gen0)
    assert breaker.state is BreakerState.OPEN


@pytest.mark.asyncio
async def test_partial_budget_timeout_does_not_open_breaker() -> None:
    clock = FakeClock()
    primary = DeterministicMockProvider(
        name="mock_a",
        outcomes=[ProviderTimeoutError("timeout"), ProviderTimeoutError("timeout")],
    )
    router = ProviderRouter(
        [primary],
        per_attempt_timeout_s=2.0,
        breaker_failure_threshold=1,
        clock=clock,
    )

    with pytest.raises(RoutingError) as exc_info:
        await router.route(REQ, deadline_s=clock.now + 0.5)

    assert exc_info.value.status_code == 504
    assert exc_info.value.code == "upstream_timeout"
    assert router.breaker_state("mock_a") is BreakerState.CLOSED
