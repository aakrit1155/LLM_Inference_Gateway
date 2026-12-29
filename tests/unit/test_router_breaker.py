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


@pytest.mark.asyncio
async def test_fallback_metric_counts_direct_backup_when_primary_breaker_open() -> None:
    from app.metrics import GatewayMetrics

    clock = FakeClock()
    metrics = GatewayMetrics()
    primary = DeterministicMockProvider(
        name="mock_a",
        outcomes=[ProviderServerError("down")],
    )
    fallback = DeterministicMockProvider(name="mock_b", reply="backup ok")
    router = ProviderRouter(
        [primary, fallback],
        breaker_failure_threshold=1,
        clock=clock,
        metrics=metrics,
    )

    # First call fails on primary and falls back to mock_b (opens mock_a breaker).
    first = await router.route(REQ, deadline_s=clock.now + 5.0)
    assert first.completion.provider == "mock_b"
    assert first.attempts == 2
    assert router.breaker_state("mock_a") is BreakerState.OPEN

    # Next 5 calls go straight to mock_b on attempt 1 and must still count as fallbacks.
    for _ in range(5):
        res = await router.route(REQ, deadline_s=clock.now + 5.0)
        assert res.completion.provider == "mock_b"
        assert res.attempts == 1
        assert res.used_fallback is True

    assert "gateway_fallbacks_total 6.0" in metrics.render_prometheus().decode()


@pytest.mark.asyncio
async def test_mock_provider_seeded_failure_rate_is_reproducible() -> None:
    from app.config import ConfigurationError, Settings

    p1 = DeterministicMockProvider(name="mock_a", failure_rate=0.3, failure_seed=42)
    p2 = DeterministicMockProvider(name="mock_a", failure_rate=0.3, failure_seed=42)

    async def run_seq(provider: DeterministicMockProvider) -> list[bool]:
        results: list[bool] = []
        for _ in range(100):
            try:
                await provider.complete(REQ, timeout_s=1.0)
                results.append(True)
            except ProviderServerError:
                results.append(False)
        return results

    seq1 = await run_seq(p1)
    seq2 = await run_seq(p2)
    assert seq1 == seq2
    failures = seq1.count(False)
    assert 15 <= failures <= 45

    with pytest.raises(ValueError):
        DeterministicMockProvider(failure_rate=1.5)
    with pytest.raises(ConfigurationError):
        Settings.from_env({"GATEWAY_API_KEY": "k", "MOCK_A_FAILURE_RATE": "1.2"})
    with pytest.raises(ConfigurationError):
        Settings.from_env({"GATEWAY_API_KEY": "k", "MIN_CLAIM_BUDGET_MS": "-1"})
