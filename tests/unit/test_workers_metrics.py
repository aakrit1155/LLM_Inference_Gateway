import asyncio
import time

import httpx
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from app.main import create_app
from app.metrics import GatewayMetrics
from app.providers.base import Completion, ProviderRequest
from app.providers.mock import DeterministicMockProvider
from app.router import ProviderRouter
from app.worker import WorkerPool
from tests.fakes import InMemoryTestQueue, TEST_API_KEY, TEST_HIGH_KEY, make_test_settings


class _BlockingProvider:
    def __init__(self, name: str = "mock_a") -> None:
        self.name = name
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.seen_texts: list[str] = []

    async def complete(
        self, request: ProviderRequest, *, timeout_s: float
    ) -> Completion:
        del timeout_s
        text = request.messages[0].content
        self.seen_texts.append(text)
        if text == "blocker":
            self.started.set()
            await self.release.wait()
        return Completion(content=f"echo:{text}", provider=self.name)


@pytest.mark.asyncio
async def test_busy_worker_runs_high_priority_ahead_of_normal_and_preserves_fifo() -> None:
    queue = InMemoryTestQueue()
    provider = _BlockingProvider()
    metrics = GatewayMetrics()
    router = ProviderRouter([provider], metrics=metrics)
    pool = WorkerPool(queue=queue, router=router, worker_count=1, metrics=metrics)
    pool.start()

    try:
        now_ns = time.monotonic_ns()
        deadline_ns = now_ns + 5_000_000_000
        await queue.admit(
            caller_id="c1",
            request_id="req_blocker",
            priority="normal",
            messages=({"role": "user", "content": "blocker"},),
            enqueued_ns=now_ns,
            deadline_ns=deadline_ns,
            remaining_s=5.0,
        )
        await provider.started.wait()

        for req_id, priority, text in [
            ("req_n1", "normal", "normal-1"),
            ("req_n2", "normal", "normal-2"),
            ("req_h1", "high", "high-1"),
        ]:
            await queue.admit(
                caller_id="c1",
                request_id=req_id,
                priority=priority,
                messages=({"role": "user", "content": text},),
                enqueued_ns=now_ns,
                deadline_ns=deadline_ns,
                remaining_s=5.0,
            )

        provider.release.set()
        for req_id in ("req_blocker", "req_n1", "req_n2", "req_h1"):
            reply = await queue.wait_for_reply(req_id, timeout_s=2.0)
            assert reply is not None and reply.ok

        assert provider.seen_texts == ["blocker", "high-1", "normal-1", "normal-2"]
    finally:
        await pool.shutdown(grace_s=1.0)


@pytest.mark.asyncio
async def test_expired_queued_job_never_starts_inference() -> None:
    queue = InMemoryTestQueue()
    provider = DeterministicMockProvider()
    metrics = GatewayMetrics()
    router = ProviderRouter([provider], metrics=metrics)
    pool = WorkerPool(queue=queue, router=router, worker_count=1, metrics=metrics)

    past_ns = time.monotonic_ns() - 1_000_000_000
    await queue.admit(
        caller_id="c1",
        request_id="req_expired",
        priority="normal",
        messages=({"role": "user", "content": "stale"},),
        enqueued_ns=past_ns - 100_000_000,
        deadline_ns=past_ns,
        remaining_s=1.0,
    )
    pool.start()
    try:
        reply = await queue.wait_for_reply("req_expired", timeout_s=2.0)
        assert reply is not None
        assert reply.ok is False
        assert reply.status_code == 504
        assert reply.error_code == "deadline_exceeded"
        assert provider.call_count == 0
    finally:
        await pool.shutdown(grace_s=1.0)


@pytest.mark.asyncio
async def test_redis_unavailable_fails_closed_with_503() -> None:
    queue = InMemoryTestQueue(admit_error=RedisConnectionError("down"), ping_ok=False)
    provider = DeterministicMockProvider()
    app = create_app(settings=make_test_settings(), providers=[provider], queue=queue)
    transport = httpx.ASGITransport(app=app)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            ready = await client.get("/health/ready")
            live = await client.get("/health/live")
            chat = await client.post(
                "/v1/chat",
                headers={"Authorization": f"Bearer {TEST_API_KEY}"},
                json={"messages": [{"role": "user", "content": "hello"}]},
            )

    assert live.status_code == 200
    assert ready.status_code == 503
    assert chat.status_code == 503
    assert chat.json()["error"]["code"] == "redis_unavailable"
    assert provider.call_count == 0


@pytest.mark.asyncio
async def test_reply_waiter_limit_rejects_excess_with_gateway_busy() -> None:
    queue = InMemoryTestQueue()
    provider = DeterministicMockProvider()
    app = create_app(
        settings=make_test_settings(max_reply_waiters=1),
        providers=[provider],
        queue=queue,
    )
    transport = httpx.ASGITransport(app=app)

    async with app.router.lifespan_context(app):
        assert app.state.waiters.try_acquire() is True
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat",
                headers={"Authorization": f"Bearer {TEST_HIGH_KEY}"},
                json={"messages": [{"role": "user", "content": "hi"}]},
            )
        app.state.waiters.release()

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "gateway_busy"
    assert provider.call_count == 0


@pytest.mark.asyncio
async def test_metrics_expose_required_series_and_exclude_health_probes() -> None:
    queue = InMemoryTestQueue()
    provider = DeterministicMockProvider(name="mock_a")
    app = create_app(
        settings=make_test_settings(),
        providers=[provider],
        queue=queue,
    )
    transport = httpx.ASGITransport(app=app)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            await client.get("/health/live")
            await client.get("/health/ready")
            await client.post(
                "/v1/chat",
                headers={"Authorization": f"Bearer {TEST_API_KEY}"},
                json={"messages": [{"role": "user", "content": "hello"}]},
            )
            metrics_resp = await client.get("/metrics")

    assert metrics_resp.status_code == 200
    text = metrics_resp.text
    for metric_name in [
        "gateway_requests_total",
        "gateway_request_duration_seconds_bucket",
        "gateway_queue_depth",
        "gateway_active_workers",
        "gateway_provider_attempts_total",
        "gateway_breaker_state",
    ]:
        assert metric_name in text
    assert 'gateway_requests_total{status_class="2xx"} 1.0' in text
    assert "hello" not in text
    assert TEST_API_KEY not in text


@pytest.mark.asyncio
async def test_claim_next_job_does_not_cancel_bzpopmin_before_redis_timeout() -> None:
    import json
    from app.queue import RedisQueue

    queue = RedisQueue(
        redis_url="redis://127.0.0.1:6380/0",
        key_prefix="llm_gw:unit",
        bucket_capacity=10,
        bucket_refill_per_sec=2.0,
        max_pending_jobs=10,
        worker_count=1,
        max_reply_waiters=4,
        queue_ttl_s=60,
        reply_ttl_s=30,
    )
    recorded_timeout: list[int] = []

    class _SlowPopClient:
        async def bzpopmin(self, key: str, timeout: int) -> tuple[str, str, float]:
            recorded_timeout.append(timeout)
            # Exceed 0.5s but finish before the 1s Redis timeout to prove no premature cancel.
            await asyncio.sleep(0.6)
            return (key, "0000000000000001:req_late", 1.0)

    class _PayloadClient:
        async def getdel(self, key: str) -> str:
            del key
            return json.dumps(
                {
                    "request_id": "req_late",
                    "caller_id": "c1",
                    "priority": "normal",
                    "messages": [{"role": "user", "content": "hi"}],
                    "enqueued_ns": 1,
                    "deadline_ns": 2,
                }
            )

    orig_worker_pop = queue._worker_pop_client  # noqa: SLF001
    orig_cmd_client = queue._cmd_client  # noqa: SLF001
    orig_reply_pop = queue._reply_pop_client  # noqa: SLF001
    try:
        queue._worker_pop_client = _SlowPopClient()  # type: ignore[assignment]  # noqa: SLF001
        queue._cmd_client = _PayloadClient()  # type: ignore[assignment]  # noqa: SLF001
        job = await queue.claim_next_job(timeout_s=1.0)
        assert job is not None
        assert job.request_id == "req_late"
        assert recorded_timeout == [1]
    finally:
        await asyncio.gather(
            orig_cmd_client.aclose(),
            queue._cmd_pool.aclose(),  # noqa: SLF001
            orig_worker_pop.aclose(),
            orig_reply_pop.aclose(),
            return_exceptions=True,
        )


@pytest.mark.asyncio
async def test_worker_skips_job_below_min_claim_budget() -> None:
    queue = InMemoryTestQueue()
    provider = DeterministicMockProvider()
    metrics = GatewayMetrics()
    router = ProviderRouter([provider], metrics=metrics)
    pool = WorkerPool(
        queue=queue,
        router=router,
        worker_count=1,
        metrics=metrics,
        min_claim_budget_ms=300,
    )

    now_ns = time.monotonic_ns()
    # 200 ms remaining is below the 300 ms minimum claim budget.
    await queue.admit(
        caller_id="c1",
        request_id="req_low_budget",
        priority="normal",
        messages=({"role": "user", "content": "too late"},),
        enqueued_ns=now_ns,
        deadline_ns=now_ns + 200_000_000,
        remaining_s=1.0,
    )
    pool.start()
    try:
        reply = await queue.wait_for_reply("req_low_budget", timeout_s=2.0)
        assert reply is not None
        assert reply.ok is False
        assert reply.status_code == 504
        assert reply.error_code == "deadline_exceeded"
        assert provider.call_count == 0
        assert "gateway_expired_jobs_total 1.0" in metrics.render_prometheus().decode()
    finally:
        await pool.shutdown(grace_s=1.0)


@pytest.mark.asyncio
async def test_supervisor_backs_off_exponentially_on_repeated_worker_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _CrashingQueue(InMemoryTestQueue):
        def __init__(self) -> None:
            super().__init__()
            self.claim_calls = 0

        async def claim_next_job(self, *, timeout_s: float = 1.0):  # type: ignore[override]
            del timeout_s
            self.claim_calls += 1
            if self.claim_calls <= 3:
                raise RuntimeError("redis down")
            pool.begin_shutdown()
            return None

    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr("app.worker.asyncio.sleep", fake_sleep)
    queue = _CrashingQueue()
    pool = WorkerPool(
        queue=queue,
        router=ProviderRouter([DeterministicMockProvider()]),
        worker_count=1,
    )
    await pool._supervise_worker(0)  # noqa: SLF001
    assert sleeps == [1.0, 2.0, 4.0]
