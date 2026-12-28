import asyncio
import os
import secrets
import time

import httpx
import pytest
import pytest_asyncio
from redis.exceptions import ResponseError

from app.main import create_app
from app.providers.mock import DeterministicMockProvider
from app.queue import JobReply, RedisQueue
from tests.fakes import TEST_API_KEY, make_test_settings

TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "")

pytestmark = pytest.mark.skipif(
    not TEST_REDIS_URL,
    reason="TEST_REDIS_URL not set; skipping isolated Redis integration tests.",
)


@pytest_asyncio.fixture
async def redis_queue() -> RedisQueue:
    prefix = f"llm_gw_test:{secrets.token_hex(6)}"
    queue = RedisQueue(
        redis_url=TEST_REDIS_URL,
        key_prefix=prefix,
        bucket_capacity=10,
        bucket_refill_per_sec=2.0,
        max_pending_jobs=128,
        worker_count=2,
        max_reply_waiters=16,
        queue_ttl_s=60,
        reply_ttl_s=30,
    )
    created_keys: list[str] = [queue.queue_key, queue.seq_key]
    try:
        yield queue
    finally:
        # Delete only keys created by this test run; never FLUSHDB/FLUSHALL.
        keys = await queue._cmd_client.keys(f"{prefix}:*")  # noqa: SLF001
        if keys:
            await queue.delete_keys(list(keys))
        elif created_keys:
            await queue.delete_keys(created_keys)
        await queue.close()


@pytest.mark.asyncio
async def test_concurrent_quota_admits_exactly_ten_with_frozen_clock(
    redis_queue: RedisQueue,
) -> None:
    frozen_ms = 1_700_000_000_000
    now_ns = time.monotonic_ns()

    async def admit_one(index: int, caller_id: str) -> str:
        decision = await redis_queue.admit(
            caller_id=caller_id,
            request_id=f"req_{caller_id}_{index}",
            priority="normal",
            messages=({"role": "user", "content": "hi"},),
            enqueued_ns=now_ns,
            deadline_ns=now_ns + 5_000_000_000,
            remaining_s=5.0,
            now_ms_override=frozen_ms,
        )
        return decision.status

    results = await asyncio.gather(
        *(admit_one(i, "caller_one") for i in range(100))
    )
    assert results.count("admitted") == 10
    assert results.count("rate_limited") == 90

    other = await admit_one(0, "caller_two")
    assert other == "admitted"


@pytest.mark.asyncio
async def test_full_queue_rejects_without_debiting_token() -> None:
    prefix = f"llm_gw_test:{secrets.token_hex(6)}"
    queue = RedisQueue(
        redis_url=TEST_REDIS_URL,
        key_prefix=prefix,
        bucket_capacity=10,
        bucket_refill_per_sec=2.0,
        max_pending_jobs=1,
        worker_count=1,
        max_reply_waiters=4,
        queue_ttl_s=60,
        reply_ttl_s=30,
    )
    try:
        frozen_ms = 1_700_000_000_000
        now_ns = time.monotonic_ns()
        first = await queue.admit(
            caller_id="c1",
            request_id="req_1",
            priority="normal",
            messages=({"role": "user", "content": "first"},),
            enqueued_ns=now_ns,
            deadline_ns=now_ns + 5_000_000_000,
            remaining_s=5.0,
            now_ms_override=frozen_ms,
        )
        second = await queue.admit(
            caller_id="c2",
            request_id="req_2",
            priority="normal",
            messages=({"role": "user", "content": "second"},),
            enqueued_ns=now_ns,
            deadline_ns=now_ns + 5_000_000_000,
            remaining_s=5.0,
            now_ms_override=frozen_ms,
        )
        assert first.status == "admitted"
        assert second.status == "queue_full"
        # Caller c2 must still have full capacity (bucket key untouched).
        stored = await queue._cmd_client.exists(queue.bucket_key("c2"))  # noqa: SLF001
        assert stored == 0
    finally:
        keys = await queue._cmd_client.keys(f"{prefix}:*")  # noqa: SLF001
        if keys:
            await queue.delete_keys(list(keys))
        await queue.close()


@pytest.mark.asyncio
async def test_priority_and_fifo_order_in_real_redis(redis_queue: RedisQueue) -> None:
    frozen_ms = 1_700_000_000_000
    now_ns = time.monotonic_ns()
    for req_id, priority in [
        ("n1", "normal"),
        ("l1", "low"),
        ("n2", "normal"),
        ("h1", "high"),
        ("h2", "high"),
    ]:
        decision = await redis_queue.admit(
            caller_id=f"c_{req_id}",
            request_id=req_id,
            priority=priority,
            messages=({"role": "user", "content": req_id},),
            enqueued_ns=now_ns,
            deadline_ns=now_ns + 5_000_000_000,
            remaining_s=5.0,
            now_ms_override=frozen_ms,
        )
        assert decision.status == "admitted"

    claimed: list[str] = []
    for _ in range(5):
        job = await redis_queue.claim_next_job(timeout_s=1.0)
        assert job is not None
        claimed.append(job.request_id)

    assert claimed == ["h1", "h2", "n1", "n2", "l1"]


@pytest.mark.asyncio
async def test_reply_publish_sets_ttl_and_wrong_key_type_rejected(
    redis_queue: RedisQueue,
) -> None:
    await redis_queue.publish_reply(
        "req_reply",
        JobReply(ok=True, status_code=200, content="ok", provider="mock_a", attempts=1),
    )
    ttl = await redis_queue._cmd_client.ttl(redis_queue.reply_key("req_reply"))  # noqa: SLF001
    assert ttl > 0
    reply = await redis_queue.wait_for_reply("req_reply", timeout_s=1.0)
    assert reply is not None and reply.content == "ok"

    await redis_queue._cmd_client.set(redis_queue.bucket_key("bad_type"), "oops")  # noqa: SLF001
    now_ns = time.monotonic_ns()
    with pytest.raises(ResponseError):
        await redis_queue.admit(
            caller_id="bad_type",
            request_id="req_bad",
            priority="normal",
            messages=({"role": "user", "content": "hi"},),
            enqueued_ns=now_ns,
            deadline_ns=now_ns + 5_000_000_000,
            remaining_s=5.0,
        )


@pytest.mark.asyncio
async def test_end_to_end_http_chat_over_real_redis(redis_queue: RedisQueue) -> None:
    settings = make_test_settings(redis_url=TEST_REDIS_URL, worker_count=2)
    provider = DeterministicMockProvider(name="mock_a", reply="Redis round-trip ok.")
    app = create_app(settings=settings, providers=[provider], queue=redis_queue)
    transport = httpx.ASGITransport(app=app)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            ready = await client.get("/health/ready")
            resp = await client.post(
                "/v1/chat",
                headers={"Authorization": f"Bearer {TEST_API_KEY}"},
                json={"messages": [{"role": "user", "content": "ping"}]},
            )

    assert ready.status_code == 200
    assert resp.status_code == 200
    assert resp.json()["content"] == "Redis round-trip ok."
    assert provider.call_count == 1
