import asyncio
import heapq
import itertools
from dataclasses import dataclass, field

from app.admission import AdmissionDecision, encode_priority_score
from app.config import CallerConfig, Settings
from app.queue import JobReply, QueuedJob

TEST_API_KEY = "test-normal-key"
TEST_HIGH_KEY = "test-high-key"


def make_test_settings(**overrides: object) -> Settings:
    defaults: dict[str, object] = {
        "callers": (
            CallerConfig(
                caller_id="normal_caller",
                api_key=TEST_API_KEY,
                allow_high_priority=False,
            ),
            CallerConfig(
                caller_id="high_caller",
                api_key=TEST_HIGH_KEY,
                allow_high_priority=True,
            ),
        ),
        "redis_url": "redis://127.0.0.1:6380/0",
        "redis_key_prefix": "llm_gw:test",
        "worker_count": 1,
        "shutdown_grace_s": 0.5,
    }
    defaults.update(overrides)
    return Settings(**defaults)  # type: ignore[arg-type]


@dataclass
class InMemoryTestQueue:
    """In-memory queue stub for Redis-free unit and HTTP tests only."""

    ping_ok: bool = True
    admit_error: Exception | None = None
    force_status: str | None = None
    force_retry_after: int = 2
    max_pending_jobs: int = 128
    cleaned_members: list[str] = field(default_factory=list)
    _seq: itertools.count[int] = field(default_factory=lambda: itertools.count(1))
    _heap: list[tuple[int, int, str, QueuedJob]] = field(default_factory=list)
    _job_available: asyncio.Condition = field(default_factory=asyncio.Condition)
    _replies: dict[str, asyncio.Queue[JobReply]] = field(default_factory=dict)

    async def ping(self, *, timeout_s: float = 1.0) -> bool:
        del timeout_s
        return self.ping_ok

    async def queue_depth(self) -> int:
        return len(self._heap)

    async def admit(
        self,
        *,
        caller_id: str,
        request_id: str,
        priority: str,
        messages: tuple[dict[str, str], ...],
        enqueued_ns: int,
        deadline_ns: int,
        remaining_s: float,
        now_ms_override: int | None = None,
    ) -> AdmissionDecision:
        del remaining_s, now_ms_override
        if self.admit_error is not None:
            raise self.admit_error
        if self.force_status == "rate_limited":
            return AdmissionDecision("rate_limited", self.force_retry_after, "")
        if self.force_status == "queue_full" or len(self._heap) >= self.max_pending_jobs:
            return AdmissionDecision("queue_full", 0, "")

        seq = next(self._seq)
        member = f"{seq:016d}:{request_id}"
        job = QueuedJob(
            request_id=request_id,
            member=member,
            caller_id=caller_id,
            priority=priority,
            messages=messages,
            enqueued_ns=enqueued_ns,
            deadline_ns=deadline_ns,
        )
        score = encode_priority_score(priority)
        self._replies[request_id] = asyncio.Queue(maxsize=1)
        async with self._job_available:
            heapq.heappush(self._heap, (score, seq, member, job))
            self._job_available.notify()
        return AdmissionDecision("admitted", 0, member)

    async def claim_next_job(self, *, timeout_s: float = 1.0) -> QueuedJob | None:
        async with self._job_available:
            if not self._heap:
                try:
                    await asyncio.wait_for(self._job_available.wait(), timeout=timeout_s)
                except TimeoutError:
                    return None
            if not self._heap:
                return None
            _, _, _, job = heapq.heappop(self._heap)
            return job

    async def publish_reply(self, request_id: str, reply: JobReply) -> None:
        reply_queue = self._replies.setdefault(request_id, asyncio.Queue(maxsize=1))
        await reply_queue.put(reply)

    async def wait_for_reply(
        self, request_id: str, *, timeout_s: float
    ) -> JobReply | None:
        reply_queue = self._replies.setdefault(request_id, asyncio.Queue(maxsize=1))
        try:
            async with asyncio.timeout(timeout_s):
                return await reply_queue.get()
        except TimeoutError:
            return None

    async def cleanup_pending(
        self, *, member: str, request_id: str, timeout_s: float = 0.25
    ) -> None:
        del request_id, timeout_s
        self.cleaned_members.append(member)
        async with self._job_available:
            self._heap = [item for item in self._heap if item[2] != member]
            heapq.heapify(self._heap)

    async def close(self) -> None:
        return None
