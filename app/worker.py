import asyncio
import logging
import time
from typing import Protocol

from app.metrics import GatewayMetrics
from app.providers.base import ProviderMessage, ProviderRequest
from app.queue import JobReply, QueuedJob
from app.router import ProviderRouter, RoutingError

logger = logging.getLogger(__name__)


class QueueWorkerBackend(Protocol):
    async def claim_next_job(self, *, timeout_s: float = 1.0) -> QueuedJob | None: ...

    async def publish_reply(self, request_id: str, reply: JobReply) -> None: ...

    async def queue_depth(self) -> int: ...


class WorkerPool:
    """Fixed async worker pool with restart supervision and graceful draining."""

    def __init__(
        self,
        *,
        queue: QueueWorkerBackend,
        router: ProviderRouter,
        worker_count: int = 4,
        metrics: GatewayMetrics | None = None,
        min_claim_budget_ms: int = 300,
        supervise_backoff_base_s: float = 1.0,
        supervise_backoff_max_s: float = 30.0,
    ) -> None:
        if min_claim_budget_ms < 0:
            raise ValueError("min_claim_budget_ms must be >= 0.")
        if supervise_backoff_base_s <= 0 or supervise_backoff_max_s < supervise_backoff_base_s:
            raise ValueError("Invalid supervisor backoff configuration.")
        self._queue = queue
        self._router = router
        self._worker_count = worker_count
        self._metrics = metrics
        self._min_claim_budget_ns = min_claim_budget_ms * 1_000_000
        self._supervise_backoff_base_s = supervise_backoff_base_s
        self._supervise_backoff_max_s = supervise_backoff_max_s
        self._accepting = False
        self._stopping = False
        self._active_jobs = 0
        self._tasks: list[asyncio.Task[None]] = []

    @property
    def active_jobs(self) -> int:
        return self._active_jobs

    @property
    def accepting(self) -> bool:
        return self._accepting and not self._stopping

    @property
    def healthy(self) -> bool:
        if self._stopping or not self._tasks:
            return False
        return any(not task.done() for task in self._tasks)

    def start(self) -> None:
        if self._tasks:
            return
        self._stopping = False
        self._accepting = True
        for worker_id in range(self._worker_count):
            task = asyncio.create_task(
                self._supervise_worker(worker_id),
                name=f"gateway-worker-{worker_id}",
            )
            self._tasks.append(task)

    def begin_shutdown(self) -> None:
        self._accepting = False
        self._stopping = True

    async def shutdown(self, *, grace_s: float = 5.0) -> None:
        self.begin_shutdown()
        if not self._tasks:
            return
        try:
            async with asyncio.timeout(grace_s):
                while self._active_jobs > 0:
                    await asyncio.sleep(0.01)
        except TimeoutError:
            pass
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    async def _supervise_worker(self, worker_id: int) -> None:
        backoff_s = self._supervise_backoff_base_s
        while not self._stopping:
            started_s = time.monotonic()
            try:
                await self._worker_loop()
            except asyncio.CancelledError:
                raise
            except Exception:
                # Never log prompts, payloads, or raw exceptions; restart without replaying.
                if time.monotonic() - started_s >= 5.0:
                    backoff_s = self._supervise_backoff_base_s
                logger.warning(
                    "Worker %s exited unexpectedly; restarting in %.1fs.",
                    worker_id,
                    backoff_s,
                )
                if not self._stopping:
                    await asyncio.sleep(backoff_s)
                    backoff_s = min(self._supervise_backoff_max_s, backoff_s * 2.0)

    async def _worker_loop(self) -> None:
        while not self._stopping:
            job = await self._queue.claim_next_job(timeout_s=1.0)
            if job is None:
                continue
            await self._process_job(job)

    async def _process_job(self, job: QueuedJob) -> None:
        claim_ns = time.monotonic_ns()
        queue_wait_s = max(0.0, (claim_ns - job.enqueued_ns) / 1_000_000_000)
        queue_ms = max(0, (claim_ns - job.enqueued_ns) // 1_000_000)
        if self._metrics is not None:
            self._metrics.observe_queue_wait(job.priority, queue_wait_s)

        if job.deadline_ns - claim_ns < self._min_claim_budget_ns:
            if self._metrics is not None:
                self._metrics.record_expired_job()
            await self._queue.publish_reply(
                job.request_id,
                JobReply(
                    ok=False,
                    status_code=504,
                    queue_ms=queue_ms,
                    error_code="deadline_exceeded",
                    error_message="Request deadline exceeded.",
                ),
            )
            return

        self._active_jobs += 1
        if self._metrics is not None:
            self._metrics.set_active_workers(self._active_jobs)
        try:
            deadline_s = time.monotonic() + (
                (job.deadline_ns - time.monotonic_ns()) / 1_000_000_000
            )
            provider_request = ProviderRequest(
                messages=tuple(
                    ProviderMessage(
                        role=msg["role"],  # type: ignore[arg-type]
                        content=msg["content"],
                    )
                    for msg in job.messages
                )
            )
            result = await self._router.route(provider_request, deadline_s=deadline_s)
            reply = JobReply(
                ok=True,
                status_code=200,
                content=result.completion.content,
                provider=result.completion.provider,
                attempts=result.attempts,
                queue_ms=queue_ms,
                provider_ms=result.provider_ms,
            )
        except RoutingError as exc:
            reply = JobReply(
                ok=False,
                status_code=exc.status_code,
                attempts=exc.attempts,
                queue_ms=queue_ms,
                provider_ms=exc.provider_ms,
                error_code=exc.code,
                error_message=exc.message,
            )
        finally:
            self._active_jobs -= 1
            if self._metrics is not None:
                self._metrics.set_active_workers(self._active_jobs)

        await self._queue.publish_reply(job.request_id, reply)
