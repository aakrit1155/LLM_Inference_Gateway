import secrets
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Protocol

import httpx
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.admission import AdmissionDecision
from app.api import ReplyWaiterLimiter, make_error_response, router
from app.config import Settings
from app.metrics import GatewayMetrics
from app.providers.base import ChatProvider
from app.providers.mock import DeterministicMockProvider
from app.providers.openai_compat import OpenAICompatProvider
from app.queue import JobReply, QueuedJob, RedisQueue
from app.router import ProviderRouter
from app.worker import WorkerPool

_HTTP_ERROR_MAP: dict[int, tuple[str, str]] = {
    404: ("not_found", "Resource not found."),
    405: ("method_not_allowed", "Method not allowed."),
    413: ("payload_too_large", "Request body exceeds the 64 KiB limit."),
    415: ("invalid_request", "Content-Type must be application/json."),
}


class GatewayQueue(Protocol):
    async def ping(self, *, timeout_s: float = 1.0) -> bool: ...

    async def queue_depth(self) -> int: ...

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
    ) -> AdmissionDecision: ...

    async def claim_next_job(self, *, timeout_s: float = 1.0) -> QueuedJob | None: ...

    async def publish_reply(self, request_id: str, reply: JobReply) -> None: ...

    async def wait_for_reply(
        self, request_id: str, *, timeout_s: float
    ) -> JobReply | None: ...

    async def cleanup_pending(
        self, *, member: str, request_id: str, timeout_s: float = 0.25
    ) -> None: ...

    async def close(self) -> None: ...


class _RequestContextMiddleware:
    """Assigns a server-generated request ID and monotonic ingress timestamp."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        state: dict[str, Any] = scope.setdefault("state", {})
        request_id = f"req_{secrets.token_hex(12)}"
        state["request_id"] = request_id
        state["start_ns"] = time.monotonic_ns()
        header_value = request_id.encode("ascii")

        async def send_with_request_id(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = [
                    (name, value)
                    for name, value in message.get("headers", [])
                    if name.lower() != b"x-request-id"
                ]
                headers.append((b"x-request-id", header_value))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_with_request_id)


def create_app(
    *,
    settings: Settings | None = None,
    providers: list[ChatProvider] | None = None,
    queue: GatewayQueue | None = None,
    metrics: GatewayMetrics | None = None,
    router_override: ProviderRouter | None = None,
    start_workers: bool = True,
) -> FastAPI:
    resolved_settings = settings if settings is not None else Settings.from_env()
    resolved_metrics = metrics if metrics is not None else GatewayMetrics()
    owned_http_client: httpx.AsyncClient | None = None
    if providers is not None:
        resolved_providers = providers
    elif resolved_settings.providers:
        resolved_providers = []
        if any(p.kind == "openai_compat" for p in resolved_settings.providers):
            owned_http_client = httpx.AsyncClient(
                timeout=resolved_settings.per_attempt_timeout_s
            )
        for cfg in resolved_settings.providers:
            if cfg.kind == "mock":
                resolved_providers.append(
                    DeterministicMockProvider(
                        name=cfg.name,
                        reply=cfg.reply,
                        delay_s=cfg.delay_ms / 1000.0,
                        failure_rate=cfg.failure_rate,
                        failure_seed=cfg.failure_seed,
                    )
                )
            else:
                assert owned_http_client is not None
                resolved_providers.append(
                    OpenAICompatProvider(
                        name=cfg.name,
                        client=owned_http_client,
                        base_url=cfg.base_url,
                        model=cfg.model,
                        max_tokens=cfg.max_tokens,
                        api_key=cfg.api_key,
                        reasoning_effort=cfg.reasoning_effort,
                    )
                )
    elif resolved_settings.ollama_base_url and resolved_settings.ollama_model:
        owned_http_client = httpx.AsyncClient(
            timeout=resolved_settings.per_attempt_timeout_s
        )
        resolved_providers = [
            OpenAICompatProvider(
                name="ollama",
                client=owned_http_client,
                base_url=resolved_settings.ollama_base_url,
                model=resolved_settings.ollama_model,
                max_tokens=resolved_settings.ollama_max_tokens,
                api_key=resolved_settings.ollama_api_key,
                reasoning_effort=resolved_settings.ollama_reasoning_effort,
            ),
            DeterministicMockProvider(
                name="mock_b",
                reply=resolved_settings.mock_b_reply,
                delay_s=resolved_settings.mock_b_delay_ms / 1000.0,
                failure_rate=resolved_settings.mock_b_failure_rate,
                failure_seed=(
                    None
                    if resolved_settings.mock_failure_seed is None
                    else resolved_settings.mock_failure_seed + 1
                ),
            ),
        ]
    else:
        resolved_providers = [
            DeterministicMockProvider(
                name="mock_a",
                reply=resolved_settings.mock_a_reply,
                delay_s=resolved_settings.mock_a_delay_ms / 1000.0,
                failure_rate=resolved_settings.mock_a_failure_rate,
                failure_seed=resolved_settings.mock_failure_seed,
            ),
            DeterministicMockProvider(
                name="mock_b",
                reply=resolved_settings.mock_b_reply,
                delay_s=resolved_settings.mock_b_delay_ms / 1000.0,
                failure_rate=resolved_settings.mock_b_failure_rate,
                failure_seed=(
                    None
                    if resolved_settings.mock_failure_seed is None
                    else resolved_settings.mock_failure_seed + 1
                ),
            ),
        ]
    resolved_router = (
        router_override
        if router_override is not None
        else ProviderRouter(
            resolved_providers,
            max_attempts=resolved_settings.max_attempts,
            per_attempt_timeout_s=resolved_settings.per_attempt_timeout_s,
            reply_reserve_s=resolved_settings.reply_reserve_s,
            min_retry_budget_s=resolved_settings.min_retry_budget_s,
            retry_jitter_max_s=resolved_settings.retry_jitter_max_s,
            breaker_failure_threshold=resolved_settings.breaker_failure_threshold,
            breaker_cooldown_s=resolved_settings.breaker_cooldown_s,
            metrics=resolved_metrics,
        )
    )
    owns_queue = queue is None
    resolved_queue: GatewayQueue = (
        queue
        if queue is not None
        else RedisQueue(
            redis_url=resolved_settings.redis_url,
            key_prefix=resolved_settings.redis_key_prefix,
            bucket_capacity=resolved_settings.bucket_capacity,
            bucket_refill_per_sec=resolved_settings.bucket_refill_per_sec,
            max_pending_jobs=resolved_settings.max_pending_jobs,
            worker_count=resolved_settings.worker_count,
            max_reply_waiters=resolved_settings.max_reply_waiters,
            queue_ttl_s=resolved_settings.queue_ttl_s,
            reply_ttl_s=resolved_settings.reply_ttl_s,
        )
    )
    worker_pool = WorkerPool(
        queue=resolved_queue,
        router=resolved_router,
        worker_count=resolved_settings.worker_count,
        metrics=resolved_metrics,
        min_claim_budget_ms=resolved_settings.min_claim_budget_ms,
    )
    waiters = ReplyWaiterLimiter(resolved_settings.max_reply_waiters)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        del app
        if start_workers:
            worker_pool.start()
        try:
            yield
        finally:
            await worker_pool.shutdown(grace_s=resolved_settings.shutdown_grace_s)
            if owned_http_client is not None:
                await owned_http_client.aclose()
            if owns_queue:
                await resolved_queue.close()

    app = FastAPI(title="LLM Inference Gateway", lifespan=lifespan)
    app.state.settings = resolved_settings
    app.state.metrics = resolved_metrics
    app.state.queue = resolved_queue
    app.state.router = resolved_router
    app.state.worker_pool = worker_pool
    app.state.waiters = waiters

    app.add_middleware(_RequestContextMiddleware)

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        request: Request,
        exc: RequestValidationError,
    ) -> Any:
        del exc
        return make_error_response(
            request,
            422,
            "invalid_request",
            "Request validation failed.",
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(
        request: Request,
        exc: StarletteHTTPException,
    ) -> Any:
        code, message = _HTTP_ERROR_MAP.get(
            exc.status_code,
            ("request_error", "Request could not be processed."),
        )
        return make_error_response(request, exc.status_code, code, message)

    @app.exception_handler(Exception)
    async def handle_unexpected_exception(
        request: Request,
        exc: Exception,
    ) -> Any:
        del exc
        return make_error_response(
            request,
            500,
            "internal_error",
            "Internal gateway error.",
        )

    app.include_router(router)
    return app
