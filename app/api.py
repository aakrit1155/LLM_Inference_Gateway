import asyncio
import secrets
import time

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST
from pydantic import ValidationError
from redis.exceptions import RedisError

from app.config import Settings
from app.metrics import GatewayMetrics
from app.queue import JobReply
from app.schemas import ChatRequest, ChatResponse, ErrorDetail, ErrorResponse

MAX_BODY_BYTES = 64 * 1024
SERVER_MAX_TIMEOUT_S = 15.0

router = APIRouter()


class _PayloadTooLargeError(Exception):
    """Raised when the incoming request body exceeds MAX_BODY_BYTES."""


class _BodyTimeoutError(Exception):
    """Raised when reading the incoming request body exceeds SERVER_MAX_TIMEOUT_S."""


class ReplyWaiterLimiter:
    """Bounds concurrent handlers waiting on blocking Redis reply pops."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._active = 0

    @property
    def active(self) -> int:
        return self._active

    def try_acquire(self) -> bool:
        if self._active >= self._limit:
            return False
        self._active += 1
        return True

    def release(self) -> None:
        if self._active > 0:
            self._active -= 1


def get_request_id(request: Request) -> str:
    request_id = getattr(request.state, "request_id", None)
    if isinstance(request_id, str) and request_id:
        return request_id
    request_id = f"req_{secrets.token_hex(12)}"
    request.state.request_id = request_id
    return request_id


def make_error_response(
    request: Request,
    status_code: int,
    code: str,
    message: str,
    *,
    extra_headers: dict[str, str] | None = None,
) -> JSONResponse:
    request_id = get_request_id(request)
    body = ErrorResponse(
        request_id=request_id,
        error=ErrorDetail(code=code, message=message),
    ).model_dump()
    headers = {"X-Request-ID": request_id}
    if extra_headers:
        headers.update(extra_headers)
    return JSONResponse(status_code=status_code, content=body, headers=headers)


def _extract_bearer_token(header_value: str | None) -> str | None:
    if not header_value:
        return None
    parts = header_value.split(" ")
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1]:
        return None
    return parts[1]


def _is_json_content_type(header_value: str | None) -> bool:
    if not header_value:
        return False
    media_type = header_value.split(";", maxsplit=1)[0].strip().lower()
    return media_type == "application/json"


async def read_bounded_body(
    request: Request,
    *,
    max_bytes: int,
    timeout_s: float,
) -> bytes:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared_bytes = int(content_length)
        except ValueError:
            declared_bytes = None
        if declared_bytes is not None and declared_bytes > max_bytes:
            raise _PayloadTooLargeError

    chunks: list[bytes] = []
    total_bytes = 0
    try:
        async with asyncio.timeout(timeout_s):
            async for chunk in request.stream():
                if not chunk:
                    continue
                total_bytes += len(chunk)
                if total_bytes > max_bytes:
                    raise _PayloadTooLargeError
                chunks.append(chunk)
    except TimeoutError as exc:
        raise _BodyTimeoutError from exc

    return b"".join(chunks)


def _record_chat_outcome(
    metrics: GatewayMetrics,
    start_ns: int,
    status_code: int,
) -> None:
    duration_s = max(0.0, (time.monotonic_ns() - start_ns) / 1_000_000_000)
    metrics.record_request(status_code, duration_s)


@router.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/health/ready")
async def health_ready(request: Request) -> JSONResponse:
    worker_pool = request.app.state.worker_pool
    queue = request.app.state.queue
    if not worker_pool.accepting or not worker_pool.healthy:
        return JSONResponse(status_code=503, content={"status": "not_ready"})
    if not await queue.ping(timeout_s=1.0):
        return JSONResponse(status_code=503, content={"status": "not_ready"})
    return JSONResponse(status_code=200, content={"status": "ready"})


@router.get("/metrics")
async def metrics_endpoint(request: Request) -> Response:
    metrics: GatewayMetrics = request.app.state.metrics
    queue = request.app.state.queue
    try:
        depth = await queue.queue_depth()
        metrics.set_queue_depth(depth)
    except (RedisError, TimeoutError, OSError):
        pass
    return Response(
        content=metrics.render_prometheus(),
        media_type=CONTENT_TYPE_LATEST,
    )


@router.post("/v1/chat", response_model=ChatResponse)
async def chat(request: Request) -> ChatResponse | JSONResponse:
    start_ns = getattr(request.state, "start_ns", time.monotonic_ns())
    request_id = get_request_id(request)
    settings: Settings = request.app.state.settings
    metrics: GatewayMetrics = request.app.state.metrics

    def fail(
        status_code: int,
        code: str,
        message: str,
        *,
        extra_headers: dict[str, str] | None = None,
    ) -> JSONResponse:
        _record_chat_outcome(metrics, start_ns, status_code)
        return make_error_response(
            request,
            status_code,
            code,
            message,
            extra_headers=extra_headers,
        )

    token = _extract_bearer_token(request.headers.get("authorization"))
    caller = settings.authenticate(token) if token is not None else None
    if caller is None:
        return fail(401, "unauthorized", "Invalid or missing gateway credentials.")

    if not _is_json_content_type(request.headers.get("content-type")):
        return fail(415, "invalid_request", "Content-Type must be application/json.")

    try:
        raw_body = await read_bounded_body(
            request,
            max_bytes=MAX_BODY_BYTES,
            timeout_s=SERVER_MAX_TIMEOUT_S,
        )
    except _PayloadTooLargeError:
        return fail(413, "payload_too_large", "Request body exceeds the 64 KiB limit.")
    except _BodyTimeoutError:
        return fail(504, "deadline_exceeded", "Request body read timed out.")

    try:
        chat_request = ChatRequest.model_validate_json(raw_body)
    except ValidationError:
        # Discard ValidationError details so rejected input and extra keys are never echoed.
        return fail(422, "invalid_request", "Request validation failed.")

    if chat_request.priority == "high" and not caller.allow_high_priority:
        return fail(
            403,
            "priority_forbidden",
            "Caller is not authorized to request high priority.",
        )

    deadline_ns = start_ns + chat_request.timeout_ms * 1_000_000
    remaining_ns = deadline_ns - time.monotonic_ns()
    if remaining_ns <= 0:
        return fail(504, "deadline_exceeded", "Request deadline exceeded.")

    worker_pool = request.app.state.worker_pool
    if not worker_pool.accepting:
        return fail(503, "gateway_busy", "The gateway is shutting down.")

    waiters: ReplyWaiterLimiter = request.app.state.waiters
    if not waiters.try_acquire():
        return fail(503, "gateway_busy", "The gateway is at capacity.")

    queue = request.app.state.queue
    admitted_member: str | None = None
    try:
        remaining_s = (deadline_ns - time.monotonic_ns()) / 1_000_000_000
        if remaining_s <= 0:
            return fail(504, "deadline_exceeded", "Request deadline exceeded.")

        try:
            decision = await queue.admit(
                caller_id=caller.caller_id,
                request_id=request_id,
                priority=chat_request.priority,
                messages=tuple(
                    {"role": message.role, "content": message.content}
                    for message in chat_request.messages
                ),
                enqueued_ns=time.monotonic_ns(),
                deadline_ns=deadline_ns,
                remaining_s=remaining_s,
            )
        except (RedisError, TimeoutError, OSError):
            if time.monotonic_ns() >= deadline_ns:
                return fail(504, "deadline_exceeded", "Request deadline exceeded.")
            return fail(503, "redis_unavailable", "Admission service is unavailable.")

        if decision.status == "rate_limited":
            return fail(
                429,
                "rate_limited",
                "Rate limit exceeded.",
                extra_headers={"Retry-After": str(max(1, decision.retry_after_s))},
            )
        if decision.status == "queue_full":
            return fail(503, "queue_full", "The gateway is at capacity.")

        admitted_member = decision.member
        wait_s = (deadline_ns - time.monotonic_ns()) / 1_000_000_000
        if wait_s <= 0:
            await queue.cleanup_pending(member=admitted_member, request_id=request_id)
            return fail(504, "deadline_exceeded", "Request deadline exceeded.")

        try:
            reply: JobReply | None = await queue.wait_for_reply(
                request_id,
                timeout_s=wait_s,
            )
        except asyncio.CancelledError:
            await queue.cleanup_pending(member=admitted_member, request_id=request_id)
            raise
        except (RedisError, OSError):
            await queue.cleanup_pending(member=admitted_member, request_id=request_id)
            if time.monotonic_ns() >= deadline_ns:
                return fail(504, "deadline_exceeded", "Request deadline exceeded.")
            return fail(503, "redis_unavailable", "Reply transport is unavailable.")

        if reply is None or time.monotonic_ns() >= deadline_ns:
            await queue.cleanup_pending(member=admitted_member, request_id=request_id)
            return fail(504, "deadline_exceeded", "Request deadline exceeded.")
    finally:
        waiters.release()

    if not reply.ok:
        return fail(reply.status_code, reply.error_code, reply.error_message)

    total_ms = max(
        reply.provider_ms,
        (time.monotonic_ns() - start_ns) // 1_000_000,
    )
    _record_chat_outcome(metrics, start_ns, 200)
    return ChatResponse(
        request_id=request_id,
        content=reply.content,
        provider=reply.provider,
        attempts=reply.attempts,
        queue_ms=reply.queue_ms,
        provider_ms=reply.provider_ms,
        total_ms=total_ms,
    )
