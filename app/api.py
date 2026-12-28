import asyncio
import secrets
import time

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from app.providers.base import ChatProvider, ProviderMessage, ProviderRequest
from app.schemas import ChatRequest, ChatResponse, ErrorDetail, ErrorResponse

MAX_BODY_BYTES = 64 * 1024
SERVER_MAX_TIMEOUT_S = 15.0

router = APIRouter()


class _PayloadTooLargeError(Exception):
    """Raised when the incoming request body exceeds MAX_BODY_BYTES."""


class _BodyTimeoutError(Exception):
    """Raised when reading the incoming request body exceeds SERVER_MAX_TIMEOUT_S."""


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
) -> JSONResponse:
    request_id = get_request_id(request)
    body = ErrorResponse(
        request_id=request_id,
        error=ErrorDetail(code=code, message=message),
    ).model_dump()
    return JSONResponse(
        status_code=status_code,
        content=body,
        headers={"X-Request-ID": request_id},
    )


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


@router.post("/v1/chat", response_model=ChatResponse)
async def chat(request: Request) -> ChatResponse | JSONResponse:
    start_ns = getattr(request.state, "start_ns", time.monotonic_ns())
    request_id = get_request_id(request)

    if not _is_json_content_type(request.headers.get("content-type")):
        return make_error_response(
            request,
            415,
            "invalid_request",
            "Content-Type must be application/json.",
        )

    try:
        raw_body = await read_bounded_body(
            request,
            max_bytes=MAX_BODY_BYTES,
            timeout_s=SERVER_MAX_TIMEOUT_S,
        )
    except _PayloadTooLargeError:
        return make_error_response(
            request,
            413,
            "payload_too_large",
            "Request body exceeds the 64 KiB limit.",
        )
    except _BodyTimeoutError:
        return make_error_response(
            request,
            504,
            "deadline_exceeded",
            "Request body read timed out.",
        )

    try:
        chat_request = ChatRequest.model_validate_json(raw_body)
    except ValidationError:
        # Discard ValidationError details so rejected input and extra keys are never echoed.
        return make_error_response(
            request,
            422,
            "invalid_request",
            "Request validation failed.",
        )

    deadline_ns = start_ns + chat_request.timeout_ms * 1_000_000
    remaining_ns = deadline_ns - time.monotonic_ns()
    if remaining_ns <= 0:
        return make_error_response(
            request,
            504,
            "deadline_exceeded",
            "Request deadline exceeded.",
        )

    provider_request = ProviderRequest(
        messages=tuple(
            ProviderMessage(role=message.role, content=message.content)
            for message in chat_request.messages
        )
    )
    provider: ChatProvider = request.app.state.provider
    remaining_s = remaining_ns / 1_000_000_000
    provider_start_ns = time.monotonic_ns()
    try:
        async with asyncio.timeout(remaining_s):
            completion = await provider.complete(
                provider_request,
                timeout_s=remaining_s,
            )
    except TimeoutError:
        code = (
            "deadline_exceeded"
            if time.monotonic_ns() >= deadline_ns
            else "upstream_timeout"
        )
        message = (
            "Request deadline exceeded."
            if code == "deadline_exceeded"
            else "Provider call timed out."
        )
        return make_error_response(request, 504, code, message)

    now_ns = time.monotonic_ns()
    provider_ms = max(0, (now_ns - provider_start_ns) // 1_000_000)
    total_ms = max(provider_ms, (now_ns - start_ns) // 1_000_000)

    return ChatResponse(
        request_id=request_id,
        content=completion.content,
        provider=completion.provider,
        attempts=1,
        queue_ms=0,
        provider_ms=provider_ms,
        total_ms=total_ms,
    )
