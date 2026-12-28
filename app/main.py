import secrets
import time
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api import make_error_response, router
from app.providers.base import ChatProvider
from app.providers.mock import DeterministicMockProvider

_HTTP_ERROR_MAP: dict[int, tuple[str, str]] = {
    404: ("not_found", "Resource not found."),
    405: ("method_not_allowed", "Method not allowed."),
    413: ("payload_too_large", "Request body exceeds the 64 KiB limit."),
    415: ("invalid_request", "Content-Type must be application/json."),
}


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


def create_app(provider: ChatProvider | None = None) -> FastAPI:
    app = FastAPI(title="LLM Inference Gateway")
    app.state.provider = (
        provider if provider is not None else DeterministicMockProvider()
    )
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
