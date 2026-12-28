import json
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from app.api import MAX_BODY_BYTES
from app.main import create_app
from app.providers.base import Completion, ProviderRequest
from app.providers.mock import DeterministicMockProvider
from tests.fakes import InMemoryTestQueue, TEST_API_KEY, make_test_settings

CANARY = "SECRET_CANARY_DO_NOT_ECHO"
AUTH_HEADER = {"Authorization": f"Bearer {TEST_API_KEY}"}


class _FailingProvider:
    name = "mock_a"

    async def complete(
        self, request: ProviderRequest, *, timeout_s: float
    ) -> Completion:
        del request, timeout_s
        raise RuntimeError(CANARY)


def _assert_no_canary(response: httpx.Response) -> None:
    assert CANARY not in response.text
    for value in response.headers.values():
        assert CANARY not in value


def _assert_error_envelope(
    response: httpx.Response, *, status_code: int, code: str
) -> None:
    assert response.status_code == status_code
    request_id = response.headers.get("x-request-id")
    assert request_id
    body = response.json()
    assert set(body.keys()) == {"request_id", "error"}
    assert body["request_id"] == request_id
    assert set(body["error"].keys()) == {"code", "message"}
    assert body["error"]["code"] == code
    assert isinstance(body["error"]["message"], str)
    assert body["error"]["message"]


@pytest.mark.asyncio
async def test_valid_chat_request_calls_mock_once() -> None:
    provider = DeterministicMockProvider(name="mock_a", reply="Check-in begins at 3 PM.")
    app = create_app(
        settings=make_test_settings(),
        providers=[provider],
        queue=InMemoryTestQueue(),
    )
    transport = httpx.ASGITransport(app=app)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat",
                headers={**AUTH_HEADER, "X-Request-ID": "caller-supplied-id"},
                json={
                    "messages": [{"role": "user", "content": "What time is check-in?"}],
                    "priority": "normal",
                    "timeout_ms": 5000,
                },
            )

    assert response.status_code == 200
    request_id = response.headers.get("x-request-id")
    assert request_id
    assert request_id != "caller-supplied-id"

    body = response.json()
    assert set(body.keys()) == {
        "request_id",
        "content",
        "provider",
        "attempts",
        "queue_ms",
        "provider_ms",
        "total_ms",
    }
    assert body["request_id"] == request_id
    assert body["content"] == "Check-in begins at 3 PM."
    assert body["provider"] == "mock_a"
    assert body["attempts"] == 1
    assert body["queue_ms"] >= 0
    assert body["provider_ms"] >= 0
    assert body["total_ms"] >= body["provider_ms"]
    assert provider.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        {"messages": [{"role": "user", "content": "   "}]},
        {"messages": [{"role": "user", "content": ""}]},
        {"messages": [{"role": "developer", "content": CANARY}]},
        {"messages": []},
        {
            "messages": [
                {"role": "user", "content": f"msg {index}"} for index in range(33)
            ]
        },
        {
            "messages": [{"role": "user", "content": "hi"}],
            CANARY: CANARY,
        },
        {
            "messages": [{"role": "user", "content": "hi"}],
            "priority": CANARY,
        },
        {"messages": [{"role": "user", "content": "hi"}], "timeout_ms": 99},
        {"messages": [{"role": "user", "content": "hi"}], "timeout_ms": 15001},
        {"messages": [{"role": "user", "content": "hi"}], "timeout_ms": "500"},
        {"messages": [{"role": "user", "content": "hi"}], "timeout_ms": True},
        {"messages": [{"role": "user", "content": "hi"}], "timeout_ms": 100.5},
        {"messages": [{"role": "user", "content": 123}]},
    ],
)
async def test_invalid_json_payloads_never_reach_mock_or_echo_input(
    payload: dict[str, Any],
) -> None:
    provider = DeterministicMockProvider()
    app = create_app(
        settings=make_test_settings(),
        providers=[provider],
        queue=InMemoryTestQueue(),
    )
    transport = httpx.ASGITransport(app=app)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            response = await client.post("/v1/chat", headers=AUTH_HEADER, json=payload)

    _assert_error_envelope(response, status_code=422, code="invalid_request")
    _assert_no_canary(response)
    assert provider.call_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw_body",
    [
        f'{{"messages": [{CANARY}'.encode("utf-8"),
        b"\xff\xfe" + CANARY.encode("utf-8"),
        b"",
    ],
)
async def test_malformed_or_non_utf8_bodies_never_reach_mock_or_echo_input(
    raw_body: bytes,
) -> None:
    provider = DeterministicMockProvider()
    app = create_app(
        settings=make_test_settings(),
        providers=[provider],
        queue=InMemoryTestQueue(),
    )
    transport = httpx.ASGITransport(app=app)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat",
                content=raw_body,
                headers={
                    **AUTH_HEADER,
                    "Content-Type": "application/json; charset=utf-8",
                },
            )

    _assert_error_envelope(response, status_code=422, code="invalid_request")
    _assert_no_canary(response)
    assert provider.call_count == 0


@pytest.mark.asyncio
async def test_wrong_content_type_rejected_without_calling_mock() -> None:
    provider = DeterministicMockProvider()
    app = create_app(
        settings=make_test_settings(),
        providers=[provider],
        queue=InMemoryTestQueue(),
    )
    transport = httpx.ASGITransport(app=app)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat",
                content=CANARY.encode("utf-8"),
                headers={**AUTH_HEADER, "Content-Type": "text/plain"},
            )

    _assert_error_envelope(response, status_code=415, code="invalid_request")
    _assert_no_canary(response)
    assert provider.call_count == 0


@pytest.mark.asyncio
async def test_oversized_body_with_content_length_rejected_without_calling_mock() -> None:
    provider = DeterministicMockProvider()
    app = create_app(
        settings=make_test_settings(),
        providers=[provider],
        queue=InMemoryTestQueue(),
    )
    transport = httpx.ASGITransport(app=app)
    big_content = CANARY + ("a" * (MAX_BODY_BYTES + 1))
    raw_body = json.dumps(
        {"messages": [{"role": "user", "content": big_content}]}
    ).encode("utf-8")

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat",
                content=raw_body,
                headers={**AUTH_HEADER, "Content-Type": "application/json"},
            )

    _assert_error_envelope(response, status_code=413, code="payload_too_large")
    _assert_no_canary(response)
    assert provider.call_count == 0


@pytest.mark.asyncio
async def test_oversized_chunked_body_rejected_without_calling_mock() -> None:
    provider = DeterministicMockProvider()
    app = create_app(
        settings=make_test_settings(),
        providers=[provider],
        queue=InMemoryTestQueue(),
    )
    transport = httpx.ASGITransport(app=app)

    async def stream_body() -> AsyncIterator[bytes]:
        yield (b'{"messages":[{"role":"user","content":"' + CANARY.encode("utf-8"))
        chunk = b"x" * 16_384
        for _ in range(5):
            yield chunk
        yield b'"}]}'

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat",
                content=stream_body(),
                headers={**AUTH_HEADER, "Content-Type": "application/json"},
            )

    _assert_error_envelope(response, status_code=413, code="payload_too_large")
    _assert_no_canary(response)
    assert provider.call_count == 0


@pytest.mark.asyncio
async def test_provider_exception_is_sanitized() -> None:
    app = create_app(
        settings=make_test_settings(max_attempts=1),
        providers=[_FailingProvider()],
        queue=InMemoryTestQueue(),
    )
    transport = httpx.ASGITransport(app=app)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat",
                headers=AUTH_HEADER,
                json={"messages": [{"role": "user", "content": "hi"}]},
            )

    _assert_error_envelope(response, status_code=503, code="providers_unavailable")
    _assert_no_canary(response)
