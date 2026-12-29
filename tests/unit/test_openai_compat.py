import json

import httpx
import pytest

from app.config import ConfigurationError, Settings
from app.main import create_app
from app.providers.base import (
    ProviderClientError,
    ProviderConnectionError,
    ProviderMalformedResponseError,
    ProviderMessage,
    ProviderRateLimitError,
    ProviderRequest,
    ProviderServerError,
    ProviderTimeoutError,
)
from app.providers.mock import DeterministicMockProvider
from app.providers.openai_compat import OpenAICompatProvider
from app.router import ProviderRouter
from tests.fakes import InMemoryTestQueue, make_test_settings

REQ = ProviderRequest(messages=(ProviderMessage(role="user", content="Reply ok"),))
CANARY = "SECRET_CANARY_UPSTREAM"


@pytest.mark.asyncio
async def test_openai_compat_success_sends_max_tokens_and_omits_empty_auth() -> None:
    captured: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["auth"] = request.headers.get("authorization")
        captured["body"] = json.loads(request.content.decode("utf-8"))
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 1, "bad": "ignore"},
            },
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        provider = OpenAICompatProvider(
            name="ollama",
            client=client,
            base_url="http://127.0.0.1:11434/v1/",
            model="test-model:3b",
            max_tokens=64,
        )
        completion = await provider.complete(REQ, timeout_s=10.0)

    assert captured["url"] == "http://127.0.0.1:11434/v1/chat/completions"
    assert captured["auth"] is None
    assert captured["body"] == {
        "model": "test-model:3b",
        "messages": [{"role": "user", "content": "Reply ok"}],
        "stream": False,
        "max_tokens": 64,
    }
    assert completion.content == "ok"
    assert completion.provider == "ollama"
    assert completion.usage == {"prompt_tokens": 5, "completion_tokens": 1}


@pytest.mark.asyncio
async def test_openai_compat_includes_bearer_token_when_configured() -> None:
    seen_auth: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_auth.append(request.headers.get("authorization"))
        return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = OpenAICompatProvider(
            name="api_provider",
            client=client,
            base_url="https://example.invalid/v1",
            model="test-model",
            api_key=CANARY,
        )
        await provider.complete(REQ, timeout_s=5.0)

    assert seen_auth == [f"Bearer {CANARY}"]


@pytest.mark.asyncio
async def test_openai_compat_sends_reasoning_effort_when_configured() -> None:
    captured_body: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal captured_body
        captured_body = json.loads(request.content.decode("utf-8"))
        return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = OpenAICompatProvider(
            name="ollama",
            client=client,
            base_url="http://127.0.0.1:11434/v1",
            model="test-model:3b",
            reasoning_effort="none",
        )
        completion = await provider.complete(REQ, timeout_s=5.0)

    assert captured_body["reasoning_effort"] == "none"
    assert completion.content == "ok"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status_code", "headers", "body", "expected_exc"),
    [
        (429, {"Retry-After": "3"}, {"error": CANARY}, ProviderRateLimitError),
        (503, {}, {"error": CANARY}, ProviderServerError),
        (400, {}, {"error": CANARY}, ProviderClientError),
        (200, {}, {"choices": [{"message": {"content": "   "}}]}, ProviderMalformedResponseError),
        (200, {}, {"unexpected": CANARY}, ProviderMalformedResponseError),
    ],
)
async def test_openai_compat_error_mapping_and_sanitization(
    status_code: int,
    headers: dict[str, str],
    body: dict[str, object],
    expected_exc: type[Exception],
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(status_code, headers=headers, json=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = OpenAICompatProvider(
            name="ollama",
            client=client,
            base_url="http://127.0.0.1:11434/v1",
            model="test-model:3b",
        )
        with pytest.raises(expected_exc) as exc_info:
            await provider.complete(REQ, timeout_s=5.0)

    assert CANARY not in str(exc_info.value)
    if isinstance(exc_info.value, ProviderRateLimitError):
        assert exc_info.value.retry_after_s == 3.0


@pytest.mark.asyncio
async def test_openai_compat_timeout_and_connection_errors_fall_back_to_mock_b() -> None:
    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout(CANARY, request=request)

    def connect_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(CANARY, request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(timeout_handler)) as c1:
        p_timeout = OpenAICompatProvider(
            name="ollama", client=c1, base_url="http://127.0.0.1:11434/v1", model="m"
        )
        with pytest.raises(ProviderTimeoutError):
            await p_timeout.complete(REQ, timeout_s=1.0)

    async with httpx.AsyncClient(transport=httpx.MockTransport(connect_handler)) as c2:
        p_conn = OpenAICompatProvider(
            name="ollama", client=c2, base_url="http://127.0.0.1:11434/v1", model="m"
        )
        with pytest.raises(ProviderConnectionError):
            await p_conn.complete(REQ, timeout_s=1.0)

        fallback = DeterministicMockProvider(name="mock_b", reply="fallback ok")
        router = ProviderRouter([p_conn, fallback])
        result = await router.route(REQ, deadline_s=1e12)
        assert result.completion.provider == "mock_b"
        assert result.attempts == 2
        assert result.used_fallback is True


def test_ollama_settings_require_both_url_and_model() -> None:
    with pytest.raises(ConfigurationError):
        Settings.from_env(
            {"GATEWAY_API_KEY": "k", "OLLAMA_BASE_URL": "http://127.0.0.1:11434/v1"}
        )
    with pytest.raises(ConfigurationError):
        Settings.from_env({"GATEWAY_API_KEY": "k", "OLLAMA_MODEL": "test-model:3b"})
    with pytest.raises(ConfigurationError):
        Settings.from_env(
            {
                "GATEWAY_API_KEY": "k",
                "OLLAMA_BASE_URL": "ftp://invalid",
                "OLLAMA_MODEL": "test-model:3b",
            }
        )
    with pytest.raises(ConfigurationError):
        Settings.from_env(
            {
                "GATEWAY_API_KEY": "k",
                "OLLAMA_BASE_URL": "http://127.0.0.1:11434/v1",
                "OLLAMA_MODEL": "test-model:3b",
                "OLLAMA_REASONING_EFFORT": "invalid",
            }
        )


@pytest.mark.asyncio
async def test_create_app_wires_ollama_primary_and_closes_http_client() -> None:
    settings = make_test_settings(
        ollama_base_url="http://127.0.0.1:11434/v1",
        ollama_model="test-model:3b",
        ollama_max_tokens=64,
    )
    app = create_app(settings=settings, queue=InMemoryTestQueue())
    assert app.state.router.provider_names == ("ollama", "mock_b")
    async with app.router.lifespan_context(app):
        pass


def test_providers_json_loads_per_model_thinking_and_redacts_secrets() -> None:
    providers_json = json.dumps(
        [
            {
                "name": "ollama",
                "kind": "openai_compat",
                "base_url": "http://host.docker.internal:11434/v1",
                "model": "local-model:3b",
                "max_tokens": 128,
                "reasoning_effort": "none",
            },
            {
                "name": "gemini",
                "kind": "openai_compat",
                "base_url": "https://generativelanguage.googleapis.com/v1beta/openai/",
                "model": "gemini-2.5-flash",
                "max_tokens": 64,
                "reasoning_effort": "minimal",
                "api_key_env": "GEMINI_API_KEY",
            },
        ]
    )
    settings = Settings.from_env(
        {
            "GATEWAY_API_KEY": "gw-key",
            "PROVIDERS_JSON": providers_json,
            "GEMINI_API_KEY": CANARY,
        }
    )
    assert len(settings.providers) == 2
    assert settings.providers[0].reasoning_effort == "none"
    assert settings.providers[0].max_tokens == 128
    assert settings.providers[1].reasoning_effort == "minimal"
    assert settings.providers[1].max_tokens == 64
    assert settings.providers[1].api_key == CANARY
    assert CANARY not in repr(settings)


def test_providers_json_rejects_missing_api_key_env_and_duplicate_names() -> None:
    with pytest.raises(ConfigurationError):
        Settings.from_env(
            {
                "GATEWAY_API_KEY": "gw-key",
                "PROVIDERS_JSON": json.dumps(
                    [
                        {
                            "name": "gemini",
                            "kind": "openai_compat",
                            "base_url": "https://generativelanguage.googleapis.com/v1beta/openai/",
                            "model": "gemini-2.5-flash",
                            "api_key_env": "MISSING_GEMINI_KEY",
                        }
                    ]
                ),
            }
        )
    with pytest.raises(ConfigurationError):
        Settings.from_env(
            {
                "GATEWAY_API_KEY": "gw-key",
                "PROVIDERS_JSON": json.dumps(
                    [
                        {"name": "dup", "kind": "mock"},
                        {"name": "dup", "kind": "mock"},
                    ]
                ),
            }
        )


@pytest.mark.asyncio
async def test_create_app_wires_providers_json_order_and_mocked_failover() -> None:
    settings = Settings.from_env(
        {
            "GATEWAY_API_KEY": "gw-key",
            "PROVIDERS_JSON": json.dumps(
                [
                    {
                        "name": "ollama",
                        "kind": "openai_compat",
                        "base_url": "http://127.0.0.1:11434/v1",
                        "model": "local-model:3b",
                        "max_tokens": 128,
                        "reasoning_effort": "none",
                    },
                    {
                        "name": "gemini",
                        "kind": "openai_compat",
                        "base_url": "https://generativelanguage.googleapis.com/v1beta/openai/",
                        "model": "gemini-2.5-flash",
                        "max_tokens": 64,
                        "reasoning_effort": "minimal",
                        "api_key_env": "GEMINI_API_KEY",
                    },
                ]
            ),
            "GEMINI_API_KEY": "fake-gemini-key",
        }
    )
    app = create_app(settings=settings, queue=InMemoryTestQueue())
    assert app.state.router.provider_names == ("ollama", "gemini")
    async with app.router.lifespan_context(app):
        pass

    # Prove failover from ollama -> gemini deterministically with zero tokens spent.
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "127.0.0.1":
            raise httpx.ConnectError("ollama offline", request=request)
        assert request.headers.get("authorization") == "Bearer fake-gemini-key"
        body = json.loads(request.content.decode("utf-8"))
        assert body["max_tokens"] == 64
        assert body["reasoning_effort"] == "minimal"
        return httpx.Response(
            200, json={"choices": [{"message": {"content": "ok"}}]}
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ollama = OpenAICompatProvider(
            name="ollama",
            client=client,
            base_url="http://127.0.0.1:11434/v1",
            model="local-model:3b",
            max_tokens=128,
            reasoning_effort="none",
        )
        gemini = OpenAICompatProvider(
            name="gemini",
            client=client,
            base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
            model="gemini-2.5-flash",
            max_tokens=64,
            reasoning_effort="minimal",
            api_key="fake-gemini-key",
        )
        router = ProviderRouter([ollama, gemini])
        result = await router.route(REQ, deadline_s=1e12)

    assert result.completion.provider == "gemini"
    assert result.completion.content == "ok"
    assert result.attempts == 2
    assert result.used_fallback is True
