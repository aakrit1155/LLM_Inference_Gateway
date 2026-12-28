import json

import httpx
import pytest

from app.config import ConfigurationError, Settings
from app.main import create_app
from app.providers.mock import DeterministicMockProvider
from tests.fakes import InMemoryTestQueue, TEST_API_KEY, TEST_HIGH_KEY, make_test_settings


def test_settings_from_env_single_key_and_repr_redacts_secrets() -> None:
    settings = Settings.from_env(
        {
            "GATEWAY_API_KEY": "super-secret-value",
            "REDIS_URL": "redis://secret-pass@127.0.0.1:6379/0",
        }
    )
    assert settings.authenticate("super-secret-value") is not None
    assert settings.authenticate("wrong") is None
    rendered = repr(settings)
    assert "super-secret-value" not in rendered
    assert "secret-pass" not in rendered


def test_settings_from_env_multi_caller_json() -> None:
    settings = Settings.from_env(
        {
            "GATEWAY_API_KEYS": json.dumps(
                {
                    "app_a": {"api_key": "key-a", "allow_high_priority": True},
                    "app_b": {"api_key": "key-b", "allow_high_priority": False},
                }
            )
        }
    )
    caller_a = settings.authenticate("key-a")
    caller_b = settings.authenticate("key-b")
    assert caller_a is not None and caller_a.caller_id == "app_a"
    assert caller_a.allow_high_priority is True
    assert caller_b is not None and caller_b.caller_id == "app_b"
    assert caller_b.allow_high_priority is False


def test_settings_rejects_missing_or_malformed_keys() -> None:
    with pytest.raises(ConfigurationError):
        Settings.from_env({})
    with pytest.raises(ConfigurationError):
        Settings.from_env({"GATEWAY_API_KEYS": "not-json"})
    with pytest.raises(ConfigurationError):
        Settings.from_env({"GATEWAY_API_KEYS": "{}"})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": "Basic secret-canary"},
        {"Authorization": "Bearer wrong-secret-canary"},
        {"Authorization": "Bearer"},
    ],
)
async def test_invalid_or_missing_key_returns_401_without_calling_provider(
    headers: dict[str, str],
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
                headers=headers,
                json={"messages": [{"role": "user", "content": "hello"}]},
            )

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
    assert response.headers.get("x-request-id")
    assert "secret-canary" not in response.text
    assert provider.call_count == 0


@pytest.mark.asyncio
async def test_high_priority_forbidden_for_standard_key_and_allowed_for_privileged_key() -> None:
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
            denied = await client.post(
                "/v1/chat",
                headers={"Authorization": f"Bearer {TEST_API_KEY}"},
                json={
                    "messages": [{"role": "user", "content": "urgent"}],
                    "priority": "high",
                },
            )
            allowed = await client.post(
                "/v1/chat",
                headers={"Authorization": f"Bearer {TEST_HIGH_KEY}"},
                json={
                    "messages": [{"role": "user", "content": "urgent"}],
                    "priority": "high",
                },
            )

    assert denied.status_code == 403
    assert denied.json()["error"]["code"] == "priority_forbidden"
    assert allowed.status_code == 200
    assert provider.call_count == 1
