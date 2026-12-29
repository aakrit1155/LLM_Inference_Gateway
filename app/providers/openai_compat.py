import httpx

from app.providers.base import (
    Completion,
    ProviderClientError,
    ProviderConnectionError,
    ProviderMalformedResponseError,
    ProviderRateLimitError,
    ProviderRequest,
    ProviderServerError,
    ProviderTimeoutError,
)


def _parse_retry_after(header_value: str | None) -> float | None:
    if not header_value:
        return None
    try:
        delay = float(header_value.strip())
    except ValueError:
        return None
    return delay if delay >= 0 else None


def _extract_usage(raw_usage: object) -> dict[str, int] | None:
    if not isinstance(raw_usage, dict):
        return None
    usage = {
        key: value
        for key, value in raw_usage.items()
        if isinstance(key, str) and isinstance(value, int) and not isinstance(value, bool)
    }
    return usage or None


class OpenAICompatProvider:
    """Async adapter for OpenAI-compatible /chat/completions endpoints (e.g. Ollama)."""

    def __init__(
        self,
        *,
        name: str,
        client: httpx.AsyncClient,
        base_url: str,
        model: str,
        max_tokens: int = 128,
        api_key: str = "",
        reasoning_effort: str = "",
    ) -> None:
        if max_tokens < 1:
            raise ValueError("max_tokens must be >= 1.")
        self.name = name
        self._client = client
        self._url = f"{base_url.rstrip('/')}/chat/completions"
        self._model = model
        self._max_tokens = max_tokens
        self._api_key = api_key
        self._reasoning_effort = reasoning_effort

    async def complete(
        self, request: ProviderRequest, *, timeout_s: float
    ) -> Completion:
        payload: dict[str, object] = {
            "model": self._model,
            "messages": [
                {"role": message.role, "content": message.content}
                for message in request.messages
            ],
            "stream": False,
            "max_tokens": self._max_tokens,
        }
        if self._reasoning_effort:
            payload["reasoning_effort"] = self._reasoning_effort
        headers: dict[str, str] = {}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"

        try:
            response = await self._client.post(
                self._url,
                json=payload,
                headers=headers,
                timeout=timeout_s,
            )
        except httpx.TimeoutException as exc:
            raise ProviderTimeoutError() from exc
        except httpx.HTTPError as exc:
            raise ProviderConnectionError() from exc

        if response.status_code == 429:
            retry_after_s = _parse_retry_after(response.headers.get("retry-after"))
            raise ProviderRateLimitError(retry_after_s=retry_after_s)
        if response.status_code >= 500:
            raise ProviderServerError()
        if response.status_code >= 400:
            raise ProviderClientError()

        try:
            data = response.json()
            text = data["choices"][0]["message"]["content"]
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise ProviderMalformedResponseError() from exc

        if not isinstance(text, str) or not text.strip():
            raise ProviderMalformedResponseError()

        return Completion(
            content=text,
            provider=self.name,
            usage=_extract_usage(data.get("usage")),
        )
