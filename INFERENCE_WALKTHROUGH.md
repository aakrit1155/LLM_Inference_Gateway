# Inference Walkthrough

This guide explains how to start the LLM Inference Gateway, configure environment variables, call `POST /v1/chat`, watch **live Prometheus and Grafana dashboards**, and plug in a **real LLM provider adapter** when you are ready to move beyond the built-in mocks.

---

## 1. Environment Variables & `.dummyev`

See [.dummyev](.dummyev) for a complete list of every placeholder variable (no real secrets). From the repository root, copy it or export only what you need in your shell:

```bash
export GATEWAY_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
export REDIS_URL='redis://127.0.0.1:6379/0'
export REDIS_KEY_PREFIX='llm_gw:dev'
```

For multiple independent callers or high-priority access, export `GATEWAY_API_KEYS` (takes precedence over `GATEWAY_API_KEY` when non-empty):

```bash
export GATEWAY_API_KEYS='{"app_a":{"api_key":"replace-key-a","allow_high_priority":true},"app_b":{"api_key":"replace-key-b","allow_high_priority":false}}'
```

> Never commit `.env`, API keys, prompts, completions, or Redis URLs containing credentials.

---

## 2. Option A — Run With Docker Compose (Includes Redis & Live Dashboards)

Compose starts its own internal `redis:7.4.2-alpine` automatically (you do **not** need to start Redis manually). Stop any native Uvicorn running on port `8000` first, then run from the repository root:

```bash
export GATEWAY_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
read -rsp 'Grafana admin password: ' GF_SECURITY_ADMIN_PASSWORD && echo && export GF_SECURITY_ADMIN_PASSWORD

docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Optional overrides for mock latency and multi-caller keys:

```bash
MOCK_A_DELAY_MS=200 MOCK_B_DELAY_MS=200 docker compose up -d --build
```

Check health:

```bash
curl -fsS http://127.0.0.1:8000/health/live
curl -fsS http://127.0.0.1:8000/health/ready
curl -fsS http://127.0.0.1:9090/-/ready
curl -fsS http://127.0.0.1:3000/api/health
```

> **Troubleshooting CloudFront `EOF` when pulling Prometheus:**
> ```bash
> docker pull quay.io/prometheus/prometheus:v3.2.1
> docker tag quay.io/prometheus/prometheus:v3.2.1 prom/prometheus:v3.2.1
> ```

---

## 3. Option B — Run Natively (Requires Redis on Port `6379`)

Native mode requires Redis 7 listening on `127.0.0.1:6379` (`redis-test` on port `6380` is for integration tests only). If Redis is not already running, start it first:

```bash
docker run -d --name redis -p 127.0.0.1:6379:6379 redis:7.4.2-alpine
```

Then set up the environment and start the gateway:

```bash
python3.15 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

export REDIS_URL='redis://127.0.0.1:6379/0'
export GATEWAY_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"

python -m uvicorn app.main:create_app --factory --host 127.0.0.1 --port 8000 --workers 1
```

Note: Native mode exposes `/metrics` at `http://127.0.0.1:8000/metrics`, while Compose also starts Prometheus and Grafana automatically.

---

## 4. Send Inference Requests (`POST /v1/chat`)

### Valid request
```bash
curl -i --max-time 7 http://127.0.0.1:8000/v1/chat \
  -H "Authorization: Bearer $GATEWAY_API_KEY" \
  -H 'Content-Type: application/json' \
  --data '{
    "messages": [{"role": "user", "content": "What time is check-in?"}],
    "priority": "normal",
    "timeout_ms": 5000
  }'
```

Example `200 OK` response:

```json
{
  "request_id": "req_73925a57983d8efa9234409d",
  "content": "Synthetic response from mock_a.",
  "provider": "mock_a",
  "attempts": 1,
  "queue_ms": 0,
  "provider_ms": 201,
  "total_ms": 203
}
```

### Verify validation & sanitization (zero input echoed)
```bash
curl -i http://127.0.0.1:8000/v1/chat \
  -H "Authorization: Bearer $GATEWAY_API_KEY" \
  -H 'Content-Type: application/json' \
  --data '{"messages":[{"role":"user","content":"   "}],"extra_canary":"DO_NOT_ECHO"}'
```

Returns `422` with `{"request_id":"...","error":{"code":"invalid_request","message":"Request validation failed."}}` and never echoes `DO_NOT_ECHO`.

### Verify authentication & priority checks
```bash
# Missing/bad key -> 401 unauthorized
curl -i http://127.0.0.1:8000/v1/chat \
  -H 'Authorization: Bearer wrong-key' \
  -H 'Content-Type: application/json' \
  --data '{"messages":[{"role":"user","content":"hi"}]}'

# High priority on a non-privileged key -> 403 priority_forbidden
curl -i http://127.0.0.1:8000/v1/chat \
  -H "Authorization: Bearer $GATEWAY_API_KEY" \
  -H 'Content-Type: application/json' \
  --data '{"messages":[{"role":"user","content":"urgent"}],"priority":"high"}'
```

---

## 5. View Live Prometheus & Grafana Dashboards

When running with **Docker Compose** (Section 2):

1. **Prometheus Targets:** open `http://127.0.0.1:9090/targets` and confirm job **`gateway`** is **UP** within ~20 seconds.
2. **Prometheus Queries:** open `http://127.0.0.1:9090/graph` and inspect:
   - `up{job="gateway"}`
   - `sum by (status_class) (rate(gateway_requests_total[2m]))`
   - `gateway_queue_depth`
   - `gateway_active_workers`
   - `gateway_breaker_state`
3. **Grafana Dashboard:** open `http://127.0.0.1:3000`, sign in as `admin` using `GF_SECURITY_ADMIN_PASSWORD`, and navigate to **Dashboards → Gateway → LLM Inference Gateway**.
   - Pre-configured with **Last 15 minutes** and **10s** refresh.
   - Panels: scrape status, chat requests/s by status class, p95 latency (seconds), pending jobs, provider calls/s, and breaker state by provider (`0` closed, `1` half-open, `2` open).
4. Send several chat requests and wait ~20 seconds (two scrape intervals) for rate panels to populate.

---

## 6. Using Actual LLM Calls (Real Provider Adapter)

Out of the box, the gateway wires **two mock adapters (`mock_a`, `mock_b`)** so local runs and benchmarks are reproducible without spending money or sending data externally.

To connect a real LLM API (for example OpenAI-compatible HTTP endpoints or local Ollama), implement the existing `ChatProvider` protocol in `app/providers/`—**no changes to `app/api.py`, `app/schemas.py`, or `app/router.py` are required**.

### 6.1 Required principles (from `AGENTS.md` / `DESIGN.md`)
- Do **not** import FastAPI in provider code.
- Do **not** add retry loops inside the HTTP client or SDK (`ProviderRouter` owns retries and deadlines).
- Use a shared `httpx.AsyncClient` created in the app lifespan and closed on shutdown.
- Map upstream failures to normalized errors from `app/providers/base.py`:
  - Connection errors → `ProviderConnectionError`
  - Timeouts → `ProviderTimeoutError`
  - HTTP `429` (parse `Retry-After` if present) → `ProviderRateLimitError`
  - HTTP `5xx` → `ProviderServerError`
  - Ordinary HTTP `4xx` → `ProviderClientError`
  - Missing/blank response text or bad JSON → `ProviderMalformedResponseError`
- Never log prompts, completions, `Authorization` headers, or raw upstream bodies.
- Get explicit approval and set a spending/traffic cap before sending real traffic to paid APIs.

### 6.2 Example OpenAI-compatible adapter (`app/providers/openai_compat.py`)

```python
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


class OpenAICompatProvider:
    def __init__(
        self,
        *,
        name: str,
        client: httpx.AsyncClient,
        base_url: str,
        api_key: str,
        model: str,
    ) -> None:
        self.name = name
        self._client = client
        self._url = f"{base_url.rstrip('/')}/chat/completions"
        self._api_key = api_key
        self._model = model

    async def complete(
        self, request: ProviderRequest, *, timeout_s: float
    ) -> Completion:
        payload = {
            "model": self._model,
            "messages": [
                {"role": m.role, "content": m.content} for m in request.messages
            ],
        }
        headers = {"Authorization": f"Bearer {self._api_key}"}
        try:
            resp = await self._client.post(
                self._url, json=payload, headers=headers, timeout=timeout_s
            )
        except httpx.TimeoutException as exc:
            raise ProviderTimeoutError() from exc
        except httpx.HTTPError as exc:
            raise ProviderConnectionError() from exc

        if resp.status_code == 429:
            retry_after = resp.headers.get("retry-after")
            delay = float(retry_after) if retry_after and retry_after.isdigit() else None
            raise ProviderRateLimitError(retry_after_s=delay)
        if resp.status_code >= 500:
            raise ProviderServerError()
        if resp.status_code >= 400:
            raise ProviderClientError()

        try:
            data = resp.json()
            text = data["choices"][0]["message"]["content"]
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise ProviderMalformedResponseError() from exc
        if not isinstance(text, str) or not text.strip():
            raise ProviderMalformedResponseError()
        return Completion(content=text, provider=self.name, usage=data.get("usage"))
```

### 6.3 Required shell exports for real LLM calls
For an OpenAI-compatible provider (or local Ollama—no paid API key required for Ollama):

```bash
export GATEWAY_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
export REDIS_URL='redis://127.0.0.1:6379/0'

# Example: hosted OpenAI-compatible API
export OPENAI_API_KEY='your-provider-key'
export OPENAI_BASE_URL='https://api.openai.com/v1'
export OPENAI_MODEL='gpt-4o-mini'

# Example: local Ollama (OpenAI-compatible endpoint)
# export OLLAMA_BASE_URL='http://127.0.0.1:11434/v1'
# export OLLAMA_MODEL='llama3.2'
```

Wire the shared `httpx.AsyncClient` and adapter instance into `create_app(providers=[primary, fallback])` (closing the client in the app lifespan), then send the exact same `POST /v1/chat` request from Section 4—callers never send provider URLs or upstream API keys.

---

## 7. Shut Down Cleanly

- **Compose mode:** `docker compose down` (preserves Prometheus/Grafana volumes).
- **Native WSL mode:** press `Ctrl+C` in the Uvicorn terminal.
- Leave your shared development Redis container untouched.
