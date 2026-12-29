# LLM Inference Gateway

A single-endpoint, deadline-aware HTTP gateway for routing non-streaming chat requests across multiple LLM backends—with per-caller rate limiting, priority queueing, bounded retries, circuit breakers, and live Prometheus/Grafana observability.

**Status — Complete (Milestones 1–6 and Tiers 1–3 verified).** Unit/HTTP tests (**62 passed, 5 skipped**), isolated Redis 7 integration tests, Docker Compose with live Prometheus/Grafana v2, local Ollama (`granite4.2:3b`), real failover to Gemini (`gemini-3.5-flash-lite`) via `PROVIDERS_JSON`, seeded 30% failure-injection failover (**251/251 `200 OK`**), and full `60s` × 3-run `k6` sweeps (`20/s` **0% errors, `19.80–19.81 req/s` sustained**; `25/s` overload **no collapse, `19.79–19.82 req/s` `200 OK`**) have all been verified.

## What This Gateway Solves

When multiple applications call LLMs directly, every client invents its own retries, timeouts, and error handling. During provider outages or traffic spikes, uncoordinated retries amplify failures, blow past user deadlines, and burn upstream API budgets. This gateway centralizes control behind one stable `POST /v1/chat` contract:

- **Reliability & Fault Containment** — Automatic failover across ordered backend models (`primary → fallback`) paired with generation-guarded circuit breakers that isolate failing providers and probe recovery with a single half-open request.
- **Speed & Bounded Latency** — One monotonic ingress deadline governs validation, queue wait, provider attempts, and reply delivery. Fallback calls receive only the *remaining* budget, and jobs that expire in the queue are discarded before inference begins.
- **Cost & Token Safety** — Strict schema validation, authentication, and 64 KiB body caps reject bad requests before any provider call is made. A hard two-attempt cap, per-model `max_tokens` limits, optional per-model `reasoning_effort` controls, and local-first routing prevent runaway spend and retry storms.
- **Multi-Tenant Fairness & Control** — Atomic Redis Lua token buckets isolate each caller key, reject excess work without charging tokens when the queue is full, and enforce strict priority tiers (`high`, `normal`, `low`) with FIFO ordering inside each tier.
- **Backend Swappability** — Callers never specify provider URLs, models, or upstream keys. Operations can swap, reorder, or tune models (mock, Ollama, Gemini, or any OpenAI-compatible endpoint) server-side via `PROVIDERS_JSON` with zero changes to client code.
- **Observability & Sanitized Security** — Live Prometheus metrics and a provisioned Grafana dashboard track request rate, p95 latency, queue depth, active workers, provider attempt outcomes, retries, fallbacks, and breaker state—without logging prompts, completions, credentials, or echoing rejected input.

[Walkthroughs](#walkthroughs) · [Architecture](#architecture) · [Local setup](#local-setup) · [Docker Compose & Grafana](#docker-compose--grafana) · [API](#api) · [Using real LLMs](#using-real-llm-calls) · [Test & benchmark results](#test--benchmark-results) · [Roadmap](#roadmap)

---

## Walkthroughs

- **[INFERENCE_WALKTHROUGH.md](INFERENCE_WALKTHROUGH.md)** — Start the gateway (Compose or native WSL), configure env vars, send `POST /v1/chat` requests, view live Prometheus/Grafana dashboards, and wire a real LLM provider adapter.
- **[TEST_WALKTHROUGH.md](TEST_WALKTHROUGH.md)** — Run unit/HTTP tests, isolated Redis integration tests (`redis-test` on port `6380`), and `k6` load sweeps while watching live Prometheus/Grafana dashboards.
- **[.env.example](.env.example)** — Complete placeholder env file listing every variable used by the gateway, Compose, integration tests, `k6`, and optional real LLM providers.

---

## What It Uses

| Layer | Technology |
|---|---|
| Language & Runtime | Python **3.15** (project-local `.venv` via `uv` or `pip`) |
| HTTP & Validation | FastAPI `0.170.1`, Starlette, Pydantic `2.14.4`, Uvicorn `0.58.0` (single process) |
| Queue, Quota & Replies | Redis **7** (`redis==8.2.1` async client) with atomic Lua scripts and dedicated pools |
| Observability | `prometheus-client==0.27.0`, Prometheus `v3.2.1`, Grafana `11.5.2` |
| Testing & Load | `pytest==9.2.0`, `pytest-asyncio==1.5.0`, `httpx==0.29.0`, `k6` `v2.4.0` |
| Containers & CI | Docker / Docker Compose (optional stack), GitHub Actions (`.github/workflows/ci.yml`) |

---

## Why Build a Gateway?

Suppose a chat application gives an answer five seconds to arrive. A request spends 800 ms in a queue, then the primary provider takes two seconds to time out. The fallback has at most 2.2 seconds left—including returning the reply. Giving it a fresh five-second timeout breaks the caller's deadline.

This gateway centralizes admission control, priority queueing, retry budgets, circuit breaking, and provider failover behind one HTTP endpoint (`POST /v1/chat`). Out of the box it uses two configurable mock providers (`mock_a`, `mock_b`) so reliability and overload behavior can be tested reproducibly without paid inference APIs.

---

## Architecture

```mermaid
flowchart TD
    Client[Chat application] --> API["FastAPI (app/api.py)"]
    API --> Auth["Auth & validation (app/config.py, app/schemas.py)"]
    Auth --> Waiters["ReplyWaiterLimiter (default 132)"]
    Waiters --> Admission["Redis Lua admission (app/admission.py)"]
    Admission -->|Admitted| Queue["Priority sorted set (app/queue.py)"]
    Admission -->|429 / 503| API
    Queue --> Workers["Supervised async workers (app/worker.py)"]
    Workers --> Router["Router & breakers (app/router.py, app/breaker.py)"]
    Router --> A["Provider A (mock_a)"]
    Router --> B["Provider B (mock_b)"]
    A --> Result[Normalized reply]
    B --> Result
    Result --> Reply["Atomic Redis reply list (RPUSH + EXPIRE)"]
    Reply --> API
    API --> Client
```

### Design Choices

| Choice | Reason | Tradeoff |
|---|---|---|
| Token bucket per API key | Allows bounded bursts (`10`) and steady refill (`2/s`) | Short and long prompts consume the same quota |
| Redis sorted set + Lua | Atomic quota check, capacity check, and FIFO sequence assignment | Adds a Redis network dependency (fails closed with `503`) |
| Strict priority (`high`/`normal`/`low`) | Easy to verify with sequence tie-breaking | Sustained high-priority traffic can starve lower tiers |
| Dedicated Redis connection pools | Prevents blocking `BZPOPMIN`/`BLPOP` pops from starving short commands | Bounded pool size must be configured explicitly |
| Single retry budget (`2` attempts max) | Bounds latency and duplicate upstream cost | Some transient failures surface to callers |
| Generation-guarded circuit breakers | Prevents stale completions from flipping breaker state | Local to one API process in v1 |

---

## Local Setup (Native WSL)

Run from the repository root (`LLM_Inference_Gateway/`):

```bash
python3.15 --version
docker ps --format 'table {{.Names}}\t{{.Ports}}\t{{.Status}}'
```

If you do not already have Redis 7 running on port `6379`, start it first (native mode requires it; `redis-test` on port `6380` is for integration tests only):

```bash
docker run -d --name redis -p 127.0.0.1:6379:6379 redis:7.4.2-alpine
```

Create and activate a virtual environment (if you don't already have one):

```bash
python3.15 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
```

Export required local env vars (see [.env.example](.env.example) for all optional settings):

```bash
export REDIS_URL='redis://127.0.0.1:6379/0'
export GATEWAY_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
```

Start one Uvicorn process on loopback:

```bash
python -m uvicorn app.main:create_app --factory --host 127.0.0.1 --port 8000 --workers 1
```

---

## Docker Compose & Grafana

The optional Compose stack starts its own internal `redis:7.4.2-alpine`, `gateway`, `prometheus`, and `grafana` on loopback-only host ports (`8000`, `9090`, `3000`)—you do **not** need to start Redis manually when using Compose, and any existing host Redis container is left untouched.

Stop any native Uvicorn on port `8000` first, then run:

```bash
export GATEWAY_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
read -rsp 'Grafana admin password: ' GF_SECURITY_ADMIN_PASSWORD && echo && export GF_SECURITY_ADMIN_PASSWORD

docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Optional overrides passed only to `gateway` (for load tests or live dashboard demos):

```bash
# Optional multi-caller JSON + mock latency overrides
MOCK_A_DELAY_MS=200 MOCK_B_DELAY_MS=200 docker compose up -d --build
```

Verify readiness:

```bash
curl -fsS http://127.0.0.1:8000/health/ready
curl -fsS http://127.0.0.1:9090/-/ready
curl -fsS http://127.0.0.1:3000/api/health
```

Open the live dashboards:
- **Prometheus Targets:** `http://127.0.0.1:9090/targets` (`gateway` job → **UP**)
- **Grafana:** `http://127.0.0.1:3000` (`admin` + `GF_SECURITY_ADMIN_PASSWORD`) → **Dashboards → Gateway → LLM Inference Gateway** (15m window, 10s refresh)

> **Troubleshooting CloudFront `EOF` during image pull:** If `docker pull prom/prometheus:v3.2.1` drops mid-download, pull from Quay and re-tag:
> ```bash
> docker pull quay.io/prometheus/prometheus:v3.2.1
> docker tag quay.io/prometheus/prometheus:v3.2.1 prom/prometheus:v3.2.1
> ```

Tear down cleanly while preserving named volumes:

```bash
docker compose down
unset GF_SECURITY_ADMIN_PASSWORD GATEWAY_API_KEY
```

---

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/chat` | Non-streaming chat completion (`Authorization: Bearer <key>`) |
| `GET` | `/health/live` | Process liveness (never touches Redis or providers) |
| `GET` | `/health/ready` | Readiness (checks worker pool + Redis `PING`) |
| `GET` | `/metrics` | Prometheus metrics (bounded labels; excludes probes/scrapes) |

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

Key input constraints:
- Body capped at **64 KiB** (including chunked uploads) with a 15 s body-read timeout.
- `messages`: 1–32 entries, roles `system`/`user`/`assistant`, nonblank text; unknown fields rejected (`extra="forbid"`, `strict=True`).
- Validation errors return a static `422 invalid_request` envelope and **never echo input or extra field names**.
- `priority`: `low`, `normal` (default), or `high` (requires `allow_high_priority: true`).
- `timeout_ms`: integer `100..15000` (default `5000`).

Error codes: `401 unauthorized`, `403 priority_forbidden`, `413 payload_too_large`, `415 invalid_request`, `422 invalid_request`, `429 rate_limited` (with `Retry-After`), `502 upstream_error`, `503 queue_full` / `gateway_busy` / `redis_unavailable` / `providers_unavailable`, `504 deadline_exceeded` / `upstream_timeout`.

---

## Using Real LLM Calls

The gateway defaults to `mock_a` and `mock_b` so local development requires no external accounts or spend. It also includes a reusable OpenAI-compatible adapter (`app/providers/openai_compat.py`) configured per model via `PROVIDERS_JSON` (referencing secret env var names via `api_key_env`, never embedding raw keys):

- **Local Ollama only (Tier 2 — verified):** set `OLLAMA_BASE_URL`, `OLLAMA_MODEL`, `OLLAMA_MAX_TOKENS`, and optional `OLLAMA_REASONING_EFFORT=none` (falls back to `mock_b`).
- **Multi-model routing (Tier 3 — verified):** set `PROVIDERS_JSON` (see [.env.example](.env.example)) to order any combination of `openai_compat` and `mock` backends—verified with local Ollama (`granite4.2:3b`, `reasoning_effort: "none"`) as primary and Gemini's OpenAI-compatible endpoint (`https://generativelanguage.googleapis.com/v1beta/openai/`, `gemini-3.5-flash-lite`, `reasoning_effort: "minimal"`, `max_tokens: 64`) as fallback.
- **Single-process laptop settings:** for local 3B models, start with `WORKER_COUNT=1`, `PER_ATTEMPT_TIMEOUT_S=14.0`, `MAX_PENDING_JOBS=8`, and `MAX_REPLY_WAITERS=10`. When testing a paid/quota-limited API, tighten `BUCKET_CAPACITY=2` and `BUCKET_REFILL_PER_SEC=0.1` and never run `k6` against paid endpoints.

Full adapter walkthrough and exports: **[INFERENCE_WALKTHROUGH.md](INFERENCE_WALKTHROUGH.md#6-using-actual-llm-calls-real-provider-adapter)**.

---

## Test & Benchmark Results

For step-by-step instructions (including live Grafana monitoring during `k6` runs), see **[TEST_WALKTHROUGH.md](TEST_WALKTHROUGH.md)**.

### Automated Tests
- **Unit & HTTP suite** (`python -m pytest -q`): **62 passed, 5 skipped, 0 failed** (1.42s, 0 warnings).
- **Isolated Redis integration suite** (`TEST_REDIS_URL=redis://127.0.0.1:6380/0 python -m pytest -v tests/integration`): **5/5 passed** in `0.38s` against `redis:7.4.2-alpine` (after replacing the non-blocking command pool with a bounded `BlockingConnectionPool`).
- **Docker Compose smoke check**: `redis` healthy → `gateway` `/health/ready` `{"status":"ready"}` → `prometheus` ready → `grafana` `11.5.2` healthy → clean `docker compose down`.

### `k6` Healthy Load & Overload Benchmarks (Verified)
Environment: Docker Compose (`gateway`, `redis:7.4.2-alpine`, `prom/prometheus:v3.2.1`, `grafana/grafana:11.5.2`), Python `3.15.3`, 6 vCPUs, 7.8 GiB RAM, `WORKER_COUNT=4`, `MOCK_A_DELAY_MS=200`, `MOCK_B_DELAY_MS=200` (theoretical 4-worker ceiling: `20.0 req/s`), `MIN_CLAIM_BUDGET_MS=300`, 15 caller keys, `k6 v2.4.0`. *(Note: `k6`'s default summary combines warm-up and measured phases.)*

#### Below saturation (`3s` warm-up + `12s` measured, 1 run each)

| Offered Rate | Reqs | Achieved Rate | 200 OK | 429 / 503 / 504 | Dropped | Client med / p95 / p99 | Overhead med / p95 / p99 |
|---:|---:|---:|---:|---:|---:|---|---|
| 5/s | 77 | 5.06/s | 77 (100%) | 0 / 0 / 0 | 0 | 202.4 / 203.7 / 207.6 ms | 1.0 / 2.0 / 3.7 ms |
| 10/s | 150 | 9.93/s | 150 (100%) | 0 / 0 / 0 | 0 | 202.1 / 203.3 / 203.6 ms | 1.0 / 2.0 / 2.0 ms |
| 15/s | 225 | 14.86/s | 225 (100%) | 0 / 0 / 0 | 0 | 202.6 / 203.9 / 205.3 ms | 1.0 / 2.0 / 2.0 ms |

#### At & above capacity (`15s` warm-up + `60s` measured, **3 runs each**, `MIN_CLAIM_BUDGET_MS=300`)

| Offered Rate | Reqs (3 runs) | 200 OK (3 runs) | 200 Rate | 429 / 503 / 504 | Dropped | Client med / p95 / p99 | Overhead med / p95 |
|---:|---|---|---:|---|---:|---|---|
| 20/s | 1501 / 1501 / 1502 | 1501 / 1501 / 1502 (100%) | 19.80–19.81/s | 0 / 0 / 0 | 0 | 513.6–531.1 / 779.7–791.8 / 809.2–832.0 ms | 312–330 / 578–591 ms |
| 25/s | 1786 / 1788 / 1788 | 1579 / 1580 / 1580 (88.4%) | 19.79–19.82/s | 0 / 0 / 207–208 | 89 | 4746–4756 / 4885–4887 / 4898–4899 ms | 4579–4596 / 4685–4688 ms |

#### Seeded 30% Primary Failure-Injection (`10/s`, `5s` + `20s`, `MOCK_A_FAILURE_RATE=0.3`, `MOCK_FAILURE_SEED=42`)

| Reqs | Achieved Rate | 200 OK | 429 / 503 / 504 | Dropped | Client med / p95 / p99 | Overhead med / p95 / p99 |
|---:|---:|---:|---|---:|---|---|
| 251 | 9.96/s | 251 (100%) | 0 / 0 / 0 | 0 | 202.3 / 402.1 / 404.0 ms | 1.0 / 2.0 / 4.5 ms |

**Key takeaways:**
- **Highest sustainable offered rate (`0%` errors, `0` dropped iterations across all 3 × 60s runs):** **`20 req/s`** (`19.80–19.81 req/s` achieved — **99.0%** of the 4-worker theoretical ceiling).
- **Gateway overhead (`total_ms - provider_ms`, computed per request):** **`1 ms` median / `2 ms` p95** across `5–15 req/s` and during the 30% failure-injection run.
- **Overload containment (`25 req/s`, 25% over ceiling for 60s × 3 runs):** zero collapse—goodput held steady at **`19.79–19.82 req/s` `200 OK`** (`1,579–1,580` per run) while `MIN_CLAIM_BUDGET_MS=300` cleanly shed `207–208` nearly expired jobs as `504 deadline_exceeded` before calling a provider.
- **Failover resilience:** with 30% injected primary failures, **251/251** requests succeeded with p95 latency of `402.1 ms` (primary failure + immediate fallback to `mock_b`).
- **Real-model smoke overhead (single calls):** local Ollama (`granite4.2:3b`) added `13 ms` overhead (`provider_ms: 5141`, `total_ms: 5154`); failover to Gemini (`gemini-3.5-flash-lite`, `attempts: 2`) added `9 ms` overhead (`provider_ms: 665`, `total_ms: 674`).

*(Note: Mock throughput measures gateway transport, queueing, and routing overhead only—not real LLM generation speed. Reproduce with [TEST_WALKTHROUGH.md](TEST_WALKTHROUGH.md#5-run-synthetic-k6-load-tests-with-live-prometheus--grafana).)*

---

## Roadmap

| Milestone | Status | Summary |
|---|---|---|
| 1. HTTP baseline | Implemented | Valid chat request reaches mock; invalid input never reaches it or echoes |
| 2. Authentication | Implemented | Constant-time keys, priority permissions, sanitized `401`/`403` |
| 3. Redis admission | Implemented | Atomic Lua quota/capacity/FIFO tests passing on isolated Redis `6380` |
| 4. Workers & replies | Implemented | Deadlines, cancellation cleanup, waiter bounds, `BZPOPMIN` race fixed |
| 5. Provider resilience | Implemented | Failover, 2-attempt cap, jitter/`Retry-After`, generation-guarded breakers |
| 6. Operational checks | Verified (post-fix `k6` rerun optional) | Health probes, Prometheus/Grafana v2 Compose stack, CI, `k6` script & docs |

---

## Development Notes

Keep provider-specific formats inside `app/providers/` and never log prompts, completions, API keys, or Redis credentials.
