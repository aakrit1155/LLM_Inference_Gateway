# LLM Inference Gateway

A Python service for routing non-streaming chat requests across model providers under a single deadline, with per-caller rate limiting, priority queueing, circuit breakers, and Prometheus/Grafana observability.

**Status — Milestones 1–6 implemented.** Unit, HTTP, isolated Redis integration, and Docker Compose/Grafana checks have run. A pre-fix `k6` baseline sweep ran and uncovered two bugs that have now been fixed; a post-fix `k6` rerun is pending.

[Walkthroughs](#walkthroughs) · [Architecture](#architecture) · [Local setup](#local-setup) · [Docker Compose & Grafana](#docker-compose--grafana) · [API](#api) · [Using real LLMs](#using-real-llm-calls) · [Test & benchmark results](#test--benchmark-results) · [Roadmap](#roadmap)

---

## Walkthroughs

- **[INFERENCE_WALKTHROUGH.md](INFERENCE_WALKTHROUGH.md)** — Start the gateway (Compose or native WSL), configure env vars, send `POST /v1/chat` requests, view live Prometheus/Grafana dashboards, and wire a real LLM provider adapter.
- **[TEST_WALKTHROUGH.md](TEST_WALKTHROUGH.md)** — Run unit/HTTP tests, isolated Redis integration tests (`redis-test` on port `6380`), and `k6` load sweeps while watching live Prometheus/Grafana dashboards.
- **[.dummyev](.dummyev)** — Complete placeholder env file listing every variable used by the gateway, Compose, integration tests, `k6`, and optional real LLM providers.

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

See [DESIGN.md](DESIGN.md) for the full contract, invariants, and failure matrix.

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

Export required local env vars (see [.dummyev](.dummyev) for all optional settings):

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

The gateway defaults to `mock_a` and `mock_b` so local development requires no external accounts or spend. To route real LLM requests:

1. Implement the `ChatProvider` protocol in `app/providers/` (no FastAPI imports, no client-side retry loops, shared `httpx.AsyncClient` owned by the app lifespan, map errors to `app/providers/base.py` classes).
2. Export your gateway credentials and upstream provider environment variables (see [.dummyev](.dummyev) for placeholders):
   ```bash
   export GATEWAY_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
   export REDIS_URL='redis://127.0.0.1:6379/0'
   export OPENAI_API_KEY='replace-with-provider-key'
   export OPENAI_BASE_URL='https://api.openai.com/v1'
   export OPENAI_MODEL='gpt-4o-mini'
   ```
3. Wire your adapter instances into `create_app(providers=[primary, fallback])`—no changes to `POST /v1/chat` callers or schemas are needed.

Full adapter example and checklist: **[INFERENCE_WALKTHROUGH.md](INFERENCE_WALKTHROUGH.md#6-using-actual-llm-calls-real-provider-adapter)**.

---

## Test & Benchmark Results

For step-by-step instructions (including live Grafana monitoring during `k6` runs), see **[TEST_WALKTHROUGH.md](TEST_WALKTHROUGH.md)**.

### Automated Tests
- **Unit & HTTP suite** (`python -m pytest -q`): **44 passed, 5 skipped, 0 failed** (1.22s, 0 warnings).
- **Isolated Redis integration suite** (`TEST_REDIS_URL=redis://127.0.0.1:6380/0 python -m pytest -v tests/integration`): **5/5 passed** in `0.38s` against `redis:7.4.2-alpine` (after replacing the non-blocking command pool with a bounded `BlockingConnectionPool`).
- **Docker Compose smoke check**: `redis` healthy → `gateway` `/health/ready` `{"status":"ready"}` → `prometheus` ready → `grafana` `11.5.2` healthy → clean `docker compose down`.

### `k6` Healthy Load Sweep — Pre-Fix Baseline (Commit `8e30aec`)
Environment: Python `3.15.3`, WSL2 kernel `6.18.58.1`, 6 vCPUs, 7.8 GiB RAM, 4 workers, `MOCK_A_DELAY_MS=200`, `MOCK_B_DELAY_MS=200`, 15 caller keys, `k6 v2.4.0`, `15s` warm-up + `60s` measured per run.

| Offered Rate | Reqs/run | 200 OK (3 runs) | Failed (3 runs) | Dropped | OK p95 | All p95 | Overhead med / p95 | Primary Failure Mode |
|---:|---:|---|---|---:|---:|---:|---|---|
| 5/s | 377 | 344 / 346 / 351 | 33 / 31 / 26 | 0 | 204.2–204.4 ms | **5002 ms** | 2 / 3 ms | `504 deadline_exceeded` |
| 10/s | 752 | 591 / 510 / 645 | 161 / 242 / 107 | 0 | 203.8–204.0 ms | 203.7–204.1 ms | 1–2 / 2–3 ms | `429 rate_limited` + rare `504` |
| 15/s | 1126–1127 | 487 / 494 / 494 | 639 / 633 / 633 | 0 | 203.6–203.8 ms | 203.4–203.6 ms | 1–2 / 2 ms | `429 rate_limited` |
| 20/s | 1501–1502 | 493 / 493 / 493 | 1008 / 1009 / 1008 | 0 | 205.8–206.3 ms | 204.8–205.4 ms | 2 / 5 ms | `429 rate_limited` |
| 25/s | 1877 | 494 / 494 / 493 | 1383 / 1383 / 1384 | 0 | 285.7–285.8 ms | 245.2–245.3 ms | 2 / 84 ms | `429 rate_limited` (+1 `504`) |

### Real Bugs Caught & Fixed From the Baseline
1. **`BZPOPMIN` premature cancellation race (`app/queue.py`, `app/worker.py`):** Workers called `claim_next_job(timeout_s=0.5)` which wrapped Redis `BZPOPMIN(timeout=1)` inside a shorter `asyncio.timeout(0.5)`, silently dropping jobs when Redis popped right at `0.5s` (causing `5002 ms` `504`s at `5 req/s`). Fixed by passing `timeout_s=1.0` and letting Redis own the `BZPOPMIN` timeout.
2. **Per-VU key rotation in `load/chat_load.js`:** `keys[__ITER % keys.length]` synchronized all `preAllocatedVUs` onto one key at a time, triggering `429` bursts and capping `15–25 req/s` at `493–494` OKs. Fixed by rotating with `exec.scenario.iterationInTest % keys.length` and adding explicit `status_200`/`429`/`503`/`504`/`other` counters.
3. **Pool deprecation warning (`app/queue.py`):** Removed deprecated `auto_close_connection_pool` and closed `_cmd_pool` explicitly in `close()`.

**Pending:** Re-run the `k6` sweep (see [TEST_WALKTHROUGH.md](TEST_WALKTHROUGH.md#5-run-synthetic-k6-load-tests-with-live-prometheus--grafana)) to record post-fix sustainable throughput.

---

## Roadmap

| Milestone | Status | Summary |
|---|---|---|
| 1. HTTP baseline | Implemented | Valid chat request reaches mock; invalid input never reaches it or echoes |
| 2. Authentication | Implemented | Constant-time keys, priority permissions, sanitized `401`/`403` |
| 3. Redis admission | Implemented | Atomic Lua quota/capacity/FIFO tests passing on isolated Redis `6380` |
| 4. Workers & replies | Implemented | Deadlines, cancellation cleanup, waiter bounds, `BZPOPMIN` race fixed |
| 5. Provider resilience | Implemented | Failover, 2-attempt cap, jitter/`Retry-After`, generation-guarded breakers |
| 6. Operational checks | Implemented (rerun pending) | Health probes, Prometheus/Grafana Compose stack, CI, `k6` script & docs |

---

## Development Notes

Read [DESIGN.md](DESIGN.md) for reliability guarantees and [AGENTS.md](AGENTS.md) for workflow rules. Keep provider-specific formats inside `app/providers/` and never log prompts, completions, API keys, or Redis credentials.
