# LLM Inference Gateway

A Python service for routing chat requests across model providers under a single deadline.

**Status — In development.** This README describes the intended v1 release. The commands and responses are examples of the planned interface. Benchmark results are pending.

[Architecture](#architecture) · [Local setup](#local-setup) · [API](#api) · [Testing](#testing) · [Benchmarks](#benchmarks) · [Roadmap](#roadmap)

## Why build a gateway?

Suppose a chat application gives an answer five seconds to arrive. A request spends 800 ms in a queue, then the primary provider takes two seconds to time out. The fallback has at most 2.2 seconds left, including the time needed to return the answer. Giving it a fresh five-second timeout would break the promise the application made to the user.

This project is an exploration of how to keep that promise when several applications share the same inference capacity. The gateway will handle admission, queueing, retries and provider selection behind one HTTP endpoint. Clients will supply messages and a time budget. The response will identify which provider answered, how many calls were made and where the time went.

The first release will use two configurable mock providers. They will make slow responses, rate limits and outages reproducible on a laptop without a GPU or a paid inference account.

## Architecture

```mermaid
flowchart TD
    Client[Chat application] --> API[FastAPI]
    API --> Auth[Validate key and request]
    Auth --> Admission[Redis admission script]
    Admission -->|Accepted| Queue[Priority queue]
    Admission -->|Rejected| API
    Queue --> Workers[Async workers]
    Workers --> Router[Router and circuit breakers]
    Router --> A[Mock provider A]
    Router --> B[Mock provider B]
    A --> Result[Normalized result]
    B --> Result
    Result --> Reply[Redis reply list]
    Reply --> API
    API --> Client
```

The API and workers will run in one Python process. Redis will hold caller quotas, pending jobs and short-lived replies. The application will keep each provider's circuit breaker in process memory.

### How a request will travel through the gateway

1. **Validate.** FastAPI will assign a request ID, check the gateway key and validate the request. The deadline will start at ingress.
2. **Admit.** A Redis script will check the caller's token balance and the queue's capacity before charging one token and inserting the job. A full queue will leave the balance unchanged.
3. **Schedule.** A worker will claim the highest-priority waiting job. Jobs in the same priority class will run in admission order. A high-priority arrival cannot interrupt an inference call already in progress.
4. **Route.** The router will choose an available provider and cap the attempt by the time remaining. Expired jobs will be discarded before inference.
5. **Recover.** A transient failure may trigger one more call. The second call will use the same deadline, even when the provider changes.
6. **Reply.** The worker will publish a normalized result to a request-specific Redis list. The HTTP handler will check the deadline again before responding.

### Design choices

| Choice | Reason | Tradeoff |
|---|---|---|
| Token bucket per API key | Accommodates short bursts while controlling sustained demand | A short prompt and a long prompt consume the same quota |
| Redis sorted set | Supports priority and deterministic ordering across concurrent admissions | Sustained high-priority traffic can starve lower tiers |
| Fixed async worker pool | Bounds simultaneous provider calls | Requests will queue as demand rises |
| One retry budget | Bounds the number of upstream calls across all providers | Some temporary failures will reach the caller |
| Short-lived Redis replies | Gives each waiting handler a distinct return path | Blocking waits need dedicated connection capacity |

[DESIGN.md](DESIGN.md) covers the Redis invariants, timing rules, failure cases and acceptance criteria.

## Local setup

The intended development environment is Ubuntu in WSL, with VS Code connected to the Linux workspace and Redis running in Docker. Run the examples from the repository root in a WSL Bash terminal. The first HTTP milestone will work with a deterministic mock alone. The complete workflow below assumes the Redis-backed release is in place.

### 1. Check the environment

```bash
python3.15 --version
docker ps --format 'table {{.Names}}\t{{.Ports}}\t{{.Status}}'
```

Use the host port published by the existing Redis container. For example, a mapping of `127.0.0.1:6380->6379/tcp` means the application in WSL should connect to port `6380`. A Docker service name will only resolve inside the corresponding container network.

### 2. Create the Python environment

```bash
python3.15 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
```

The project will use Python 3.15 and pip. Dependency versions will be pinned after a clean installation and test run on that interpreter.

### 3. Configure the local service

The examples below assume `REDIS_URL` and a single development credential named `GATEWAY_API_KEY`. The final configuration names will be documented in `.env.example`. Use a disposable key for local testing.

```bash
export REDIS_URL='redis://127.0.0.1:6379/0'
export GATEWAY_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
```

Adjust the Redis address to match the published port. Keep the key in the current shell. Use synthetic messages and keep local credentials out of Git, logs and screenshots.

### 4. Start the gateway

The planned entry point is an application factory. Start one process on loopback.

```bash
python -m uvicorn app.main:create_app --factory --host 127.0.0.1 --port 8000 --workers 1 &
GATEWAY_PID=$!
```

This runs Uvicorn in the background so the remaining examples can use the same shell and key. Wait for startup to finish before running the checks. When finished with the examples, stop the background process with `kill "$GATEWAY_PID"`.

```bash
curl -i http://127.0.0.1:8000/health/live
curl -i http://127.0.0.1:8000/health/ready
```

Liveness will indicate that the process can respond. Readiness will also require Redis connectivity and an available worker pool. Neither check will call a model.

## Docker Compose

Use this alternative to local setup steps 2–4 once the Compose files are implemented. Keep the existing Docker Redis running. The Compose stack will use its own internal Redis without publishing port 6379. Run only one gateway on host port 8000.

From the repository root in WSL, check that ports 8000, 9090 and 3000 are available. Generate a temporary gateway key and enter a separate Grafana admin password. Keep the same shell open for the commands below.

```bash
docker compose version
export GATEWAY_API_KEY="$(python3.15 -c 'import secrets; print(secrets.token_urlsafe(32))')"
read -rsp 'Grafana admin password: ' GF_SECURITY_ADMIN_PASSWORD
echo
export GF_SECURITY_ADMIN_PASSWORD
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Wait for the services to start, then check each endpoint.

```bash
curl -fsS http://127.0.0.1:8000/health/ready
curl -fsS http://127.0.0.1:8000/metrics | head -n 15
curl -fsS http://127.0.0.1:9090/-/ready
curl -fsS http://127.0.0.1:3000/api/health
```

Follow [Grafana setup](#grafana-setup) to verify the dashboard. For startup failures, inspect the affected service locally.

```bash
docker compose logs --tail=50 gateway prometheus grafana
```

When finished, remove this stack's containers and network while retaining named volumes.

```bash
docker compose down
unset GF_SECURITY_ADMIN_PASSWORD GATEWAY_API_KEY
```

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/chat` | Submit one non-streaming chat request with a gateway key |
| GET | `/health/live` | Check process health |
| GET | `/health/ready` | Check whether the service can accept work |
| GET | `/metrics` | Expose Prometheus metrics to local operators |

### Send a request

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

The seven-second client timeout leaves room to receive a gateway error after the five-second application deadline.

| Field | Required | Accepted values |
|---|---|---|
| `messages` | Yes | 1–32 messages with nonblank text and a role of `system`, `user` or `assistant` |
| `priority` | No | `low`, `normal` (default) or `high`. High priority requires permission. |
| `timeout_ms` | No | Integer from 100 to 15,000. Default 5,000. |

The entire body will be limited to 64 KiB. Unknown fields will be rejected. Provider endpoints and credentials will remain under server control.

### Example success

The following response illustrates a primary timeout followed by a successful fallback. All values are illustrative.

```json
{
  "request_id": "req_example_01",
  "content": "Check-in begins at 3 PM.",
  "provider": "mock_b",
  "attempts": 2,
  "queue_ms": 800,
  "provider_ms": 2300,
  "total_ms": 3120
}
```

Here the primary consumed 2,000 ms and the fallback took 300 ms. The remaining 820 ms includes 800 ms in the queue and 20 ms elsewhere in the gateway. The provider field identifies the adapter that produced the answer. The timing includes both attempts.

### Example failure

```json
{
  "request_id": "req_example_02",
  "error": {
    "code": "queue_full",
    "message": "The gateway is at capacity."
  }
}
```

The gateway will return the request ID in the `X-Request-ID` header so a caller can correlate an error with a sanitized log entry.

| HTTP | Error code | How the caller should respond |
|---|---|---|
| 401 | `unauthorized` | Check the gateway key |
| 403 | `priority_forbidden` | Use an allowed priority |
| 413 / 422 | `payload_too_large` / `invalid_request` | Correct the request before resubmitting |
| 429 | `rate_limited` | Respect the `Retry-After` header in seconds |
| 502 | `upstream_error` | Investigate the provider contract or rejected input |
| 503 | `queue_full`, `gateway_busy`, `redis_unavailable`, `providers_unavailable` | Back off and retry only if the caller's budget permits |
| 504 | `deadline_exceeded`, `upstream_timeout` | Treat upstream completion as uncertain. Repeating a request can duplicate work. |

## Reliability and limits

### Initial settings

These are starting values for experiments. They are subject to tuning after measurements.

| Setting | Proposed value |
|---|---:|
| Per-key burst capacity | 10 requests |
| Per-key refill rate | 2 requests/s |
| Maximum pending jobs | 128 |
| Async workers | 4 |
| Maximum waiting HTTP handlers for replies | 132 |
| Maximum provider calls per request | 2 |
| Maximum time per attempt | 2,000 ms |
| Reply time reserve | 20 ms |
| Minimum inference budget for a second attempt | 100 ms |
| Breaker threshold | 5 consecutive qualifying failures |
| Breaker cooldown | 30 s |
| Reply expiry | 30 s |

### When a provider fails

The router will prefer A and use B when A is unavailable. Connection failures, timeouts, upstream throttling and 5xx errors can trigger another attempt. If the same provider must be retried, the router will add jitter and respect a longer provider retry delay when it fits. Ordinary 4xx errors and malformed success responses will end the request.

Each provider will have its own circuit breaker. Connection failures, timeouts and 5xx responses will count toward opening it. Upstream throttling will be handled separately. After the cooldown, one request will probe the provider while concurrent requests continue to skip it.

### What can still go wrong?

- **A worker exits after claiming a job.** The supervisor will replace the worker. The claimed job can be lost, leaving its caller to time out.
- **Redis becomes unavailable.** The gateway will stop admitting work. Bypassing Redis could violate quotas and capacity limits.
- **A caller disconnects.** Cleanup will remove pending work where possible. An upstream request already in flight may still finish and incur a charge.
- **The API process restarts.** Open connections will be lost. The new process will use a fresh queue namespace. Caller quotas will survive if Redis remains available.

The design assumes one API process. Durable job recovery, cross-process breaker coordination, streaming and side-effecting tool calls are outside v1.

## Testing

The test suite will separate deterministic policy checks from behavior that depends on Redis or HTTP. After the test harness is implemented, the intended commands are:

```bash
source .venv/bin/activate
python -m pytest -q tests/unit
python -m pytest -q tests/integration
python -m pytest -q
```

Integration tests will require a dedicated test Redis instance and a unique key prefix per run. They must never fall back to the development database or flush a shared instance. A skipped integration suite leaves the Redis guarantees unverified.

| Scenario | Expected evidence |
|---|---|
| Invalid input or key | Zero provider calls |
| 100 simultaneous admissions with a frozen refill clock | Exactly 10 accepted for one full bucket, with capacity available |
| High-priority arrival behind waiting normal jobs | High priority is claimed next once the busy worker becomes free |
| Same-priority arrivals | Claim order matches the sequence assigned at admission |
| Queue at capacity | Rejection leaves the caller's token balance unchanged |
| Request expires while queued | No inference starts |
| Provider returns a permanent input error | Exactly one upstream call |
| Several requests arrive after breaker cooldown | Exactly one half-open probe |
| Worker exits after claiming work | Replacement starts and the lost claim is never silently replayed |

## Observability

Prometheus will collect request outcomes, queue depth, wait time by priority, worker activity, provider attempts, retries, fallbacks and breaker state. A Grafana dashboard will bring these signals together.

| Symptom | First comparison |
|---|---|
| Client latency rises | Compare queue wait with provider duration |
| HTTP success stays high while costs may be rising | Compare upstream attempts with successful requests and fallback volume |
| Low-priority jobs time out | Compare wait-time distributions across priority classes |
| Providers appear healthy but new work is rejected | Check Redis readiness, queue depth and reply waiter capacity |

Request IDs belong in logs. Metric labels will use bounded values such as priority, adapter and outcome. Prompts, completions, credentials and raw provider bodies will stay out of logs and metrics.

### Grafana setup

1. Open [Prometheus targets](http://127.0.0.1:9090/targets). Confirm that the `gateway` job shows **UP** within two scrape intervals.
2. Open [Grafana](http://127.0.0.1:3000). Sign in as `admin` using the password supplied on first startup. Reuse that password when restarting with the same Grafana volume.
3. Open **Explore**, select **Prometheus** and run `up{job="gateway"}`. Expect a value of `1`.
4. Open **Dashboards → Gateway → LLM Inference Gateway**. Select **Last 15 minutes** and a **10s** refresh interval.
5. Run [Send a request](#send-a-request) several times in the configured WSL shell. Allow at least two more scrapes. Check request rate, p95 latency and provider attempts.

| Symptom | Check |
|---|---|
| Target is down | Verify the scrape target is `gateway:8000`, path `/metrics`, and the gateway listens on the container network. |
| Data source is unreachable | Verify Grafana uses `http://prometheus:9090` on the Compose network. |
| Dashboard is missing | Check the dashboard provider path, JSON mount and Grafana provisioning logs. |
| Rate panels are empty | Check the time range and scrape history. Send more requests and inspect `gateway_requests_total` in Explore. |

## Benchmarks

**No performance results have been recorded yet.** The experiments below will measure the gateway with synthetic providers. They will not establish the quality, throughput or cost of a real language model.

### 1. Healthy traffic

Set each mock to a fixed 200 ms delay with no injected failures. Four workers give an idealized ceiling of about 20 calls per second before gateway overhead. This calculation helps select test rates.

Use k6 to offer 5, 10, 15, 20 and 25 requests/s. Warm up for 15 seconds, measure for 60 seconds and repeat each rate three times. Spread requests across enough authorized keys to avoid accidental throttling. Record any dropped load-generator iterations.

Report the highest offered rate at which **every run** has fewer than 1% non-2xx responses and no dropped iterations. Report successful responses per second separately from offered load.

### 2. Provider failure and recovery

Inject a seeded 30% failure rate into A at a fixed load below saturation. Repeat with fallback disabled and enabled, keeping the two-attempt limit unchanged. Compare successful responses per offered request, attempts per request and p95 latency. Run a separate continuous outage to exercise breaker opening and recovery.

### 3. Saturation

Stall a mock provider until the queue fills. Check that pending depth stays bounded, rejected arrivals retain their tokens and expired requests never begin inference. Record how long the queue takes to drain after the provider recovers.

### Reporting the results

For each successful request, compute `total_ms - provider_ms` before calculating p50, p95 and p99 overhead. This includes queueing and retry delays. Subtracting two separately calculated percentiles would give a different statistic.

| Measurement | Result |
|---|---|
| Highest sustainable offered rate | Pending |
| Successful responses/s at that rate | Pending |
| p95 client latency and gateway overhead | Pending |
| Success rate with fallback disabled vs. enabled | Pending |
| Average attempts per request in both runs | Pending |
| Queue drain time after recovery | Pending |

Each report will include the commit, hardware, WSL resource limits, software versions, workload configuration, random seed, commands and raw summaries.

## Roadmap

| Milestone | Completion criterion |
|---|---|
| 1. HTTP baseline | Valid chat request reaches a deterministic mock. Invalid input never reaches it. |
| 2. Authentication | Key checks, priority permissions and sanitized errors pass HTTP tests. |
| 3. Redis admission | Concurrent quota, capacity and ordering tests pass against isolated Redis. |
| 4. Workers and replies | Deadline, cancellation, priority and shutdown tests pass. |
| 5. Provider resilience | Retry limits, failover and breaker recovery are reproducible with scripted failures. |
| 6. Operational checks | A clean checkout can run CI tests, expose metrics and reproduce the benchmark report. |

### Beyond v1

A later evaluation phase will compare real providers on a fixed set of labeled tasks. The main question is whether routing simpler requests to a cheaper model can lower cost per successful task while keeping task completion within two percentage points of the strongest single-model baseline. That experiment will require versioned prompts, traceable model configurations and an explicit spending limit.

## Development notes

Read [DESIGN.md](DESIGN.md) for the behavior each change must preserve and [AGENTS.md](AGENTS.md) for the development workflow. Keep provider-specific request formats inside adapters. A new adapter should pass the same contract tests without changing the public chat schema.
