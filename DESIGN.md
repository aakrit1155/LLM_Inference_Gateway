# LLM Inference Gateway

**Status** — Proposed v1. This document defines acceptance criteria. It makes no claims about completed work or measured performance.

## Problem

A chat application needs an answer within a fixed time. When each caller implements its own provider integration, one might retry a timed-out request three times while another waits indefinitely. During an outage those retries compete with fresh requests. A successful fallback can also hide a failing provider from operators.

The gateway gives callers one non-streaming HTTP endpoint. It controls admission, chooses an eligible provider and accounts for every attempt within the caller's time budget. The first deployment is a single FastAPI process in WSL with an existing Docker Redis instance and two configurable mock providers.

## Five goals for v1

| Goal | Acceptance test |
|---|---|
| Provide a stable chat contract | The same valid request works with either adapter. Malformed input and invalid keys produce zero provider calls. |
| Limit each caller independently | With a full bucket of 10 and the refill clock frozen in the test, 100 concurrent requests for one key admit exactly 10 when the queue has room. Another key still has its full allowance. |
| Bound pending work and honor priority | With one occupied worker, high priority wins over queued normal work. Equal priorities retain admission order. A full queue rejects new work without taking a token. |
| Contain provider failures | A scripted primary outage falls back within budget. A permanent input error is attempted once. A job that expires in the queue never starts inference. |
| Make results reproducible | A fresh checkout can run tests and a documented mock load experiment reporting throughput, p95 latency, error breakdown and fallback outcomes. |

## Non-goals

- **Streaming and tool execution.** Retrying after partial output or side effects requires a separate contract.
- **Durable jobs and exactly-once execution.** The caller waits on an open HTTP connection. A process crash may lose work. A timeout does not prove the upstream stopped.
- **Multiple API processes or regions.** Breaker state and worker limits are local. Run one Uvicorn process until coordination is designed and tested.
- **Caching, semantic routing and model-quality claims.** A mock response can demonstrate transport reliability only. Evaluate real models in a separate experiment.
- **Public deployment and billing.** Start on loopback with synthetic traffic. Real credentials, data retention and provider eligibility require review before external use.

## HTTP contract

### POST /v1/chat

Use `Authorization: Bearer <gateway-key>` and `Content-Type: application/json`. Generate an opaque request ID at ingress and return it in `X-Request-ID` on every response handled by the application. Do not trust caller-supplied IDs for storage keys.

Example request:

```json
{
  "messages": [{"role": "user", "content": "What time is check-in?"}],
  "priority": "normal",
  "timeout_ms": 5000
}
```

Example success, HTTP 200. Values illustrate the schema.

```json
{
  "request_id": "req_01",
  "content": "Check-in begins at 3 PM.",
  "provider": "mock_a",
  "attempts": 1,
  "queue_ms": 12,
  "provider_ms": 201,
  "total_ms": 219
}
```

Example failure, HTTP 503:

```json
{
  "request_id": "req_02",
  "error": {"code": "queue_full", "message": "The gateway is at capacity."}
}
```

- Limit the body to 64 KiB, including chunked uploads. Accept 1–32 messages with roles `system`, `user` or `assistant` and nonblank text. Reject extra fields and invalid types. Never echo rejected input.
- `priority` defaults to `normal`. Allow `low`, `normal` and `high`. Only keys authorized for high priority may request it. Callers cannot provide provider URLs or credentials.
- `timeout_ms` is an integer from 100 to 15000, default 5000. Count time from ingress, including validation. Apply the server maximum while reading the body.
- `attempts` counts actual upstream calls. `queue_ms` measures admission to claim. `provider_ms` sums elapsed time across all attempts, including failed calls, excluding backoff. `total_ms` ends when the application prepares the response.
- `GET /health/live` checks the process only. `GET /health/ready` returns 503 if Redis is unreachable, the worker pool is unavailable or shutdown has started. Neither calls a model. Restrict `GET /metrics` to local operators.

## Request flow

1. Record a monotonic start time and generate a request ID. Authenticate the key, validate the bounded request and check priority permissions. Resolve the key to a non-secret internal caller ID.
2. Compute one absolute monotonic deadline. Use the remaining budget for every subsequent wait. The API and workers share one process and clock. Never reuse these timestamps after restart.
3. Run one Redis admission script. Check quota and queue capacity, then debit one token and enqueue the request atomically. Return an explicit decision. Never retry an ambiguous enqueue automatically.
4. The handler waits for its own reply with a bounded Redis list pop. A fixed number of async workers take the lowest-ranked pending ID with `BZPOPMIN`. No task is created per queued job.
5. A worker retrieves and removes the short-lived payload, discards missing or expired work, then asks the router for an eligible provider. Check the remaining budget immediately before each call.
6. The adapter maps the normalized request to provider input and validates the response. The router records each outcome, updates the breaker and decides whether another attempt fits.
7. Publish one normalized success or error to the request's reply list and set its expiry in the same Redis script. The handler verifies the deadline again, records one terminal outcome and returns the HTTP response.
8. On cancellation or timeout, remove pending membership and payload on a best-effort, bounded basis. In-flight calls may finish. Discard late results and let any orphaned reply expire.

## Implementation boundaries

Create files only as behavior is introduced. Keep the dependency direction from HTTP to policy to adapters.

| Suggested location | Owns |
|---|---|
| `app/main.py` | Application factory, lifespan, shared clients, worker supervision and shutdown |
| `app/api.py`, `app/schemas.py` | HTTP validation, authentication entry point, response mapping |
| `app/config.py` | Validated settings, caller permissions, defaults and provider allowlist |
| `app/admission.py` | Token calculation, capacity decision and atomic admission script |
| `app/queue.py` | Redis key format, claiming, replies, expiry and pending cleanup |
| `app/worker.py` | Consume work, check deadlines, route and publish results |
| `app/router.py`, `app/breaker.py` | Provider selection, attempt budget, backoff and provider health |
| `app/providers/` | Small async provider contract, normalized errors and concrete adapters |
| `app/metrics.py` | Bounded metric labels, timing and outcome counters |
| `tests/`, `load/` | Unit, Redis integration, HTTP and workload scenarios |

A provider exposes an async operation equivalent to `complete(request, *, timeout_s) -> Completion`. It returns validated text and optional usage, or raises a classified error. The router supplies the time limit. Adding a provider should require an adapter, configuration and contract tests, with no changes to the HTTP schema.

## Key decisions

| Decision | Alternative | Reason and cost |
|---|---|---|
| Redis sorted set | In-process priority queue | Redis can combine capacity, quota and insertion in one operation. This adds a network dependency. |
| Token bucket per caller | Fixed window | Supports a bounded burst and gradual refill without a window-boundary spike. Long prompts still cost more than short ones. |
| Strict priority with FIFO ties | Weighted scheduling | Easy to verify. Sustained high-priority traffic can starve lower tiers. Track wait time by tier. |
| In-process async workers | Separate worker deployment | One lifecycle, clock and metrics endpoint. Losing the process loses active requests. |
| Redis reply lists | Process-local futures | Preserve the original request/reply transport for later worker separation. Blocking connections require explicit pool limits. |
| Two attempts total | Independent retry loops | Caps latency and duplicate cost. Some transient failures will surface to callers. |

### Redis invariants

Use a project and environment prefix. Give each process start a unique queue namespace so a restart never consumes stale monotonic deadlines. Keep caller buckets stable across restarts. Use a single Redis instance in v1.

- **Quota.** Start with 10 tokens and refill at 2 requests/second per caller. Use Redis time for refill in production and a fixed time source in the isolated script test, clamp negative elapsed time to zero and cap the balance. Set bucket expiry no earlier than the time needed to refill from empty. Return the ceiling of the seconds until the next token, minimum 1, in `Retry-After`.
- **Order.** Score high, normal and low as 0, 1 and 2. Use a fixed-width, zero-padded sequence followed by the request ID as the member. Redis breaks equal scores lexicographically. Generate the sequence in the admission script. This avoids timestamp collisions. Return the member to the handler for cancellation.
- **Capacity.** Start with 128 pending jobs and 4 workers. Pending capacity excludes claimed work. Check quota first, then capacity. Neither rejection debits a token. Validate arguments and key types before mutations. Redis scripts prevent interleaving but do not roll back earlier writes after a script error.
- **Lifetime.** Store payloads under request IDs with a TTL rounded up from remaining time. Give replies a 30-second TTL. Refresh queue and sequence expiry together on admission, beyond the maximum request lifetime, for example 60 seconds. On expiry or cancellation remove the exact member. Workers skip stale IDs. Until cleanup, stale members can temporarily consume capacity.
- **Connections.** Reserve separate pools for blocking worker pops, blocking reply waits and short commands including reply publication. Bound concurrent reply waiters to 132 by default, reserving a slot before admission. Reject excess waiters with 503. Release slots on every exit. Never pass a zero timeout to a blocking Redis pop. Bound waits with an outer application deadline as well.
- **Data.** Store only the normalized payload and routing metadata needed for execution. Never store API keys in queue entries. Use synthetic data locally. TTLs do not guarantee erasure from Redis persistence or backups.

### Routing and recovery

Use primary A and fallback B. Both implement the same response contract. Start with a 2-second per-attempt cap, a 20 ms reply reserve and a 100 ms minimum remaining inference budget for a second attempt. These are initial settings for experiments.

1. Skip open breakers. If A is unavailable, try B directly. If neither is eligible, return 503.
2. Bound each call by the smaller of the attempt cap and remaining time minus the reply reserve. If no time is left for a call, return 504.
3. On a connection failure, timeout, upstream 429 or 5xx, prefer the other eligible adapter. If only the same adapter remains, retry it once with jitter between 0 and 100 ms, respecting any longer upstream retry delay. If that delay cannot fit, stop. Never exceed two calls in total. Do not retry ordinary 4xx errors or invalid success bodies.
4. Track consecutive connection failures, timeouts and 5xx responses per provider in completion order. Five open its breaker for 30 seconds. A valid success resets the count. A 429 is a quota signal and does not count toward the threshold. Ignore stale completions from an earlier breaker generation.
5. After cooldown, allow one half-open probe under a short state lock. Release the lock before network I/O. Success closes the breaker. Any failed or cancelled probe reopens it for another cooldown. Concurrent requests skip the probing provider.
6. A timeout counts toward the breaker only if the attempt had the full per-attempt cap. A half-open probe starts only when that full cap is available.

On shutdown, stop admission, mark readiness false, allow active work up to a configured grace period, then cancel and await remaining tasks before closing clients. Supervise worker exits. A lost claim has no automatic replay in v1. Introduce leased claims and acknowledgements only if durable recovery becomes a requirement.

## Failure contract

| Condition | Action | Client-visible result |
|---|---|---|
| Missing or invalid key | Stop before admission | 401 `unauthorized` |
| Disallowed priority | Reject escalation | 403 `priority_forbidden` |
| Body too large or invalid | Reject before queueing | 413 `payload_too_large` or 422 `invalid_request` |
| Empty bucket | Preserve queued work | 429 `rate_limited` with `Retry-After` |
| Queue full or waiter limit reached | Reject immediately | 503 `queue_full` or `gateway_busy` |
| Redis unavailable | Fail closed, no local bypass | 503 `redis_unavailable` if detected before deadline |
| Slow provider | Try fallback if budget allows | 200 on recovery, otherwise 504 `upstream_timeout` for a final attempt timeout |
| Providers down or breakers open | Stop when attempts or eligible routes run out | 503 `providers_unavailable` |
| Provider rejects request or returns malformed success | Sanitize details, no retry | 502 `upstream_error` |
| Deadline expires at any stage | Stop waiting, discard late work | 504 `deadline_exceeded` takes precedence |
| Worker crashes after claim | Restart worker, do not silently replay | 504 at deadline if no reply and API remains alive |
| Entire API process crashes | Abandon this run's queue | Connection lost, no guaranteed HTTP response |
| Client disconnects | Clean pending work where possible | No response guaranteed |

## Docker Compose and Grafana

Milestone 6 will add an optional, isolated stack in the repository root. Native WSL development will continue to use the existing Redis container.

| Repository path | Required configuration |
|---|---|
| `Dockerfile` and `.dockerignore` | Build the Python 3.15 gateway from reviewed requirements. Run as a non-root user with one Uvicorn process on `0.0.0.0:8000` inside the container. Exclude secrets, Git history and local environments. |
| `compose.yaml` | Define `gateway`, `redis`, `prometheus` and `grafana`. Publish ports 8000, 9090 and 3000 on host loopback only. Keep Redis internal. |
| `monitoring/prometheus/prometheus.yml` | Scrape `gateway:8000/metrics` every 10 seconds with job name `gateway`. Mount at `/etc/prometheus/prometheus.yml`. |
| `monitoring/grafana/provisioning/datasources/prometheus.yaml` | Provision a default Prometheus data source with UID `gateway-prometheus`, proxy access, URL `http://prometheus:9090` and 10s scrape interval. |
| `monitoring/grafana/provisioning/dashboards/provider.yaml` | Create a file provider for the `Gateway` folder reading `/var/lib/grafana/dashboards`. |
| `monitoring/grafana/dashboards/gateway.json` | Define **LLM Inference Gateway** with stable UID `llm-gateway`, a 15-minute range and 10s refresh. Reference the provisioned data source UID. |

Mount the Grafana provisioning tree at `/etc/grafana/provisioning` and dashboard directory at `/var/lib/grafana/dashboards`, both read-only. Persist Grafana and Prometheus data in separate named volumes. Pass `GATEWAY_API_KEY` only to the gateway and `GF_SECURITY_ADMIN_PASSWORD` only to Grafana. Require both at startup. Override the gateway's Redis URL inside Compose with `redis://redis:6379/0`.

Use a Redis PING health check and wait for healthy Redis before starting the gateway. Probe the gateway through `/health/ready`. Loss of Prometheus or Grafana must never block chat traffic.

### Dashboard contract

| Panel | PromQL |
|---|---|
| Gateway scrape status | `up{job="gateway"}` |
| Chat requests/s by HTTP status class | `sum by (status_class) (rate(gateway_requests_total[2m]))` |
| p95 chat latency in seconds | `histogram_quantile(0.95, sum by (le) (rate(gateway_request_duration_seconds_bucket[2m])))` |
| Pending jobs | `gateway_queue_depth` |
| Provider calls/s | `sum by (provider, outcome) (rate(gateway_provider_attempts_total[2m]))` |
| Breaker state by provider | `gateway_breaker_state` with 0 closed, 1 half-open and 2 open |

Count chat requests once on completion. Exclude probes and scrapes. Use a classic histogram for latency and initialize idle gauges at startup. Verify provisioning on a fresh stack, send synthetic requests and confirm that collected samples match the dashboard queries.

## Measurement plan

Use synthetic traffic. Record the commit, hardware, WSL limits, Python and Redis versions, configuration, random seed, exact commands and raw summaries. Report measured numbers only. Never mix mock throughput with real inference quality.

- **Healthy load.** Configure both mocks for 200 ms latency and no failures. With four workers the ideal ceiling is about 20 calls/s before overhead. Use enough authorized test keys to avoid quota interference. Run k6 at 5, 10, 15, 20 and 25 arrivals/s with 15 seconds of warm-up and 60 seconds measured per rate. Repeat three times. Report the highest rate with under 1% non-2xx responses in every run and no dropped load-generator iterations.
- **Overhead.** For each successful request compute `total_ms - provider_ms`, then take p50, p95 and p99 of those differences. Include queueing and backoff. Report client latency separately. Never subtract independently calculated percentiles.
- **Recovery.** Replay a seeded 30% primary failure scenario at a fixed sub-capacity rate, with fallback disabled and enabled. Hold the two-attempt cap constant. Record successes per offered request, attempts per request and latency. Separately force a complete outage to verify breaker opening and one recovery probe.
- **Overload.** Saturate the queue with a stalled mock. Confirm bounded depth, prompt rejection, no quota debit on capacity rejection and no calls for expired jobs. Test Redis loss only against an isolated test instance.
- **Telemetry.** Count requests by outcome, provider attempts by adapter and result, retries, fallbacks and expired jobs. Observe queue wait by priority, provider time and total latency. Expose depth, active workers and breaker state. Keep IDs in sanitized logs only. Never label metrics with prompts, IDs, URLs or arbitrary exception messages.

## Implementation milestones

Each row is a review checkpoint. Propose only the next module needed for that checkpoint. Keep intermediate builds local and describe any missing protections.

| Milestone | Evidence to show before moving on |
|---|---|
| 1. Local HTTP baseline | One deterministic mock, one valid request, one invalid request and an HTTP test proving invalid input never reaches the mock. No external network or Redis needed. |
| 2. Authentication and configuration | Placeholder environment example, key rejection, priority permission tests and sanitized errors. |
| 3. Redis admission | Isolated integration tests for concurrent quota, full queue without debit and FIFO ties. |
| 4. Workers and reply path | Busy-worker priority test, deadline expiry, bounded waiters, cancellation cleanup and shutdown. |
| 5. Router and fallback | Two adapters, deterministic time, exact attempt counts, permanent-error test and concurrent half-open probe test. |
| 6. Operational evidence | Health checks, metrics, reproducible load report, CI with isolated Redis, and clean-checkout instructions. |

After v1, compare real providers on a fixed set of labeled tasks. Version prompts, measure correctness and cost per successful task, and keep evaluation outside the request path until the routing policy has evidence behind it.
