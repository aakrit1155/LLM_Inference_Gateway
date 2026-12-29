# Test Walkthrough

This guide covers running every test layer in the LLM Inference Gateway—unit/HTTP tests, isolated Redis integration tests, and synthetic `k6` load tests—plus watching **live Prometheus and Grafana dashboards** while tests run.

All commands assume Bash starting from the repository root (`LLM_Inference_Gateway/`).

---

## 1. Set Up & Activate the Python Environment

```bash
python3.15 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python --version   # Expected: Python 3.15.x
```

---

## 2. Unit & HTTP Tests (No Redis Required)

```bash
python -m pytest -v tests/test_http_baseline.py tests/unit
```

What this verifies:
- `tests/test_http_baseline.py` — valid request reaches the mock once; invalid JSON, blank text, extra canary keys, non-UTF-8, wrong `Content-Type` (`415`), and oversized/chunked bodies (`413`) never reach the mock and never echo input.
- `tests/unit/test_auth_config.py` — single/multi-caller env config, redacted `repr()`, `401` on invalid/missing keys, `403` on unauthorized high priority.
- `tests/unit/test_router_breaker.py` — deterministic fallback within budget, permanent/malformed errors attempted once, jitter + `Retry-After` handling, partial timeouts and `429` excluded from breaker threshold, concurrent half-open probe allows exactly one caller, stale generation ignored.
- `tests/unit/test_workers_metrics.py` — busy worker priority ordering and FIFO ties, expired queued job never starts inference, `503 redis_unavailable` fail-closed, bounded reply waiter limit (`503 gateway_busy`), Prometheus series & probe exclusion, and `claim_next_job` not cancelling `BZPOPMIN` before Redis's timeout.

*(The 5 tests in `tests/integration/test_redis_gateway.py` skip cleanly when `TEST_REDIS_URL` is unset.)*

---

## 3. Isolated Redis Integration Tests (Port 6380)

Never run integration tests against your development Redis on port `6379`. Start a disposable container on loopback port `6380`:

```bash
docker run --rm -d --name redis-test -p 127.0.0.1:6380:6379 redis:7.4.2-alpine
TEST_REDIS_URL=redis://127.0.0.1:6380/0 python -m pytest -v tests/integration
docker stop redis-test
```

What this verifies against real Redis:
- 100 concurrent admissions with a frozen refill clock admit **exactly 10** for one caller while another caller retains its full allowance.
- A full queue rejects with `queue_full` **without debiting a token**.
- Strict priority ordering (`high` → `normal` → `low`) with sequence-based FIFO ties.
- Atomic reply publish (`RPUSH` + `EXPIRE`) sets a TTL, and wrong Redis key types fail before mutating state.
- End-to-end `POST /v1/chat` request flows through real Redis, workers, and reply list.

Tests delete only keys under their own random prefix—never `FLUSHDB` or `FLUSHALL`.

---

## 4. Install `k6` (One-Time Setup)

```bash
curl -fsSL https://dl.k6.io/key.gpg | sudo gpg --dearmor -o /usr/share/keyrings/k6-archive-keyring.gpg
echo "deb [signed-by=/usr/share/keyrings/k6-archive-keyring.gpg] https://dl.k6.io/deb stable main" | sudo tee /etc/apt/sources.list.d/k6.list
sudo apt-get update
sudo apt-get install -y k6
k6 version
```

*(No-`sudo` alternative: run `grafana/k6` via Docker with `--network host`.)*

---

## 5. Run Synthetic `k6` Load Tests **With Live Prometheus & Grafana**

Running the gateway via Docker Compose lets you watch every panel update live while `k6` drives traffic.

### 5.1 Generate 15 disposable caller keys
Each caller bucket refills at `2 req/s`, so 15 keys give `30 req/s` total quota headroom for sweeping `5–25 req/s`:

```bash
umask 077
python -c '
import json, secrets
keys = [secrets.token_urlsafe(24) for _ in range(15)]
csv = ",".join(keys)
cfg = {f"load_{i}": {"api_key": k, "allow_high_priority": False} for i, k in enumerate(keys)}
with open("/tmp/k6_env.sh", "w") as f:
    f.write("export GATEWAY_API_KEYS=\x27" + json.dumps(cfg) + "\x27\n")
    f.write("export GATEWAY_API_KEYS_CSV=\x27" + csv + "\x27\n")
'
source /tmp/k6_env.sh
```

### 5.2 Start Compose (stop any native Uvicorn on port 8000 first)

```bash
export GATEWAY_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
read -rsp 'Grafana admin password: ' GF_SECURITY_ADMIN_PASSWORD && echo && export GF_SECURITY_ADMIN_PASSWORD
docker compose config --quiet
MOCK_A_DELAY_MS=200 MOCK_B_DELAY_MS=200 docker compose up -d --build
```

Verify readiness:

```bash
curl -fsS http://127.0.0.1:8000/health/ready
curl -fsS http://127.0.0.1:9090/-/ready
curl -fsS http://127.0.0.1:3000/api/health
```

> **Troubleshooting CloudFront `EOF` during image pull:** If `docker pull prom/prometheus:v3.2.1` drops mid-download, pull from Quay and re-tag:
> ```bash
> docker pull quay.io/prometheus/prometheus:v3.2.1
> docker tag quay.io/prometheus/prometheus:v3.2.1 prom/prometheus:v3.2.1
> ```

### 5.3 Open Live Prometheus & Grafana Dashboards

- **Prometheus Targets:** open `http://127.0.0.1:9090/targets` → verify job **`gateway`** is **UP** within ~20 seconds.
- **Prometheus Explore/Graph:** open `http://127.0.0.1:9090/graph` and query `up{job="gateway"}`, `gateway_requests_total`, `gateway_queue_depth`, or `gateway_provider_attempts_total`.
- **Grafana Login:** open `http://127.0.0.1:3000` (`admin` + your `GF_SECURITY_ADMIN_PASSWORD`).
- **Grafana Dashboard:** go to **Dashboards → Gateway → LLM Inference Gateway** (auto-provisioned, **Last 15 minutes**, **10s** refresh).
  - Wait ~20 seconds after traffic starts for the first two 10s scrapes to fill `rate(...[2m])` panels.

### 5.4 Run a Quick 7-Second Smoke Test First

```bash
source /tmp/k6_env.sh
WARMUP_DURATION=2s MEASURE_DURATION=5s RATE=5 k6 run load/chat_load.js
```

Expected: `status_200` = 100%, `status_429`/`503`/`504` = 0, `dropped_iterations` = 0.

### 5.5 Run the Full Rate Sweep (~19 Minutes)

```bash
mkdir -p /tmp/k6-results
for rate in 5 10 15 20 25; do
  for run in 1 2 3; do
    echo "=== rate=${rate}/s run=${run} ==="
    RATE="$rate" k6 run \
      --summary-export="/tmp/k6-results/rate_${rate}_run_${run}.json" \
      load/chat_load.js
  done
done
```

What to watch live in Grafana as `RATE` climbs from `5` to `25 req/s`:
- **Chat requests/s by status class:** `2xx` rises linearly through `15–20 req/s` (ideal 4-worker ceiling at 200 ms latency).
- **Pending jobs (`gateway_queue_depth`):** stays near 0 below 20 req/s, then climbs at 25 req/s.
- **p95 chat latency:** flat near ~0.20s below capacity, rising as queue wait grows at/above 20 req/s.
- **Provider calls/s:** matches `2xx` rate when healthy.
- **Breaker state:** remains `0` (closed) for healthy mocks.

### 5.6 Clean Up

```bash
docker compose down     # preserves Prometheus and Grafana named volumes
rm -f /tmp/k6_env.sh    # remove temporary load keys
```

---

## 6. Recording Benchmark Results

Post-fix `k6` benchmark numbers are **pending** a rerun after two fixes found during initial load testing:
1. **`BZPOPMIN` cancellation race (`app/queue.py`, `app/worker.py`):** Workers now pass `timeout_s=1.0` and let Redis own the `BZPOPMIN` timeout instead of wrapping it in a shorter `asyncio.timeout(0.5)`.
2. **Per-VU `__ITER` key rotation (`load/chat_load.js`):** Switched to `exec.scenario.iterationInTest % keys.length` (global across VUs) and added `status_200`/`429`/`503`/`504`/`other` counters plus `p(99)` summary stats.

When recording results from Step 5.5, include:
- Git commit, Python/Redis/`k6` versions, CPU/RAM limits, and exact command flags.
- Highest offered rate where every run has `< 1%` non-2xx responses and `0` `dropped_iterations`.
- Client latency (`http_req_duration` p95), per-request gateway overhead (`gateway_overhead_ms` p50/p95/p99), and HTTP status breakdown (`status_200`/`429`/`503`/`504`/`other`).

---

## 7. Quick Pre-Commit Verification

```bash
python -m pytest -q
git diff --check
git status --short
```
