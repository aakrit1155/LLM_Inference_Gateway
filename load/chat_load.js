// Synthetic k6 load experiment for the LLM Inference Gateway.
// Example:
//   source /tmp/k6_env.sh
//   RATE=10 k6 run load/chat_load.js

import http from "k6/http";
import exec from "k6/execution";
import { check } from "k6";
import { Counter, Trend } from "k6/metrics";

const gatewayOverheadMs = new Trend("gateway_overhead_ms", true);
const status200 = new Counter("status_200");
const status429 = new Counter("status_429");
const status503 = new Counter("status_503");
const status504 = new Counter("status_504");
const statusOther = new Counter("status_other");

const targetUrl = __ENV.TARGET_URL || "http://127.0.0.1:8000/v1/chat";
const rate = Number(__ENV.RATE || "10");
const warmupDuration = __ENV.WARMUP_DURATION || "15s";
const measureDuration = __ENV.MEASURE_DURATION || "60s";
const keys = (__ENV.GATEWAY_API_KEYS_CSV || __ENV.GATEWAY_API_KEY || "")
  .split(",")
  .map((item) => item.trim())
  .filter(Boolean);

if (keys.length === 0) {
  throw new Error("Set GATEWAY_API_KEYS_CSV or GATEWAY_API_KEY before running k6.");
}

export const options = {
  summaryTrendStats: ["avg", "min", "med", "p(90)", "p(95)", "p(99)", "max"],
  scenarios: {
    warmup: {
      executor: "constant-arrival-rate",
      rate,
      timeUnit: "1s",
      duration: warmupDuration,
      preAllocatedVUs: Math.max(10, rate * 2),
      maxVUs: Math.max(50, rate * 5),
      startTime: "0s",
    },
    measured: {
      executor: "constant-arrival-rate",
      rate,
      timeUnit: "1s",
      duration: measureDuration,
      preAllocatedVUs: Math.max(10, rate * 2),
      maxVUs: Math.max(50, rate * 5),
      startTime: warmupDuration,
    },
  },
};

export default function () {
  // Use the global scenario iteration index instead of per-VU __ITER so all VUs
  // spread traffic evenly across all configured caller keys.
  const index = exec.scenario.iterationInTest % keys.length;
  const apiKey = keys[index];
  const payload = JSON.stringify({
    messages: [{ role: "user", content: "Synthetic load probe." }],
    priority: "normal",
    timeout_ms: 5000,
  });

  const res = http.post(targetUrl, payload, {
    headers: {
      Authorization: `Bearer ${apiKey}`,
      "Content-Type": "application/json",
    },
    tags: { phase: exec.scenario.name },
    timeout: "7s",
  });

  if (res.status === 200) {
    status200.add(1);
  } else if (res.status === 429) {
    status429.add(1);
  } else if (res.status === 503) {
    status503.add(1);
  } else if (res.status === 504) {
    status504.add(1);
  } else {
    statusOther.add(1);
  }

  const ok = check(res, {
    "status is 200": (r) => r.status === 200,
  });

  if (ok) {
    const body = res.json();
    if (
      typeof body.total_ms === "number" &&
      typeof body.provider_ms === "number"
    ) {
      // Compute per-request overhead before aggregating percentiles.
      gatewayOverheadMs.add(Math.max(0, body.total_ms - body.provider_ms));
    }
  }
}
