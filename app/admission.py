import math
from dataclasses import dataclass
from typing import Literal

AdmissionStatus = Literal["admitted", "rate_limited", "queue_full"]

PRIORITY_SCORES: dict[str, int] = {
    "high": 0,
    "normal": 1,
    "low": 2,
}

# KEYS: [bucket_key, queue_key, seq_key, payload_key]
# ARGV: [priority_score, capacity, refill_per_sec, max_pending,
#        queue_ttl_s, payload_ttl_s, request_id, payload_json, now_ms_override]
ADMISSION_LUA = """
local bucket_key = KEYS[1]
local queue_key = KEYS[2]
local seq_key = KEYS[3]
local payload_key = KEYS[4]

local priority_score = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local refill_per_sec = tonumber(ARGV[3])
local max_pending = tonumber(ARGV[4])
local queue_ttl_s = tonumber(ARGV[5])
local payload_ttl_s = tonumber(ARGV[6])
local request_id = ARGV[7]
local payload_json = ARGV[8]
local now_ms_override = ARGV[9]

if not priority_score or (priority_score ~= 0 and priority_score ~= 1 and priority_score ~= 2) then
    return redis.error_reply("ERR invalid priority score")
end
if not capacity or capacity < 1 then
    return redis.error_reply("ERR invalid bucket capacity")
end
if not refill_per_sec or refill_per_sec <= 0 then
    return redis.error_reply("ERR invalid refill rate")
end
if not max_pending or max_pending < 1 then
    return redis.error_reply("ERR invalid max pending")
end
if not queue_ttl_s or queue_ttl_s < 1 or not payload_ttl_s or payload_ttl_s < 1 then
    return redis.error_reply("ERR invalid ttl")
end
if not request_id or request_id == "" then
    return redis.error_reply("ERR missing request_id")
end

-- Validate existing key types before any mutation because Lua does not roll back writes.
local bucket_type = redis.call("TYPE", bucket_key)["ok"]
if bucket_type ~= "none" and bucket_type ~= "hash" then
    return redis.error_reply("ERR wrong bucket key type")
end
local queue_type = redis.call("TYPE", queue_key)["ok"]
if queue_type ~= "none" and queue_type ~= "zset" then
    return redis.error_reply("ERR wrong queue key type")
end
local seq_type = redis.call("TYPE", seq_key)["ok"]
if seq_type ~= "none" and seq_type ~= "string" then
    return redis.error_reply("ERR wrong sequence key type")
end

local now_ms
if now_ms_override ~= nil and now_ms_override ~= "" then
    now_ms = tonumber(now_ms_override)
    if not now_ms then
        return redis.error_reply("ERR invalid now_ms_override")
    end
else
    local t = redis.call("TIME")
    now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local tokens = capacity
local last_ts_ms = now_ms
local bucket_vals = redis.call("HMGET", bucket_key, "tokens", "ts_ms")
if bucket_vals[1] ~= false and bucket_vals[2] ~= false then
    local stored_tokens = tonumber(bucket_vals[1])
    local stored_ts_ms = tonumber(bucket_vals[2])
    if stored_tokens ~= nil and stored_ts_ms ~= nil then
        tokens = stored_tokens
        last_ts_ms = stored_ts_ms
    end
end

local elapsed_ms = now_ms - last_ts_ms
if elapsed_ms < 0 then
    elapsed_ms = 0
end
tokens = math.min(capacity, tokens + (elapsed_ms / 1000.0) * refill_per_sec)

-- Check quota first, then queue capacity; neither rejection debits a token.
if tokens < 1.0 then
    local missing = 1.0 - tokens
    local retry_after = math.ceil(missing / refill_per_sec)
    if retry_after < 1 then
        retry_after = 1
    end
    return {"rate_limited", retry_after, ""}
end

local pending = redis.call("ZCARD", queue_key)
if pending >= max_pending then
    return {"queue_full", 0, ""}
end

tokens = tokens - 1.0
local bucket_ttl_s = math.ceil(capacity / refill_per_sec)
if bucket_ttl_s < 1 then
    bucket_ttl_s = 1
end

redis.call("HSET", bucket_key, "tokens", tostring(tokens), "ts_ms", tostring(now_ms))
redis.call("EXPIRE", bucket_key, bucket_ttl_s)

local seq = redis.call("INCR", seq_key)
local member = string.format("%016d:%s", seq, request_id)
redis.call("ZADD", queue_key, priority_score, member)
redis.call("EXPIRE", queue_key, queue_ttl_s)
redis.call("EXPIRE", seq_key, queue_ttl_s)
redis.call("SET", payload_key, payload_json, "EX", payload_ttl_s)

return {"admitted", 0, member}
"""


@dataclass(frozen=True, slots=True)
class AdmissionDecision:
    status: AdmissionStatus
    retry_after_s: int
    member: str


def encode_priority_score(priority: str) -> int:
    try:
        return PRIORITY_SCORES[priority]
    except KeyError as exc:
        raise ValueError(f"Unsupported priority: {priority}") from exc


def compute_payload_ttl_s(remaining_s: float) -> int:
    return max(1, math.ceil(remaining_s))


def parse_admission_reply(raw: list[object]) -> AdmissionDecision:
    status_raw = raw[0]
    status = (
        status_raw.decode("utf-8") if isinstance(status_raw, bytes) else str(status_raw)
    )
    retry_after_s = int(raw[1]) if raw[1] is not None else 0
    member_raw = raw[2]
    member = (
        member_raw.decode("utf-8") if isinstance(member_raw, bytes) else str(member_raw)
    )
    if status not in {"admitted", "rate_limited", "queue_full"}:
        raise RuntimeError(f"Unexpected admission status: {status}")
    return AdmissionDecision(
        status=status,  # type: ignore[arg-type]
        retry_after_s=retry_after_s,
        member=member,
    )
