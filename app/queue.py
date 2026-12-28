import asyncio
import json
import math
import secrets
from dataclasses import dataclass
from typing import Any

import redis.asyncio as redis
from redis.exceptions import RedisError

from app.admission import (
    ADMISSION_LUA,
    AdmissionDecision,
    compute_payload_ttl_s,
    encode_priority_score,
    parse_admission_reply,
)

# KEYS: [reply_key]
# ARGV: [reply_json, reply_ttl_s]
PUBLISH_REPLY_LUA = """
redis.call("RPUSH", KEYS[1], ARGV[1])
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))
return 1
"""


@dataclass(frozen=True, slots=True)
class QueuedJob:
    request_id: str
    member: str
    caller_id: str
    priority: str
    messages: tuple[dict[str, str], ...]
    enqueued_ns: int
    deadline_ns: int


@dataclass(frozen=True, slots=True)
class JobReply:
    ok: bool
    status_code: int
    content: str = ""
    provider: str = ""
    attempts: int = 0
    queue_ms: int = 0
    provider_ms: int = 0
    error_code: str = ""
    error_message: str = ""

    def to_json(self) -> str:
        return json.dumps(
            {
                "ok": self.ok,
                "status_code": self.status_code,
                "content": self.content,
                "provider": self.provider,
                "attempts": self.attempts,
                "queue_ms": self.queue_ms,
                "provider_ms": self.provider_ms,
                "error_code": self.error_code,
                "error_message": self.error_message,
            },
            separators=(",", ":"),
        )

    @classmethod
    def from_json(cls, raw: str | bytes) -> "JobReply":
        data = json.loads(raw)
        return cls(
            ok=bool(data["ok"]),
            status_code=int(data["status_code"]),
            content=str(data.get("content", "")),
            provider=str(data.get("provider", "")),
            attempts=int(data.get("attempts", 0)),
            queue_ms=int(data.get("queue_ms", 0)),
            provider_ms=int(data.get("provider_ms", 0)),
            error_code=str(data.get("error_code", "")),
            error_message=str(data.get("error_message", "")),
        )


def parse_member_request_id(member: str) -> str:
    _, separator, request_id = member.partition(":")
    if not separator or not request_id:
        raise ValueError("Invalid queue member format.")
    return request_id


class RedisQueue:
    """Manages Redis keys, dedicated connection pools, admission, claiming, and replies."""

    def __init__(
        self,
        *,
        redis_url: str,
        key_prefix: str,
        bucket_capacity: int,
        bucket_refill_per_sec: float,
        max_pending_jobs: int,
        worker_count: int,
        max_reply_waiters: int,
        queue_ttl_s: int,
        reply_ttl_s: int,
        run_id: str | None = None,
    ) -> None:
        self._key_prefix = key_prefix.rstrip(":")
        self._run_id = run_id or secrets.token_hex(8)
        self._bucket_capacity = bucket_capacity
        self._bucket_refill_per_sec = bucket_refill_per_sec
        self._max_pending_jobs = max_pending_jobs
        self._queue_ttl_s = queue_ttl_s
        self._reply_ttl_s = reply_ttl_s

        # Dedicated pools prevent blocking pops from starving short commands or replies.
        # Use a bounded BlockingConnectionPool for short commands so concurrent bursts
        # wait briefly for a pooled connection instead of raising MaxConnectionsError.
        self._cmd_pool = redis.BlockingConnectionPool.from_url(
            redis_url,
            max_connections=max(16, worker_count * 2 + 8),
            timeout=2.0,
            socket_connect_timeout=2.0,
            socket_timeout=2.0,
            decode_responses=True,
        )
        self._cmd_client: redis.Redis = redis.Redis(connection_pool=self._cmd_pool)
        self._worker_pop_client: redis.Redis = redis.from_url(
            redis_url,
            max_connections=max(2, worker_count + 2),
            socket_connect_timeout=2.0,
            socket_timeout=None,
            decode_responses=True,
        )
        self._reply_pop_client: redis.Redis = redis.from_url(
            redis_url,
            max_connections=max(2, max_reply_waiters + 2),
            socket_connect_timeout=2.0,
            socket_timeout=None,
            decode_responses=True,
        )

    @property
    def run_namespace(self) -> str:
        return f"{self._key_prefix}:run:{self._run_id}"

    @property
    def queue_key(self) -> str:
        return f"{self.run_namespace}:queue"

    @property
    def seq_key(self) -> str:
        return f"{self.run_namespace}:seq"

    def bucket_key(self, caller_id: str) -> str:
        return f"{self._key_prefix}:bucket:{caller_id}"

    def payload_key(self, request_id: str) -> str:
        return f"{self.run_namespace}:job:{request_id}"

    def reply_key(self, request_id: str) -> str:
        return f"{self.run_namespace}:reply:{request_id}"

    async def ping(self, *, timeout_s: float = 1.0) -> bool:
        try:
            async with asyncio.timeout(timeout_s):
                return bool(await self._cmd_client.ping())
        except (RedisError, TimeoutError, OSError):
            return False

    async def queue_depth(self) -> int:
        return int(await self._cmd_client.zcard(self.queue_key))

    async def admit(
        self,
        *,
        caller_id: str,
        request_id: str,
        priority: str,
        messages: tuple[dict[str, str], ...],
        enqueued_ns: int,
        deadline_ns: int,
        remaining_s: float,
        now_ms_override: int | None = None,
    ) -> AdmissionDecision:
        payload_json = json.dumps(
            {
                "request_id": request_id,
                "caller_id": caller_id,
                "priority": priority,
                "messages": list(messages),
                "enqueued_ns": enqueued_ns,
                "deadline_ns": deadline_ns,
            },
            separators=(",", ":"),
        )
        priority_score = encode_priority_score(priority)
        payload_ttl_s = compute_payload_ttl_s(remaining_s)
        raw: Any = await self._cmd_client.eval(  # type: ignore[misc]
            ADMISSION_LUA,
            4,
            self.bucket_key(caller_id),
            self.queue_key,
            self.seq_key,
            self.payload_key(request_id),
            str(priority_score),
            str(self._bucket_capacity),
            str(self._bucket_refill_per_sec),
            str(self._max_pending_jobs),
            str(self._queue_ttl_s),
            str(payload_ttl_s),
            request_id,
            payload_json,
            "" if now_ms_override is None else str(now_ms_override),
        )
        return parse_admission_reply(raw)

    async def claim_next_job(self, *, timeout_s: float = 1.0) -> QueuedJob | None:
        # Let Redis own the BZPOPMIN timeout instead of wrapping it in a shorter
        # asyncio.timeout(), which can cancel after Redis popped and silently drop a job.
        redis_timeout_s = max(1, math.floor(timeout_s))
        try:
            async with asyncio.timeout(redis_timeout_s + 5.0):
                popped = await self._worker_pop_client.bzpopmin(
                    self.queue_key, timeout=redis_timeout_s
                )
        except TimeoutError:
            return None
        if not popped:
            return None

        _, member, _ = popped
        try:
            request_id = parse_member_request_id(member)
        except ValueError:
            return None

        raw_payload = await self._cmd_client.getdel(self.payload_key(request_id))
        if raw_payload is None:
            return None
        data = json.loads(raw_payload)
        return QueuedJob(
            request_id=str(data["request_id"]),
            member=member,
            caller_id=str(data["caller_id"]),
            priority=str(data["priority"]),
            messages=tuple(data["messages"]),
            enqueued_ns=int(data["enqueued_ns"]),
            deadline_ns=int(data["deadline_ns"]),
        )

    async def publish_reply(self, request_id: str, reply: JobReply) -> None:
        await self._cmd_client.eval(  # type: ignore[misc]
            PUBLISH_REPLY_LUA,
            1,
            self.reply_key(request_id),
            reply.to_json(),
            str(self._reply_ttl_s),
        )

    async def wait_for_reply(
        self,
        request_id: str,
        *,
        timeout_s: float,
    ) -> JobReply | None:
        if timeout_s <= 0:
            return None
        # Never pass timeout=0 to BLPOP because Redis treats 0 as unbounded wait.
        redis_timeout_s = max(1, math.ceil(timeout_s))
        try:
            async with asyncio.timeout(timeout_s):
                popped = await self._reply_pop_client.blpop(
                    self.reply_key(request_id), timeout=redis_timeout_s
                )
        except TimeoutError:
            return None
        if not popped:
            return None
        _, raw_reply = popped
        return JobReply.from_json(raw_reply)

    async def cleanup_pending(
        self,
        *,
        member: str,
        request_id: str,
        timeout_s: float = 0.25,
    ) -> None:
        try:
            async with asyncio.timeout(timeout_s):
                await self._cmd_client.zrem(self.queue_key, member)
                await self._cmd_client.delete(self.payload_key(request_id))
        except (RedisError, TimeoutError, OSError):
            return

    async def delete_keys(self, keys: list[str]) -> None:
        if keys:
            await self._cmd_client.delete(*keys)

    async def close(self) -> None:
        await asyncio.gather(
            self._cmd_client.aclose(),
            self._cmd_pool.aclose(),
            self._worker_pop_client.aclose(),
            self._reply_pop_client.aclose(),
            return_exceptions=True,
        )
