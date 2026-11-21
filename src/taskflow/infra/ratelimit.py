"""Per-tenant token-bucket rate limiting (Redis + Lua). Fails open."""

from __future__ import annotations

import math
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from taskflow.infra.logging import get_logger
from taskflow.infra.redis import get_redis

log = get_logger(__name__)
_LUA = (Path(__file__).parent / "ratelimit.lua").read_text()


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    remaining: float
    retry_after_seconds: int
    degraded: bool = False  # True when Redis was unavailable and we failed open


async def check_rate_limit(tenant_id: uuid.UUID, per_minute: int, cost: int = 1) -> RateLimitResult:
    client = get_redis()
    if client is None or per_minute <= 0:
        return RateLimitResult(True, float("inf"), 0, degraded=client is None)
    rate = per_minute / 60.0
    # Burst capacity == one minute of quota, but never less than the request cost,
    # otherwise a batch larger than the quota could never succeed.
    capacity = max(per_minute, cost)
    try:
        allowed, remaining, retry_ms = await client.eval(
            _LUA,
            1,
            f"ratelimit:{tenant_id}",
            rate,
            capacity,
            int(time.time() * 1000),
            cost,
        )
    except Exception as exc:
        # Fail open: an outage of an *optional* dependency must not stop job intake.
        log.warning("ratelimit.redis_unavailable", error=str(exc))
        return RateLimitResult(True, float("inf"), 0, degraded=True)
    return RateLimitResult(
        allowed=bool(int(allowed)),
        remaining=float(remaining),
        retry_after_seconds=max(1, math.ceil(int(retry_ms) / 1000)) if not int(allowed) else 0,
    )
