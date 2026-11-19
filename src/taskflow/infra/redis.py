"""Optional Redis client.

Redis is never on the critical path for job state. Every caller must tolerate
``get_redis()`` returning ``None`` or a command raising ``RedisError``.

The client is cached per event loop: redis-py connections are bound to the loop
that created them, and serverless runtimes / test runners may switch loops.
"""

from __future__ import annotations

import asyncio
import contextlib

from redis.asyncio import Redis

from taskflow.config import get_settings

_clients: dict[int, Redis] = {}


def get_redis() -> Redis | None:
    url = get_settings().redis_url
    if not url:
        return None
    try:
        loop_id = id(asyncio.get_running_loop())
    except RuntimeError:
        loop_id = 0
    client = _clients.get(loop_id)
    if client is None:
        client = Redis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=1.0,
            socket_timeout=2.0,
            health_check_interval=30,
        )
        _clients[loop_id] = client
    return client


async def close_redis() -> None:
    for client in list(_clients.values()):
        with contextlib.suppress(Exception):  # best effort on shutdown
            await client.aclose()
    _clients.clear()


async def redis_ping() -> bool:
    client = get_redis()
    if client is None:
        return False
    try:
        return bool(await client.ping())
    except Exception:
        return False
