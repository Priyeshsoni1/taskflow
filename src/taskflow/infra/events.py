"""Job state-change events over Redis pub/sub (channel ``jobs:{tenant_id}``).

Publishing is fire-and-forget: a Redis failure is logged and swallowed, it must
never fail or roll back a job transition (Postgres already committed it).
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any

from taskflow.infra.logging import get_logger
from taskflow.infra.redis import get_redis

log = get_logger(__name__)


def channel_for(tenant_id: uuid.UUID | str) -> str:
    return f"jobs:{tenant_id}"


def build_event(job_id: uuid.UUID | str, status: str, **extra: Any) -> dict[str, Any]:
    return {
        "job_id": str(job_id),
        "status": status,
        "ts": datetime.now(UTC).isoformat(),
        **{k: v for k, v in extra.items() if v is not None},
    }


async def publish_job_event(
    tenant_id: uuid.UUID | str, job_id: uuid.UUID | str, status: str, **extra: Any
) -> None:
    client = get_redis()
    if client is None:
        return
    try:
        await client.publish(
            channel_for(tenant_id), json.dumps(build_event(job_id, status, **extra), default=str)
        )
    except Exception as exc:
        log.warning("events.publish_failed", error=str(exc), job_id=str(job_id))


async def publish_many(transitions: list[tuple[uuid.UUID, uuid.UUID, str]]) -> None:
    """Publish ``(job_id, tenant_id, status)`` transitions (the core.claim.Transition shape)."""
    for job_id, tenant_id, status in transitions:
        await publish_job_event(tenant_id, job_id, status)
