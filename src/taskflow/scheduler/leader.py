"""Scheduler: Redis leader election + idempotent cron firing."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.config import Settings, get_settings
from taskflow.db.engine import get_sessionmaker
from taskflow.db.models import Schedule
from taskflow.db.repositories.jobs import create_job
from taskflow.errors import DomainError
from taskflow.infra.events import publish_job_event
from taskflow.infra.logging import get_logger
from taskflow.infra.metrics import SCHEDULER_FIRES
from taskflow.infra.redis import get_redis
from taskflow.scheduler.cron import plan_fire
from taskflow.schemas.jobs import JobCreate

log = get_logger(__name__)

LEADER_KEY = "taskflow:scheduler:leader"

# Only renew / release the lock if we still own it (compare token, then act).
_RENEW = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""
_RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


class LeaderElector:
    """``SET key token NX PX ttl`` lock with periodic renewal.

    This is a *lease*, not a perfect mutex: during a GC pause or partition two
    processes can briefly both believe they lead. That is fine here because the
    scheduler's correctness does not depend on the lock - every fire carries the
    idempotency key ``sched:{id}:{fire_time}`` and schedules are selected
    FOR UPDATE SKIP LOCKED, so a double fire inserts one job. The lock only
    avoids wasted work.

    If Redis is unavailable we *assume* leadership (and log it): jobs keep being
    scheduled, for the same reason.
    """

    def __init__(self, ttl_ms: int, key: str = LEADER_KEY) -> None:
        self.ttl_ms = ttl_ms
        self.key = key
        self.token = uuid.uuid4().hex
        self.is_leader = False
        self.degraded = False

    async def try_acquire_or_renew(self) -> bool:
        client = get_redis()
        if client is None:
            self.is_leader, self.degraded = True, True
            return True
        try:
            if self.is_leader:
                renewed = await client.eval(_RENEW, 1, self.key, self.token, self.ttl_ms)
                self.is_leader = bool(renewed)
            if not self.is_leader:
                got = await client.set(self.key, self.token, nx=True, px=self.ttl_ms)
                self.is_leader = bool(got)
            self.degraded = False
        except Exception as exc:
            if not self.degraded:
                log.warning("scheduler.leader_redis_unavailable", error=str(exc))
            self.is_leader, self.degraded = True, True
        return self.is_leader

    async def release(self) -> None:
        client = get_redis()
        if client is None or self.degraded:
            return
        with contextlib.suppress(Exception):  # the lock expires on its own anyway
            await client.eval(_RELEASE, 1, self.key, self.token)
        self.is_leader = False


def schedule_idempotency_key(schedule_id: uuid.UUID, fire_time: datetime) -> str:
    return f"sched:{schedule_id}:{fire_time.astimezone(UTC).isoformat()}"


async def fire_due_schedules(
    sessionmaker: async_sessionmaker[AsyncSession] | None = None, limit: int = 100
) -> int:
    """One scheduler pass. Returns the number of jobs actually created."""
    sm = sessionmaker or get_sessionmaker()
    created_events: list[tuple[uuid.UUID, uuid.UUID]] = []
    async with sm() as session, session.begin():
        now = datetime.now(UTC)
        due = list(
            await session.scalars(
                select(Schedule)
                .where(Schedule.enabled.is_(True), Schedule.next_run_at <= now)
                .order_by(Schedule.next_run_at)
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        )
        for schedule in due:
            assert schedule.next_run_at is not None
            fire_time, next_run = plan_fire(
                schedule.cron_expr, schedule.timezone, schedule.next_run_at, now
            )
            spec = JobCreate(
                type=schedule.job_type,
                payload=schedule.payload or {},
                priority=schedule.priority,
                max_attempts=schedule.max_attempts,
            )
            try:
                async with session.begin_nested():
                    result = await create_job(
                        session,
                        schedule.tenant_id,
                        spec,
                        schedule_idempotency_key(schedule.id, fire_time),
                        schedule_id=schedule.id,
                    )
                if result.created:
                    SCHEDULER_FIRES.inc()
                    created_events.append((schedule.tenant_id, result.job.id))
            except DomainError as exc:
                # A broken schedule (handler removed, bad payload) must not stall the
                # others; we still advance next_run_at so it does not hot-loop.
                log.error("scheduler.fire_failed", schedule_id=str(schedule.id), error=exc.detail)
            schedule.last_run_at = fire_time
            schedule.next_run_at = next_run
    for tenant_id, job_id in created_events:
        await publish_job_event(tenant_id, job_id, "pending")
    return len(created_events)


async def trigger_schedule_now(session: AsyncSession, schedule: Schedule) -> uuid.UUID:
    spec = JobCreate(
        type=schedule.job_type,
        payload=schedule.payload or {},
        priority=schedule.priority,
        max_attempts=schedule.max_attempts,
    )
    result = await create_job(session, schedule.tenant_id, spec, schedule_id=schedule.id)
    return result.job.id


async def run_scheduler(stop: asyncio.Event, settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    elector = LeaderElector(settings.leader_lock_ttl_ms)
    log.info("scheduler.started", token=elector.token)
    try:
        while not stop.is_set():
            try:
                if await elector.try_acquire_or_renew():
                    await fire_due_schedules()
            except Exception as exc:
                log.exception("scheduler.loop_error", error=str(exc))
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=settings.scheduler_interval)
    finally:
        await elector.release()
        log.info("scheduler.stopped")
