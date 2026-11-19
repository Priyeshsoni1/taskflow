"""Schedule persistence."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from sqlalchemy import delete, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.db.models import Schedule
from taskflow.errors import Conflict, NotFound, UnknownTaskType
from taskflow.scheduler.cron import next_fire
from taskflow.schemas.other import ScheduleCreate, ScheduleUpdate
from taskflow.tasks import get_task


async def create_schedule(
    session: AsyncSession, tenant_id: uuid.UUID, spec: ScheduleCreate
) -> Schedule:
    if get_task(spec.job_type) is None:
        raise UnknownTaskType(f"no handler registered for job type {spec.job_type!r}")
    schedule = Schedule(
        tenant_id=tenant_id,
        name=spec.name,
        cron_expr=spec.cron_expr,
        timezone=spec.timezone,
        job_type=spec.job_type,
        payload=spec.payload,
        priority=spec.priority,
        max_attempts=spec.max_attempts,
        enabled=spec.enabled,
        next_run_at=next_fire(spec.cron_expr, spec.timezone, datetime.now(UTC)),
    )
    session.add(schedule)
    try:
        async with session.begin_nested():
            await session.flush()
    except IntegrityError as exc:
        raise Conflict(f"a schedule named {spec.name!r} already exists") from exc
    await session.refresh(schedule)
    return schedule


async def get_schedule(
    session: AsyncSession, tenant_id: uuid.UUID, schedule_id: uuid.UUID, *, lock: bool = False
) -> Schedule:
    stmt = select(Schedule).where(Schedule.tenant_id == tenant_id, Schedule.id == schedule_id)
    if lock:
        stmt = stmt.with_for_update()
    schedule = (await session.scalars(stmt)).first()
    if schedule is None:
        raise NotFound(f"schedule {schedule_id} not found")
    return schedule


async def list_schedules(session: AsyncSession, tenant_id: uuid.UUID) -> list[Schedule]:
    return list(
        await session.scalars(
            select(Schedule).where(Schedule.tenant_id == tenant_id).order_by(Schedule.name)
        )
    )


async def update_schedule(
    session: AsyncSession, tenant_id: uuid.UUID, schedule_id: uuid.UUID, patch: ScheduleUpdate
) -> Schedule:
    schedule = await get_schedule(session, tenant_id, schedule_id, lock=True)
    changes = patch.model_dump(exclude_unset=True)
    for field, value in changes.items():
        setattr(schedule, field, value)
    if {"cron_expr", "timezone", "enabled"} & changes.keys():
        # Re-anchor the next fire on the (possibly) new expression from *now*.
        schedule.next_run_at = next_fire(schedule.cron_expr, schedule.timezone, datetime.now(UTC))
    schedule.updated_at = datetime.now(UTC)
    await session.flush()
    await session.refresh(schedule)
    return schedule


async def delete_schedule(
    session: AsyncSession, tenant_id: uuid.UUID, schedule_id: uuid.UUID
) -> None:
    result = await session.execute(
        delete(Schedule).where(Schedule.tenant_id == tenant_id, Schedule.id == schedule_id)
    )
    if not result.rowcount:  # type: ignore[attr-defined]
        raise NotFound(f"schedule {schedule_id} not found")
