"""/v1/schedules endpoints."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Response, status

from taskflow.api.deps import SessionDep, TenantDep, commit_and_publish
from taskflow.api.routers.jobs import to_out
from taskflow.db.repositories import jobs as jobs_repo
from taskflow.db.repositories import schedules as repo
from taskflow.scheduler.leader import trigger_schedule_now
from taskflow.schemas.jobs import JobOut
from taskflow.schemas.other import ScheduleCreate, ScheduleOut, ScheduleUpdate

router = APIRouter(prefix="/v1/schedules", tags=["schedules"])


@router.post("", response_model=ScheduleOut, status_code=status.HTTP_201_CREATED)
async def create_schedule(
    body: ScheduleCreate, session: SessionDep, tenant: TenantDep
) -> ScheduleOut:
    return ScheduleOut.model_validate(await repo.create_schedule(session, tenant.id, body))


@router.get("", response_model=list[ScheduleOut])
async def list_schedules(session: SessionDep, tenant: TenantDep) -> list[ScheduleOut]:
    return [ScheduleOut.model_validate(s) for s in await repo.list_schedules(session, tenant.id)]


@router.get("/{schedule_id}", response_model=ScheduleOut)
async def get_schedule(
    schedule_id: uuid.UUID, session: SessionDep, tenant: TenantDep
) -> ScheduleOut:
    return ScheduleOut.model_validate(await repo.get_schedule(session, tenant.id, schedule_id))


@router.patch("/{schedule_id}", response_model=ScheduleOut)
async def update_schedule(
    schedule_id: uuid.UUID, body: ScheduleUpdate, session: SessionDep, tenant: TenantDep
) -> ScheduleOut:
    return ScheduleOut.model_validate(
        await repo.update_schedule(session, tenant.id, schedule_id, body)
    )


@router.delete("/{schedule_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_schedule(
    schedule_id: uuid.UUID, session: SessionDep, tenant: TenantDep
) -> Response:
    await repo.delete_schedule(session, tenant.id, schedule_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post("/{schedule_id}/trigger", response_model=JobOut, status_code=status.HTTP_201_CREATED)
async def trigger_schedule(
    schedule_id: uuid.UUID, session: SessionDep, tenant: TenantDep
) -> JobOut:
    schedule = await repo.get_schedule(session, tenant.id, schedule_id)
    job_id = await trigger_schedule_now(session, schedule)
    job = await jobs_repo.get_job(session, tenant.id, job_id)
    await commit_and_publish(session, [(job.id, tenant.id, job.status.value)])
    return to_out(job)
