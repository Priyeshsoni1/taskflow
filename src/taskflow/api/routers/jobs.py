"""/v1/jobs endpoints."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Header, Query, Request, Response, status
from fastapi.responses import StreamingResponse

from taskflow.api.deps import (
    SessionDep,
    SettingsDep,
    TenantDep,
    commit_and_publish,
    enforce_rate_limit,
)
from taskflow.api.errors import ProblemException
from taskflow.db.engine import get_sessionmaker
from taskflow.db.models import TERMINAL_STATUSES, Job, JobStatus, Tenant
from taskflow.db.repositories import jobs as repo
from taskflow.db.repositories.tenants import get_tenant_by_api_key
from taskflow.infra.events import channel_for
from taskflow.infra.logging import get_logger
from taskflow.infra.metrics import JOBS_ENQUEUED
from taskflow.infra.redis import get_redis
from taskflow.schemas.jobs import (
    BatchJobCreate,
    BatchJobOut,
    JobCreate,
    JobOut,
    JobPage,
    JobRunOut,
)

router = APIRouter(prefix="/v1/jobs", tags=["jobs"])
log = get_logger(__name__)


def to_out(job: Job, depends_on: list[uuid.UUID] | None = None) -> JobOut:
    out = JobOut.model_validate(job)
    out.depends_on = depends_on or []
    return out


@router.post(
    "",
    response_model=JobOut,
    status_code=status.HTTP_201_CREATED,
    responses={200: {"description": "Idempotent replay: the job already existed"}},
)
async def create_job(
    body: JobCreate,
    response: Response,
    session: SessionDep,
    tenant: TenantDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=200)] = None,
) -> JobOut:
    await enforce_rate_limit(tenant)
    result = await repo.create_job(session, tenant.id, body, idempotency_key)
    if result.created:
        JOBS_ENQUEUED.labels(body.type).inc()
        await commit_and_publish(session, [(result.job.id, tenant.id, result.job.status.value)])
    else:
        response.status_code = status.HTTP_200_OK
        response.headers["Idempotent-Replayed"] = "true"
    response.headers["Location"] = f"/v1/jobs/{result.job.id}"
    return to_out(result.job, result.depends_on)


@router.post("/batch", response_model=BatchJobOut, status_code=status.HTTP_201_CREATED)
async def create_batch(
    body: BatchJobCreate, session: SessionDep, tenant: TenantDep, settings: SettingsDep
) -> BatchJobOut:
    if len(body.jobs) > settings.batch_max_jobs:
        raise ProblemException(
            422, "Validation failed", f"at most {settings.batch_max_jobs} jobs per batch"
        )
    # A batch costs one token per job: batching saves round trips, not quota.
    await enforce_rate_limit(tenant, cost=len(body.jobs))
    results = await repo.create_batch(session, tenant.id, body.jobs)
    created = [r for r in results if r.created]
    for r in created:
        JOBS_ENQUEUED.labels(r.job.type).inc()
    await commit_and_publish(session, [(r.job.id, tenant.id, r.job.status.value) for r in created])
    return BatchJobOut(
        items=[to_out(r.job, r.depends_on) for r in results],
        created=len(created),
        existing=len(results) - len(created),
    )


@router.get("", response_model=JobPage)
async def list_jobs(
    session: SessionDep,
    tenant: TenantDep,
    status_: Annotated[list[JobStatus] | None, Query(alias="status")] = None,
    type_: Annotated[str | None, Query(alias="type")] = None,
    created_after: datetime | None = None,
    cursor: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> JobPage:
    jobs, next_cursor = await repo.list_jobs(
        session,
        tenant.id,
        status=status_,
        job_type=type_,
        created_after=created_after,
        cursor=cursor,
        limit=limit,
    )
    deps = await repo.get_dependencies_bulk(session, [j.id for j in jobs])
    return JobPage(items=[to_out(j, deps.get(j.id)) for j in jobs], next_cursor=next_cursor)


@router.get("/{job_id}", response_model=JobOut)
async def get_job(job_id: uuid.UUID, session: SessionDep, tenant: TenantDep) -> JobOut:
    job = await repo.get_job(session, tenant.id, job_id)
    return to_out(job, await repo.get_dependencies(session, job.id))


@router.post("/{job_id}/cancel", response_model=JobOut)
async def cancel_job(job_id: uuid.UUID, session: SessionDep, tenant: TenantDep) -> JobOut:
    job, transitions = await repo.cancel_job(session, tenant.id, job_id)
    deps = await repo.get_dependencies(session, job.id)
    await commit_and_publish(session, transitions)
    return to_out(job, deps)


@router.post("/{job_id}/retry", response_model=JobOut)
async def retry_job(job_id: uuid.UUID, session: SessionDep, tenant: TenantDep) -> JobOut:
    job, transitions = await repo.retry_job(session, tenant.id, job_id)
    deps = await repo.get_dependencies(session, job.id)
    await commit_and_publish(session, transitions)
    return to_out(job, deps)


@router.get("/{job_id}/runs", response_model=list[JobRunOut])
async def job_runs(job_id: uuid.UUID, session: SessionDep, tenant: TenantDep) -> list[JobRunOut]:
    await repo.get_job(session, tenant.id, job_id)  # 404 + tenant isolation
    return [JobRunOut.model_validate(r) for r in await repo.list_runs(session, job_id)]


# --------------------------------------------------------------------------------------
# Server-Sent Events
# --------------------------------------------------------------------------------------


def _sse(event: str, data: dict[str, Any], event_id: int | None = None) -> str:
    head = f"id: {event_id}\n" if event_id is not None else ""
    return f"{head}event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


async def _authenticate_short(api_key: str | None) -> Tenant:
    """Auth in its own short transaction so the stream does not pin a DB connection."""
    if not api_key:
        raise ProblemException(401, "Unauthorized", "missing X-API-Key header or api_key query")
    async with get_sessionmaker()() as session:
        tenant = await get_tenant_by_api_key(session, api_key)
    if tenant is None:
        raise ProblemException(401, "Unauthorized", "invalid API key")
    return tenant


async def _snapshot(tenant_id: uuid.UUID, job_id: uuid.UUID) -> dict[str, Any]:
    async with get_sessionmaker()() as session:
        job = await repo.get_job(session, tenant_id, job_id)
        return to_out(job).model_dump(mode="json")


@router.get("/{job_id}/events", response_class=StreamingResponse)
async def job_events(
    job_id: uuid.UUID,
    request: Request,
    settings: SettingsDep,
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
    api_key: Annotated[
        str | None, Query(description="For EventSource, which cannot set headers")
    ] = None,
) -> StreamingResponse:
    tenant = await _authenticate_short(x_api_key or api_key)
    first = await _snapshot(tenant.id, job_id)  # raises 404 before the stream starts
    max_seconds = settings.sse_max_seconds

    async def stream() -> AsyncIterator[str]:
        seq = 0
        yield "retry: 2000\n\n"
        yield _sse("snapshot", first, seq)
        if JobStatus(first["status"]) in TERMINAL_STATUSES:
            yield _sse("end", {"reason": "terminal"})
            return
        deadline = time.monotonic() + max_seconds
        last_status = first["status"]
        last_ping = time.monotonic()
        client = get_redis()
        pubsub = None
        if client is not None:
            try:
                pubsub = client.pubsub()
                await pubsub.subscribe(channel_for(tenant.id))
            except Exception as exc:
                log.warning("sse.redis_unavailable_polling", error=str(exc))
                pubsub = None
        try:
            while time.monotonic() < deadline:
                if await request.is_disconnected():
                    return
                changed: dict[str, Any] | None = None
                if pubsub is not None:
                    try:
                        msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    except Exception as exc:
                        log.warning("sse.redis_lost_polling", error=str(exc))
                        pubsub = None
                        continue
                    if msg and msg.get("type") == "message":
                        data = json.loads(msg["data"])
                        if data.get("job_id") == str(job_id):
                            changed = data
                else:
                    # Degraded mode: Redis is optional, so fall back to polling Postgres.
                    await asyncio.sleep(1.0)
                    snap = await _snapshot(tenant.id, job_id)
                    if snap["status"] != last_status:
                        changed = {"job_id": str(job_id), "status": snap["status"], "polled": True}
                if changed is not None:
                    seq += 1
                    last_status = changed["status"]
                    yield _sse("status", changed, seq)
                    if JobStatus(last_status) in TERMINAL_STATUSES:
                        seq += 1
                        yield _sse("snapshot", await _snapshot(tenant.id, job_id), seq)
                        yield _sse("end", {"reason": "terminal"})
                        return
                if time.monotonic() - last_ping > 15:
                    last_ping = time.monotonic()
                    yield ": keep-alive\n\n"
            yield _sse("end", {"reason": "timeout", "reconnect": True})
        finally:
            if pubsub is not None:
                try:
                    await pubsub.unsubscribe()
                    await pubsub.aclose()
                except Exception:  # noqa: S110
                    pass

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
