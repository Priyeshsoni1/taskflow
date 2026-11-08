"""Job persistence: create (idempotent, with dependencies), query, cancel, retry."""

from __future__ import annotations

import base64
import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import and_, func, select, text, tuple_
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.core.claim import Transition
from taskflow.core.dependencies import CycleError, cascade_cancel, find_cycle, topological_order
from taskflow.core.idempotency import IdempotencyConflict, ensure_same_request
from taskflow.db.models import Job, JobDependency, JobRun, JobStatus
from taskflow.errors import Conflict, InvalidRequest, NotFound, UnknownTaskType
from taskflow.schemas.jobs import BatchJobItem, JobCreate
from taskflow.tasks import PayloadError, validate_payload


@dataclass
class CreatedJob:
    job: Job
    created: bool
    depends_on: list[uuid.UUID]


def _validated_payload(job_type: str, payload: dict[str, Any]) -> dict[str, Any]:
    try:
        return validate_payload(job_type, payload)
    except KeyError as exc:
        raise UnknownTaskType(f"no handler registered for job type {job_type!r}") from exc
    except PayloadError as exc:
        raise InvalidRequest(f"invalid payload for {job_type!r}: {exc}") from exc


async def _initial_status(
    session: AsyncSession, tenant_id: uuid.UUID, depends_on: Sequence[uuid.UUID]
) -> JobStatus:
    """``pending`` if every dependency already succeeded, otherwise ``blocked``.

    Parents are locked FOR SHARE until our transaction commits. A parent that is
    finishing concurrently must take a row lock to flip its status, so it waits
    for us; its unblock step then runs *after* our commit and sees our new
    dependency row. Without the lock, a parent could succeed between our status
    check and our commit and the child would stay blocked forever.
    """
    if not depends_on:
        return JobStatus.PENDING
    rows = (
        await session.execute(
            select(Job.id, Job.status)
            .where(Job.tenant_id == tenant_id, Job.id.in_(depends_on))
            .order_by(Job.id)
            .with_for_update(read=True)
        )
    ).all()
    found = {r.id: r.status for r in rows}
    missing = [str(d) for d in depends_on if d not in found]
    if missing:
        raise InvalidRequest("unknown dependency job ids", missing=missing)
    doomed = [str(i) for i, s in found.items() if s in (JobStatus.DEAD, JobStatus.CANCELLED)]
    if doomed:
        raise Conflict("dependencies are dead or cancelled and can never succeed", jobs=doomed)
    if all(s == JobStatus.SUCCEEDED for s in found.values()):
        return JobStatus.PENDING
    return JobStatus.BLOCKED


async def create_job(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    spec: JobCreate,
    idempotency_key: str | None = None,
    *,
    schedule_id: uuid.UUID | None = None,
    extra_depends_on: Sequence[uuid.UUID] = (),
) -> CreatedJob:
    payload = _validated_payload(spec.type, spec.payload)
    depends_on = list(dict.fromkeys([*spec.depends_on, *extra_depends_on]))

    if idempotency_key:
        existing = await get_by_idempotency_key(session, tenant_id, idempotency_key)
        if existing is not None:
            return await _replay(session, existing, spec.type, payload)

    status = await _initial_status(session, tenant_id, depends_on)
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "tenant_id": tenant_id,
        "type": spec.type,
        "payload": payload,
        "priority": spec.priority,
        "status": status,
        "max_attempts": spec.max_attempts,
        "timeout_seconds": spec.timeout_seconds,
        "backoff_base_seconds": spec.backoff_base_seconds,
        "backoff_max_seconds": spec.backoff_max_seconds,
        "idempotency_key": idempotency_key,
        "schedule_id": schedule_id,
    }
    # Use the database clock for relative delays so app/DB clock skew is irrelevant.
    if spec.run_at is not None:
        values["run_at"] = spec.run_at
    elif spec.delay_seconds:
        values["run_at"] = func.now() + timedelta(seconds=spec.delay_seconds)

    stmt = (
        pg_insert(Job)
        .values(**values)
        .on_conflict_do_nothing(constraint="uq_jobs_tenant_idempotency")
        .returning(Job)
    )
    job = (await session.scalars(stmt)).first()
    if job is None:
        # Lost a race with a concurrent request carrying the same key.
        existing = await get_by_idempotency_key(session, tenant_id, idempotency_key or "")
        if existing is None:  # pragma: no cover - would mean the unique index lied
            raise Conflict("idempotency race could not be resolved")
        return await _replay(session, existing, spec.type, payload)

    if depends_on:
        await session.execute(
            pg_insert(JobDependency).values(
                [{"job_id": job.id, "depends_on_job_id": d} for d in depends_on]
            )
        )
    return CreatedJob(job=job, created=True, depends_on=depends_on)


async def _replay(
    session: AsyncSession, existing: Job, job_type: str, payload: dict[str, Any]
) -> CreatedJob:
    try:
        ensure_same_request(existing, job_type, payload)
    except IdempotencyConflict as exc:
        raise Conflict(str(exc)) from exc
    return CreatedJob(
        job=existing, created=False, depends_on=await get_dependencies(session, existing.id)
    )


async def create_batch(
    session: AsyncSession, tenant_id: uuid.UUID, items: Sequence[BatchJobItem]
) -> list[CreatedJob]:
    """Create up to N jobs atomically. Items may depend on each other via ``ref``.

    Intra-batch references are the only way to express a *new* cycle (a job can
    only depend on already existing jobs otherwise), so this is where cycle
    detection is enforced.
    """
    refs: dict[str, int] = {}
    for idx, item in enumerate(items):
        if item.ref is not None:
            if item.ref in refs:
                raise InvalidRequest(f"duplicate ref {item.ref!r} in batch")
            refs[item.ref] = idx
    graph: dict[int, list[int]] = {}
    for idx, item in enumerate(items):
        deps: list[int] = []
        for ref in item.depends_on_refs:
            if ref not in refs:
                raise InvalidRequest(f"depends_on_refs references unknown ref {ref!r}")
            deps.append(refs[ref])
        graph[idx] = deps
    cycle = find_cycle(graph)
    if cycle is not None:
        named = [items[i].ref or f"#{i}" for i in cycle]
        raise InvalidRequest(str(CycleError(named)), cycle=named)

    created: dict[int, CreatedJob] = {}
    for idx in topological_order(graph):
        item = items[idx]
        extra = [created[d].job.id for d in graph[idx]]
        created[idx] = await create_job(
            session, tenant_id, item, item.idempotency_key, extra_depends_on=extra
        )
    return [created[i] for i in range(len(items))]


async def get_by_idempotency_key(
    session: AsyncSession, tenant_id: uuid.UUID, key: str
) -> Job | None:
    return (
        await session.scalars(
            select(Job).where(Job.tenant_id == tenant_id, Job.idempotency_key == key)
        )
    ).first()


async def get_job(session: AsyncSession, tenant_id: uuid.UUID, job_id: uuid.UUID) -> Job:
    job = (
        await session.scalars(select(Job).where(Job.tenant_id == tenant_id, Job.id == job_id))
    ).first()
    if job is None:
        raise NotFound(f"job {job_id} not found")
    return job


async def get_dependencies(session: AsyncSession, job_id: uuid.UUID) -> list[uuid.UUID]:
    rows = await session.scalars(
        select(JobDependency.depends_on_job_id).where(JobDependency.job_id == job_id)
    )
    return list(rows)


async def get_dependencies_bulk(
    session: AsyncSession, job_ids: Sequence[uuid.UUID]
) -> dict[uuid.UUID, list[uuid.UUID]]:
    out: dict[uuid.UUID, list[uuid.UUID]] = {}
    if not job_ids:
        return out
    rows = await session.execute(
        select(JobDependency.job_id, JobDependency.depends_on_job_id).where(
            JobDependency.job_id.in_(job_ids)
        )
    )
    for child, parent in rows:
        out.setdefault(child, []).append(parent)
    return out


# --------------------------------------------------------------------------------------
# Keyset pagination
# --------------------------------------------------------------------------------------
# OFFSET pagination re-scans skipped rows and returns duplicates/gaps while new
# jobs are inserted. A (created_at, id) cursor walks the composite index
# ix_jobs_tenant_created and is stable under concurrent inserts.


def encode_cursor(created_at: datetime, job_id: uuid.UUID) -> str:
    raw = json.dumps([created_at.isoformat(), str(job_id)]).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        ts, jid = json.loads(base64.urlsafe_b64decode(padded))
        return datetime.fromisoformat(ts), uuid.UUID(jid)
    except Exception as exc:
        raise InvalidRequest("malformed cursor") from exc


async def list_jobs(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    *,
    status: Sequence[JobStatus] | None = None,
    job_type: str | None = None,
    created_after: datetime | None = None,
    cursor: str | None = None,
    limit: int = 50,
) -> tuple[list[Job], str | None]:
    conditions = [Job.tenant_id == tenant_id]
    if status:
        conditions.append(Job.status.in_(list(status)))
    if job_type:
        conditions.append(Job.type == job_type)
    if created_after:
        conditions.append(Job.created_at > created_after)
    if cursor:
        c_ts, c_id = decode_cursor(cursor)
        conditions.append(tuple_(Job.created_at, Job.id) < tuple_(c_ts, c_id))
    rows = list(
        await session.scalars(
            select(Job)
            .where(and_(*conditions))
            .order_by(Job.created_at.desc(), Job.id.desc())
            .limit(limit + 1)
        )
    )
    next_cursor = None
    if len(rows) > limit:
        rows = rows[:limit]
        next_cursor = encode_cursor(rows[-1].created_at, rows[-1].id)
    return rows, next_cursor


async def list_runs(session: AsyncSession, job_id: uuid.UUID) -> list[JobRun]:
    return list(
        await session.scalars(
            select(JobRun).where(JobRun.job_id == job_id).order_by(JobRun.attempt, JobRun.id)
        )
    )


# --------------------------------------------------------------------------------------
# Cancel / retry
# --------------------------------------------------------------------------------------

CANCELLABLE = (JobStatus.PENDING, JobStatus.BLOCKED, JobStatus.FAILED)
RETRYABLE = (JobStatus.DEAD, JobStatus.CANCELLED)


async def cancel_job(
    session: AsyncSession, tenant_id: uuid.UUID, job_id: uuid.UUID
) -> tuple[Job, list[Transition]]:
    """Cancel a job that has not started (pending/blocked, or failed awaiting retry).

    Running jobs are not cancellable: we cannot safely interrupt arbitrary
    handler side effects, so the API is explicit about it (409).
    """
    job = (
        await session.scalars(
            select(Job).where(Job.tenant_id == tenant_id, Job.id == job_id).with_for_update()
        )
    ).first()
    if job is None:
        raise NotFound(f"job {job_id} not found")
    if job.status not in CANCELLABLE:
        raise Conflict(
            f"job is {job.status.value}; only pending, blocked or failed jobs can be cancelled",
            current_status=job.status.value,
        )
    job.status = JobStatus.CANCELLED
    job.finished_at = func.now()
    job.updated_at = func.now()
    job.last_error = "cancelled by user"
    await session.flush()
    await session.refresh(job)
    transitions: list[Transition] = [(job.id, job.tenant_id, "cancelled")]
    for cid, ctenant in await cascade_cancel(session, job.id, f"dependency {job.id} cancelled"):
        transitions.append((cid, ctenant, "cancelled"))
    return job, transitions


async def retry_job(
    session: AsyncSession, tenant_id: uuid.UUID, job_id: uuid.UUID
) -> tuple[Job, list[Transition]]:
    job = (
        await session.scalars(
            select(Job).where(Job.tenant_id == tenant_id, Job.id == job_id).with_for_update()
        )
    ).first()
    if job is None:
        raise NotFound(f"job {job_id} not found")
    if job.status not in RETRYABLE:
        raise Conflict(
            f"job is {job.status.value}; only dead or cancelled jobs can be retried",
            current_status=job.status.value,
        )
    deps = await get_dependencies(session, job.id)
    new_status = await _initial_status(session, tenant_id, deps)
    await session.execute(
        text(
            """
            UPDATE jobs SET status = CAST(:status AS job_status), attempts = 0, run_at = now(),
              result = NULL, finished_at = NULL, started_at = NULL, locked_by = NULL,
              lease_expires_at = NULL, updated_at = now()
            WHERE id = :id
            """
        ),
        {"status": new_status.value, "id": job.id},
    )
    await session.refresh(job)
    return job, [(job.id, job.tenant_id, new_status.value)]


async def queue_depth(session: AsyncSession, tenant_id: uuid.UUID | None = None) -> dict[str, int]:
    stmt = select(Job.status, func.count()).group_by(Job.status)
    if tenant_id is not None:
        stmt = stmt.where(Job.tenant_id == tenant_id)
    counts = {s.value: 0 for s in JobStatus}
    for status, count in await session.execute(stmt):
        counts[status.value] = int(count)
    return counts


__all__ = [
    "CreatedJob",
    "cancel_job",
    "create_batch",
    "create_job",
    "decode_cursor",
    "encode_cursor",
    "get_job",
    "list_jobs",
    "list_runs",
    "queue_depth",
    "retry_job",
]
