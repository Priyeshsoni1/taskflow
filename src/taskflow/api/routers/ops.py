"""Operational endpoints: workers, stats, health, metrics, task catalog, ticks."""

from __future__ import annotations

import contextlib
import time
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from taskflow.api.deps import SessionDep, SettingsDep, TenantDep, require_cron_secret
from taskflow.db.engine import get_sessionmaker
from taskflow.db.repositories.jobs import queue_depth
from taskflow.infra.metrics import QUEUE_DEPTH, WORKERS_ACTIVE
from taskflow.infra.redis import redis_ping
from taskflow.runtime import run_tick
from taskflow.schemas.jobs import TaskInfo
from taskflow.schemas.other import StatsOut, TickOut, TimeseriesPoint, WorkerOut
from taskflow.tasks import registered_tasks

router = APIRouter(tags=["ops"])


@router.get("/v1/tasks", response_model=list[TaskInfo])
async def list_tasks() -> list[TaskInfo]:
    """Handlers this deployment can run (the dashboard uses it to build forms)."""
    return [
        TaskInfo(
            name=t.name,
            description=t.description,
            example=t.example,
            payload_schema=t.payload_model.model_json_schema() if t.payload_model else None,
        )
        for t in registered_tasks()
    ]


@router.get("/v1/workers", response_model=list[WorkerOut])
async def list_workers(session: SessionDep, _tenant: TenantDep) -> list[WorkerOut]:
    rows = await session.execute(
        text(
            """
            SELECT w.id, w.started_at, w.last_heartbeat_at, w.status, w.concurrency,
                   (SELECT count(*) FROM jobs j WHERE j.locked_by = w.id
                      AND j.status = 'running') AS running_jobs
            FROM workers w
            WHERE w.status <> 'offline' OR w.last_heartbeat_at > now() - interval '1 hour'
            ORDER BY w.status = 'offline', w.last_heartbeat_at DESC
            LIMIT 100
            """
        )
    )
    return [WorkerOut.model_validate(dict(r._mapping)) for r in rows]


@router.get("/v1/stats", response_model=StatsOut)
async def stats(session: SessionDep, tenant: TenantDep) -> StatsOut:
    depth = await queue_depth(session, tenant.id)
    runs = (
        await session.execute(
            text(
                """
                SELECT
                  count(*) FILTER (WHERE r.status = 'succeeded') AS ok,
                  count(*) FILTER (WHERE r.status IN ('failed', 'lost')) AS bad,
                  percentile_cont(0.5) WITHIN GROUP (ORDER BY r.duration_ms)
                    FILTER (WHERE r.status = 'succeeded') AS p50,
                  percentile_cont(0.95) WITHIN GROUP (ORDER BY r.duration_ms)
                    FILTER (WHERE r.status = 'succeeded') AS p95
                FROM job_runs r JOIN jobs j ON j.id = r.job_id
                WHERE j.tenant_id = :t AND r.finished_at > now() - interval '5 minutes'
                """
            ),
            {"t": tenant.id},
        )
    ).one()
    lag = (
        await session.execute(
            text(
                """
                SELECT percentile_cont(0.95) WITHIN GROUP (
                  ORDER BY EXTRACT(EPOCH FROM (started_at - run_at)) * 1000)
                FROM jobs
                WHERE tenant_id = :t AND started_at > now() - interval '5 minutes'
                  AND started_at >= run_at
                """
            ),
            {"t": tenant.id},
        )
    ).scalar()
    online = (
        await session.execute(
            text(
                "SELECT count(*) FROM workers WHERE status <> 'offline' "
                "AND last_heartbeat_at > now() - interval '2 minutes'"
            )
        )
    ).scalar_one()
    return StatsOut(
        queue_depth=depth,
        throughput_per_min=round(runs.ok / 5.0, 2),
        completed_last_5m=runs.ok,
        failed_attempts_last_5m=runs.bad,
        duration_p50_ms=None if runs.p50 is None else round(float(runs.p50), 2),
        duration_p95_ms=None if runs.p95 is None else round(float(runs.p95), 2),
        lag_p95_ms=None if lag is None else round(float(lag), 2),
        workers_online=int(online),
    )


@router.get("/v1/stats/timeseries", response_model=list[TimeseriesPoint])
async def timeseries(
    session: SessionDep,
    tenant: TenantDep,
    minutes: Annotated[int, Query(ge=5, le=240)] = 30,
) -> list[TimeseriesPoint]:
    rows = await session.execute(
        text(
            """
            WITH buckets AS (
              SELECT generate_series(
                date_trunc('minute', now()) - make_interval(mins => :m - 1),
                date_trunc('minute', now()), interval '1 minute') AS minute
            ),
            runs AS (
              SELECT date_trunc('minute', r.finished_at) AS minute, r.status
              FROM job_runs r JOIN jobs j ON j.id = r.job_id
              WHERE j.tenant_id = :t
                AND r.finished_at >= date_trunc('minute', now()) - make_interval(mins => :m - 1)
            ),
            dead AS (
              SELECT date_trunc('minute', finished_at) AS minute FROM jobs
              WHERE tenant_id = :t AND status = 'dead'
                AND finished_at >= date_trunc('minute', now()) - make_interval(mins => :m - 1)
            )
            SELECT b.minute,
              (SELECT count(*) FROM runs WHERE runs.minute = b.minute
                 AND runs.status = 'succeeded') AS succeeded,
              (SELECT count(*) FROM runs WHERE runs.minute = b.minute
                 AND runs.status IN ('failed', 'lost')) AS failed,
              (SELECT count(*) FROM dead WHERE dead.minute = b.minute) AS dead
            FROM buckets b ORDER BY b.minute
            """
        ),
        {"t": tenant.id, "m": minutes},
    )
    return [TimeseriesPoint.model_validate(dict(r._mapping)) for r in rows]


@router.post("/v1/tick", response_model=TickOut)
async def user_tick(_tenant: TenantDep, settings: SettingsDep) -> TickOut:
    """Process the queue for a few seconds (serverless demo button)."""
    return await run_tick(settings.tick_user_max_seconds, settings)


@router.api_route(
    "/internal/tick",
    methods=["GET", "POST"],
    response_model=TickOut,
    dependencies=[Depends(require_cron_secret)],
    include_in_schema=False,
)
async def cron_tick(settings: SettingsDep) -> TickOut:
    """Invoked by Vercel Cron / an external cron in serverless deployments."""
    return await run_tick(settings.tick_max_seconds, settings)


@router.get("/healthz", tags=["health"])
async def healthz() -> dict[str, str]:
    """Liveness: the process is up and the event loop responds."""
    return {"status": "ok"}


@router.get("/readyz", tags=["health"])
async def readyz(settings: SettingsDep) -> JSONResponse:
    """Readiness: Postgres is required; Redis is reported but optional by design."""
    checks: dict[str, Any] = {}
    try:
        async with get_sessionmaker()() as session:
            await session.execute(text("SELECT 1"))
        checks["database"] = "ok"
    except Exception as exc:
        checks["database"] = f"error: {type(exc).__name__}"
    if settings.redis_url:
        checks["redis"] = "ok" if await redis_ping() else "degraded"
    else:
        checks["redis"] = "disabled"
    ready = checks["database"] == "ok"
    return JSONResponse(
        {"status": "ready" if ready else "not_ready", "checks": checks},
        status_code=200 if ready else 503,
    )


_last_refresh = 0.0


async def refresh_gauges(force: bool = False) -> None:
    """Queue depth is read from Postgres at scrape time (cached a few seconds).

    Computing it on scrape keeps it correct in every deployment mode, including
    serverless, where a background refresher would not survive.
    """
    global _last_refresh
    from taskflow.config import get_settings

    if not force and time.monotonic() - _last_refresh < get_settings().queue_depth_refresh_seconds:
        return
    async with get_sessionmaker()() as session:
        for status, count in (await queue_depth(session)).items():
            QUEUE_DEPTH.labels(status).set(count)
        active = (
            await session.execute(
                text(
                    "SELECT count(*) FROM workers WHERE status <> 'offline' "
                    "AND last_heartbeat_at > now() - interval '2 minutes'"
                )
            )
        ).scalar_one()
        WORKERS_ACTIVE.set(int(active))
    _last_refresh = time.monotonic()


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    # Metrics must render even if the DB is down.
    with contextlib.suppress(Exception):
        await refresh_gauges()
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/demo/config", include_in_schema=False)
async def demo_config(settings: SettingsDep) -> dict[str, Any]:
    return {
        "demo_api_key": settings.demo_api_key,
        "embedded_workers": settings.embedded_workers,
        "env": settings.env,
    }
