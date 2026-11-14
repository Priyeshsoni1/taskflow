"""Reaper: recovers jobs whose lease expired (crashed / partitioned workers)."""

from __future__ import annotations

import asyncio
import contextlib

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.config import Settings, get_settings
from taskflow.core.claim import Transition, apply_failure
from taskflow.db.engine import get_sessionmaker
from taskflow.infra.events import publish_many
from taskflow.infra.logging import get_logger
from taskflow.infra.metrics import LEASE_EXPIRED

log = get_logger(__name__)

LEASE_EXPIRED_ERROR = "lease expired (worker crash?)"


async def reap_expired_leases(
    sessionmaker: async_sessionmaker[AsyncSession] | None = None, limit: int = 200
) -> int:
    """One reaper pass. Returns the number of jobs recovered.

    The SELECT locks expired rows FOR UPDATE SKIP LOCKED, so several reapers can
    run safely. Locking also serialises us against a late heartbeat: the
    heartbeat's UPDATE waits for our commit, then re-checks ``status='running'``
    and no longer matches, so it cannot resurrect a lease we just revoked.
    """
    sm = sessionmaker or get_sessionmaker()
    transitions: list[Transition] = []
    async with sm() as session, session.begin():
        rows = (
            await session.execute(
                text(
                    """
                    SELECT id, tenant_id, type, attempts, max_attempts, locked_by,
                           backoff_base_seconds, backoff_max_seconds
                    FROM jobs
                    WHERE status = 'running' AND lease_expires_at < now()
                    ORDER BY lease_expires_at
                    LIMIT :limit
                    FOR UPDATE SKIP LOCKED
                    """
                ),
                {"limit": limit},
            )
        ).all()
        for r in rows:
            outcome = await apply_failure(
                session,
                job_id=r.id,
                tenant_id=r.tenant_id,
                attempts=r.attempts,
                max_attempts=r.max_attempts,
                backoff_base=r.backoff_base_seconds,
                backoff_max=r.backoff_max_seconds,
                error=LEASE_EXPIRED_ERROR,
                permanent=False,
                fence=None,
            )
            await session.execute(
                text(
                    """
                    UPDATE job_runs SET status = 'lost', finished_at = now(), error = :err,
                      duration_ms = CAST(EXTRACT(EPOCH FROM (now() - started_at)) * 1000 AS int)
                    WHERE job_id = :id AND attempt = :attempt AND status = 'running'
                    """
                ),
                {"id": r.id, "attempt": r.attempts, "err": LEASE_EXPIRED_ERROR},
            )
            transitions.extend(outcome.transitions)
            log.warning(
                "reaper.lease_expired",
                job_id=str(r.id),
                worker_id=r.locked_by,
                attempt=r.attempts,
                outcome=outcome.status,
            )
    if rows:
        LEASE_EXPIRED.inc(len(rows))
        await publish_many(transitions)
    return len(rows)


async def mark_stale_workers(
    lease_seconds: float, sessionmaker: async_sessionmaker[AsyncSession] | None = None
) -> int:
    """Workers silent for 3x the lease are offline (their jobs are reaped anyway)."""
    sm = sessionmaker or get_sessionmaker()
    async with sm() as session, session.begin():
        result = await session.execute(
            text(
                """
                UPDATE workers SET status = 'offline'
                WHERE status <> 'offline'
                  AND last_heartbeat_at < now() - make_interval(secs => :limit)
                """
            ),
            {"limit": float(lease_seconds * 3)},
        )
        # Serverless ticks create short-lived workers; keep the table small.
        await session.execute(
            text(
                """
                DELETE FROM workers
                WHERE status = 'offline' AND last_heartbeat_at < now() - interval '1 day'
                """
            )
        )
        return int(result.rowcount or 0)  # type: ignore[attr-defined]


async def reap_once(settings: Settings | None = None) -> int:
    settings = settings or get_settings()
    recovered = await reap_expired_leases()
    await mark_stale_workers(settings.lease_seconds)
    return recovered


async def run_reaper(stop: asyncio.Event, settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    log.info("reaper.started", interval=settings.reaper_interval)
    while not stop.is_set():
        try:
            await reap_once(settings)
        except Exception as exc:
            log.exception("reaper.loop_error", error=str(exc))
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=settings.reaper_interval)
    log.info("reaper.stopped")
