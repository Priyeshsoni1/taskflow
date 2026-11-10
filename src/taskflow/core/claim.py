"""Claiming, leasing, heartbeating and completing jobs.

This module is the concurrency core of TaskFlow. Every function takes an
``AsyncSession`` that is already inside a transaction; the caller decides the
transaction boundary.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.core.backoff import backoff_seconds
from taskflow.core.dependencies import cascade_cancel, unblock_dependents

# (job_id, tenant_id, new_status) tuples to publish as events after commit.
Transition = tuple[uuid.UUID, uuid.UUID, str]


@dataclass(frozen=True)
class ClaimedJob:
    id: uuid.UUID
    tenant_id: uuid.UUID
    type: str
    payload: dict[str, Any]
    attempt: int  # 1-based attempt number of *this* execution (the fencing token)
    max_attempts: int
    timeout_seconds: int
    backoff_base_seconds: int
    backoff_max_seconds: int
    run_at: datetime
    started_at: datetime
    run_id: int


@dataclass
class Outcome:
    applied: bool  # False => fenced out (lease lost), nothing was written
    status: str  # succeeded | failed (retry scheduled) | dead | fenced
    transitions: list[Transition] = field(default_factory=list)
    retry_at: datetime | None = None


# --------------------------------------------------------------------------------------
# 5.1 Claim
# --------------------------------------------------------------------------------------
#
# Why this is safe with N workers:
#   * FOR UPDATE ... SKIP LOCKED: each worker locks the candidate rows it selected
#     and *skips* rows already locked by another worker's in-flight claim instead
#     of waiting on them. Two workers can never return the same row, and nobody
#     blocks behind a slow claimer (unlike plain FOR UPDATE, which serialises).
#   * The UPDATE flips status to 'running' in the same statement, so once the
#     transaction commits the row is no longer claimable at all.
#
# Why the per-tenant max_concurrency check is approximate:
#   The correlated count(*) of 'running' rows is evaluated against the
#   statement snapshot. Two workers claiming at the same instant both see, say,
#   9/10 running and can both claim one more job for that tenant; within one
#   batch every candidate row also sees the same count. The overshoot is bounded
#   by (batch size x concurrent claimers) and disappears on the next claim cycle.
#   Making it exact would need a per-tenant lock (serialising all claims of a
#   tenant) or a counter row updated on every start/finish (a hot row). For a
#   fairness limit, a small, bounded, self-correcting overshoot is the better
#   trade-off than a global bottleneck.
CLAIM_SQL = text(
    """
    WITH next AS (
      SELECT j.id FROM jobs j
      JOIN tenants t ON t.id = j.tenant_id
      WHERE j.status IN ('pending', 'failed') AND j.run_at <= now()
        AND (SELECT count(*) FROM jobs r
             WHERE r.tenant_id = j.tenant_id AND r.status = 'running') < t.max_concurrency
      ORDER BY j.priority DESC, j.run_at
      LIMIT :batch
      FOR UPDATE OF j SKIP LOCKED
    ),
    claimed AS (
      UPDATE jobs SET status = 'running', locked_by = :worker_id,
        lease_expires_at = now() + make_interval(secs => :lease_secs),
        attempts = attempts + 1, started_at = now(), updated_at = now()
      FROM next WHERE jobs.id = next.id
      RETURNING jobs.*
    ),
    -- One job_runs row per attempt (audit trail), written in the same statement
    -- so claim + history cost a single round trip.
    runs AS (
      INSERT INTO job_runs (job_id, attempt, worker_id, status, started_at)
      SELECT c.id, c.attempts, :worker_id, 'running', c.started_at FROM claimed c
      RETURNING job_id, id
    )
    SELECT c.id, c.tenant_id, c.type, c.payload, c.attempts, c.max_attempts,
           c.timeout_seconds, c.backoff_base_seconds, c.backoff_max_seconds,
           c.run_at, c.started_at, runs.id AS run_id
    FROM claimed c JOIN runs ON runs.job_id = c.id
    ORDER BY c.priority DESC, c.run_at
    """
)


async def claim_jobs(
    session: AsyncSession, worker_id: str, batch: int, lease_secs: float
) -> list[ClaimedJob]:
    if batch <= 0:
        return []
    rows = (
        await session.execute(
            CLAIM_SQL, {"batch": batch, "worker_id": worker_id, "lease_secs": float(lease_secs)}
        )
    ).all()
    return [
        ClaimedJob(
            id=r.id,
            tenant_id=r.tenant_id,
            type=r.type,
            payload=r.payload or {},
            attempt=r.attempts,
            max_attempts=r.max_attempts,
            timeout_seconds=r.timeout_seconds,
            backoff_base_seconds=r.backoff_base_seconds,
            backoff_max_seconds=r.backoff_max_seconds,
            run_at=r.run_at,
            started_at=r.started_at,
            run_id=r.run_id,
        )
        for r in rows
    ]


# --------------------------------------------------------------------------------------
# 5.2 Heartbeat
# --------------------------------------------------------------------------------------


async def heartbeat(session: AsyncSession, worker_id: str, lease_secs: float) -> int:
    """Extend the lease of every job this worker is running. Returns rows touched.

    The ``status = 'running'`` predicate matters: if the reaper already took a
    job back, the heartbeat must not resurrect the lease.
    """
    result = await session.execute(
        text(
            """
            UPDATE jobs SET lease_expires_at = now() + make_interval(secs => :lease)
            WHERE locked_by = :me AND status = 'running'
            """
        ),
        {"me": worker_id, "lease": float(lease_secs)},
    )
    await session.execute(
        text(
            """
            UPDATE workers SET last_heartbeat_at = now(),
                   status = CASE WHEN status = 'offline' THEN 'online' ELSE status END
            WHERE id = :me
            """
        ),
        {"me": worker_id},
    )
    return int(result.rowcount or 0)  # type: ignore[attr-defined]


# --------------------------------------------------------------------------------------
# 5.3 Completion with fencing
# --------------------------------------------------------------------------------------
#
# The fencing predicate is (locked_by = me AND status = 'running' AND attempts = my
# attempt). If our lease expired and the reaper re-queued the job (and maybe another
# worker - or even we ourselves - claimed it again as a new attempt), the predicate
# no longer matches and the UPDATE touches 0 rows. A "zombie" worker that was
# paused (GC, network partition, laptop lid) can therefore never overwrite the
# state written by the current owner. ``attempts`` acts as a monotonically
# increasing fencing token, so even the same worker id cannot complete an
# attempt it no longer owns.
FENCE = "id = :id AND locked_by = :me AND status = 'running' AND attempts = :attempt"


async def _finish_run(session: AsyncSession, run_id: int, status: str, error: str | None) -> None:
    await session.execute(
        text(
            """
            UPDATE job_runs SET status = :status, finished_at = now(), error = :error,
              duration_ms = CAST(EXTRACT(EPOCH FROM (now() - started_at)) * 1000 AS int)
            WHERE id = :run_id
            """
        ),
        {"status": status, "error": error, "run_id": run_id},
    )


async def complete_success(
    session: AsyncSession, job: ClaimedJob, worker_id: str, result: dict[str, Any]
) -> Outcome:
    # Statement 1: fenced job update + attempt history in a single round trip. The
    # job_runs update only fires if the fenced update matched (EXISTS on the CTE).
    applied = (
        await session.execute(
            text(
                f"""
                WITH done AS (
                  UPDATE jobs SET status = 'succeeded', result = CAST(:result AS jsonb),
                    last_error = NULL, locked_by = NULL, lease_expires_at = NULL,
                    finished_at = now(), updated_at = now()
                  WHERE {FENCE}
                  RETURNING id
                ), run AS (
                  UPDATE job_runs SET status = 'succeeded', finished_at = now(), error = NULL,
                    duration_ms = CAST(EXTRACT(EPOCH FROM (now() - started_at)) * 1000 AS int)
                  WHERE id = :run_id AND EXISTS (SELECT 1 FROM done)
                  RETURNING id
                )
                SELECT count(*) FROM done
                """
            ),
            {
                "id": job.id,
                "me": worker_id,
                "attempt": job.attempt,
                "run_id": job.run_id,
                "result": json.dumps(result, default=str),
            },
        )
    ).scalar_one()
    if not applied:
        return Outcome(applied=False, status="fenced")
    transitions: list[Transition] = [(job.id, job.tenant_id, "succeeded")]
    # Statement 2+: unblock dependents in the *same* transaction, so a crash can never
    # leave a succeeded parent with children stuck in 'blocked'.
    #
    # This must NOT be folded into statement 1. A child submitted concurrently holds
    # FOR SHARE on this parent row; our UPDATE waits for it, but a sub-select in the
    # same statement would still use the snapshot taken *before* the wait and miss
    # the new dependency row. A separate statement gets a fresh snapshot.
    for child_id, tenant_id in await unblock_dependents(session, job.id):
        transitions.append((child_id, tenant_id, "pending"))
    return Outcome(applied=True, status="succeeded", transitions=transitions)


async def apply_failure(
    session: AsyncSession,
    *,
    job_id: uuid.UUID,
    tenant_id: uuid.UUID,
    attempts: int,
    max_attempts: int,
    backoff_base: int,
    backoff_max: int,
    error: str,
    permanent: bool,
    fence: dict[str, Any] | None,
) -> Outcome:
    """5.4 retry/backoff, shared by workers (fenced) and the reaper (row already locked)."""
    retry = not permanent and attempts < max_attempts
    where = FENCE if fence is not None else "id = :id AND status = 'running'"
    params: dict[str, Any] = {"id": job_id, "error": error[:4000], **(fence or {})}
    if retry:
        delay = backoff_seconds(attempts, backoff_base, backoff_max)
        params["delay"] = delay
        sql = f"""
            UPDATE jobs SET status = 'failed', last_error = :error,
              run_at = now() + make_interval(secs => :delay),
              locked_by = NULL, lease_expires_at = NULL, updated_at = now()
            WHERE {where}
            RETURNING run_at
        """
    else:
        sql = f"""
            UPDATE jobs SET status = 'dead', last_error = :error,
              locked_by = NULL, lease_expires_at = NULL,
              finished_at = now(), updated_at = now()
            WHERE {where}
            RETURNING run_at
        """
    row = (await session.execute(text(sql), params)).first()
    if row is None:
        return Outcome(applied=False, status="fenced")
    if retry:
        return Outcome(
            applied=True,
            status="failed",
            transitions=[(job_id, tenant_id, "failed")],
            retry_at=row[0],
        )
    transitions: list[Transition] = [(job_id, tenant_id, "dead")]
    for child_id, child_tenant in await cascade_cancel(
        session, job_id, f"dependency {job_id} is dead"
    ):
        transitions.append((child_id, child_tenant, "cancelled"))
    return Outcome(applied=True, status="dead", transitions=transitions)


async def complete_failure(
    session: AsyncSession,
    job: ClaimedJob,
    worker_id: str,
    error: str,
    *,
    permanent: bool = False,
) -> Outcome:
    outcome = await apply_failure(
        session,
        job_id=job.id,
        tenant_id=job.tenant_id,
        attempts=job.attempt,
        max_attempts=job.max_attempts,
        backoff_base=job.backoff_base_seconds,
        backoff_max=job.backoff_max_seconds,
        error=error,
        permanent=permanent,
        fence={"me": worker_id, "attempt": job.attempt},
    )
    if outcome.applied:
        await _finish_run(session, job.run_id, "failed", error[:4000])
    return outcome


# --------------------------------------------------------------------------------------
# 5.10 Release on graceful shutdown
# --------------------------------------------------------------------------------------


async def release_jobs(session: AsyncSession, worker_id: str) -> list[Transition]:
    """Hand unfinished jobs back to the queue without charging an attempt."""
    rows = (
        await session.execute(
            text(
                """
                UPDATE jobs SET status = 'pending', attempts = GREATEST(attempts - 1, 0),
                  locked_by = NULL, lease_expires_at = NULL, started_at = NULL,
                  updated_at = now()
                WHERE locked_by = :me AND status = 'running'
                RETURNING id, tenant_id, attempts + 1 AS released_attempt
                """
            ),
            {"me": worker_id},
        )
    ).all()
    if rows:
        await session.execute(
            text(
                """
                UPDATE job_runs SET status = 'released', finished_at = now(),
                  error = 'released on graceful shutdown',
                  duration_ms = CAST(EXTRACT(EPOCH FROM (now() - started_at)) * 1000 AS int)
                WHERE worker_id = :me AND status = 'running' AND job_id = ANY(:ids)
                """
            ),
            {"me": worker_id, "ids": [r.id for r in rows]},
        )
    return [(r.id, r.tenant_id, "pending") for r in rows]
