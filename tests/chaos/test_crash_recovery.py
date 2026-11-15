"""Chaos: a worker dies mid-job without any cleanup; the system must recover."""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any

import httpx

from taskflow.config import get_settings
from taskflow.reaper.reaper import mark_stale_workers, reap_expired_leases, run_reaper
from taskflow.worker.runner import Worker
from tests.conftest import fetch_job, job_status, sql, wait_for


async def hard_kill(worker: Worker, run_task: asyncio.Task[None]) -> None:
    """Simulate `kill -9`: tasks vanish, no release, no status update, no heartbeat.

    We cancel the heartbeat and the in-flight handler tasks first and neuter the
    graceful path, so nothing is written back to the database.
    """

    async def no_shutdown(grace: float) -> None:
        return None

    worker.shutdown = no_shutdown  # type: ignore[method-assign]
    await worker._heartbeat.stop()
    for task in list(worker._inflight):
        task.cancel()
    run_task.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await run_task
    await asyncio.gather(*worker._inflight, return_exceptions=True)


async def test_crashed_worker_job_is_recovered_by_reaper(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    r = await client.post(
        "/v1/jobs",
        json={
            "type": "sleep",
            "payload": {"seconds": 1},
            "backoff_base_seconds": 1,
            "backoff_max_seconds": 1,
        },
        headers=tenant["headers"],
    )
    job_id = r.json()["id"]
    victim = Worker(get_settings())
    victim_task = asyncio.create_task(victim.run())
    await wait_for(lambda: _is(job_id, "running"))
    await hard_kill(victim, victim_task)

    row = await fetch_job(job_id)
    assert row["status"] == "running" and row["locked_by"] == victim.id  # orphaned

    stop = asyncio.Event()
    reaper = asyncio.create_task(
        run_reaper(stop, get_settings().model_copy(update={"reaper_interval": 0.2}))
    )
    rescuer = workers()
    await wait_for(lambda: _is(job_id, "succeeded"), timeout=20)
    stop.set()
    await reaper

    final = await fetch_job(job_id)
    assert final["attempts"] == 2 and final["locked_by"] is None
    runs = await sql(
        "SELECT attempt, worker_id, status, error FROM job_runs "
        "WHERE job_id = :id ORDER BY attempt",
        id=job_id,
    )
    assert [(r["attempt"], r["status"]) for r in runs] == [(1, "lost"), (2, "succeeded")]
    assert runs[0]["worker_id"] == victim.id and "lease expired" in runs[0]["error"]
    assert runs[1]["worker_id"] == rescuer.id


async def _is(job_id: str, status: str) -> bool:
    return await job_status(job_id) == status


async def test_reaper_moves_job_to_dead_when_attempts_exhausted(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    r = await client.post(
        "/v1/jobs", json={"type": "sleep", "max_attempts": 1}, headers=tenant["headers"]
    )
    job_id = r.json()["id"]
    await sql(
        "UPDATE jobs SET status = 'running', attempts = 1, locked_by = 'ghost', "
        "lease_expires_at = now() - interval '1 second' WHERE id = :id",
        id=job_id,
    )
    assert await reap_expired_leases() == 1
    row = await fetch_job(job_id)
    assert row["status"] == "dead" and row["last_error"] == "lease expired (worker crash?)"


async def test_concurrent_reapers_do_not_double_process(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    for _ in range(50):
        await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])
    await sql(
        "UPDATE jobs SET status = 'running', attempts = 1, locked_by = 'ghost', "
        "lease_expires_at = now() - interval '1 second'"
    )
    results = await asyncio.gather(*[reap_expired_leases() for _ in range(4)])
    assert sum(results) == 50
    rows = await sql("SELECT attempts, status FROM jobs")
    assert all(r["attempts"] == 1 and r["status"] == "failed" for r in rows)


async def test_stale_workers_marked_offline() -> None:
    await sql(
        "INSERT INTO workers (id, concurrency, status, last_heartbeat_at) VALUES "
        "('fresh', 1, 'online', now()), ('stale', 1, 'online', now() - interval '1 minute'), "
        "('ancient', 1, 'offline', now() - interval '2 days')"
    )
    assert await mark_stale_workers(lease_seconds=3) == 1
    rows = {r["id"]: r["status"] for r in await sql("SELECT id, status FROM workers")}
    assert rows == {"fresh": "online", "stale": "offline"}  # 'ancient' was purged


async def test_db_blip_during_claim_is_survived(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any, monkeypatch: Any
) -> None:
    calls = {"n": 0}
    original = Worker._claim

    async def flaky_claim(self: Worker, n: int) -> Any:
        calls["n"] += 1
        if calls["n"] <= 2:
            raise ConnectionError("simulated database restart")
        return await original(self, n)

    monkeypatch.setattr(Worker, "_claim", flaky_claim)
    r = await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])
    workers()
    await wait_for(lambda: _is(r.json()["id"], "succeeded"))
    assert calls["n"] >= 3
