"""Graceful shutdown: drain in-flight work, release what cannot finish."""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx

from taskflow.config import get_settings
from taskflow.worker.runner import Worker
from tests.conftest import fetch_job, job_status, sql, wait_for

ROOT = Path(__file__).resolve().parents[2]


async def _is(job_id: str, status: str) -> bool:
    return await job_status(job_id) == status


async def test_drain_lets_inflight_jobs_finish(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    r = await client.post(
        "/v1/jobs", json={"type": "sleep", "payload": {"seconds": 1}}, headers=tenant["headers"]
    )
    job_id = r.json()["id"]
    worker = Worker(get_settings())
    task = asyncio.create_task(worker.run())
    await wait_for(lambda: _is(job_id, "running"))
    worker.request_stop()
    # A job submitted after the stop request must not be picked up.
    late = (await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])).json()
    await task
    assert await job_status(job_id) == "succeeded"
    assert await job_status(late["id"]) == "pending"
    rows = await sql("SELECT status FROM workers WHERE id = :id", id=worker.id)
    assert rows[0]["status"] == "offline"


async def test_unfinished_jobs_released_without_penalty(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    r = await client.post(
        "/v1/jobs", json={"type": "sleep", "payload": {"seconds": 30}}, headers=tenant["headers"]
    )
    job_id = r.json()["id"]
    settings = get_settings().model_copy(update={"shutdown_grace_seconds": 0.3})
    worker = Worker(settings)
    task = asyncio.create_task(worker.run())
    await wait_for(lambda: _is(job_id, "running"))
    worker.request_stop()
    await asyncio.wait_for(task, timeout=10)
    row = await fetch_job(job_id)
    assert row["status"] == "pending" and row["attempts"] == 0 and row["locked_by"] is None
    runs = await sql("SELECT status, error FROM job_runs WHERE job_id = :id", id=job_id)
    assert runs == [{"status": "released", "error": "released on graceful shutdown"}]


async def test_run_for_deadline_mode(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    for _ in range(5):
        await client.post(
            "/v1/jobs",
            json={"type": "sleep", "payload": {"seconds": 0.05}},
            headers=tenant["headers"],
        )
    worker = Worker(get_settings(), concurrency=2)
    processed = await worker.run_for(1.5)
    assert processed == 5 and worker.state == "offline"


async def test_sigterm_drains_real_worker_process(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    """End-to-end: `python -m taskflow worker` receives SIGTERM mid-job."""
    r = await client.post(
        "/v1/jobs", json={"type": "sleep", "payload": {"seconds": 1.5}}, headers=tenant["headers"]
    )
    job_id = r.json()["id"]
    env = {
        **os.environ,
        "DATABASE_URL": get_settings().database_url,
        "REDIS_URL": get_settings().redis_url or "",
        "WORKER_METRICS_PORT": "0",
        "PYTHONPATH": str(ROOT / "src"),
    }
    proc = subprocess.Popen([sys.executable, "-m", "taskflow", "worker"], env=env, cwd=ROOT)
    try:
        await wait_for(lambda: _is(job_id, "running"), timeout=20)
        proc.send_signal(signal.SIGTERM)
        code = await asyncio.to_thread(proc.wait, 20)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert code == 0
    assert await job_status(job_id) == "succeeded"
    rows = await sql("SELECT status FROM workers")
    assert [w["status"] for w in rows] == ["offline"]
