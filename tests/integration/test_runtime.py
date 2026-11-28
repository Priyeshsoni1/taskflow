"""Embedded mode, seed script and signal handling."""

from __future__ import annotations

import asyncio
import os
import signal
from typing import Any

import httpx

from taskflow.config import get_settings
from taskflow.runtime import BackgroundServices
from taskflow.seed import seed_demo
from taskflow.worker.shutdown import install_signal_handlers
from tests.conftest import job_status, sql, wait_for


async def test_embedded_services_process_jobs_and_schedules(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    settings = get_settings().model_copy(
        update={"scheduler_interval": 0.2, "reaper_interval": 0.2, "shutdown_grace_seconds": 2}
    )
    services = BackgroundServices(settings)
    services.start()
    try:
        r = await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])
        job_id = r.json()["id"]

        async def done() -> bool:
            return await job_status(job_id) == "succeeded"

        await wait_for(done)
        await client.post(
            "/v1/schedules",
            json={"name": "s", "cron_expr": "* * * * *", "job_type": "sleep"},
            headers=tenant["headers"],
        )
        await sql("UPDATE schedules SET next_run_at = now() - interval '1 second'")

        async def fired() -> bool:
            rows = await sql("SELECT count(*) AS n FROM jobs WHERE schedule_id IS NOT NULL")
            return bool(rows[0]["n"] == 1)

        await wait_for(fired)
    finally:
        await services.shutdown()
    assert services.worker.state == "offline"


async def test_app_lifespan_with_embedded_workers() -> None:
    from taskflow.api.app import create_app

    app = create_app(get_settings().model_copy(update={"embedded_workers": True}))
    async with app.router.lifespan_context(app):
        await asyncio.sleep(0.3)
        rows = await sql("SELECT status FROM workers")
        assert [r["status"] for r in rows] == ["online"]
    assert [r["status"] for r in await sql("SELECT status FROM workers")] == ["offline"]


async def test_seed_is_idempotent(capsys: Any) -> None:
    key = await seed_demo("tf_seed_key_for_tests_0000000000")
    assert key == "tf_seed_key_for_tests_0000000000"
    again = await seed_demo()
    assert again is None  # existing tenant keeps its key
    schedules = await sql("SELECT name FROM schedules ORDER BY name")
    assert len(schedules) == 3
    statuses = await sql("SELECT status, count(*) AS n FROM jobs GROUP BY status ORDER BY status")
    assert {r["status"]: r["n"] for r in statuses} == {"blocked": 6, "pending": 2}
    assert "API key" in capsys.readouterr().out


async def test_signal_handler_calls_stop_once() -> None:
    calls: list[int] = []
    install_signal_handlers(lambda: calls.append(1))
    loop = asyncio.get_running_loop()
    try:
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.sleep(0.05)
        os.kill(os.getpid(), signal.SIGINT)
        await asyncio.sleep(0.05)
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
        loop.remove_signal_handler(signal.SIGINT)
    assert calls == [1]
