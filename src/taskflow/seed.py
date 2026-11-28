"""Seed a demo tenant, cron schedules and a small DAG so a fresh deploy has life in it."""

from __future__ import annotations

import os

from taskflow.db.engine import dispose_engine, session_scope
from taskflow.db.repositories.jobs import create_batch
from taskflow.db.repositories.schedules import create_schedule, list_schedules
from taskflow.db.repositories.tenants import create_tenant, get_tenant_by_name
from taskflow.schemas.jobs import BatchJobItem
from taskflow.schemas.other import ScheduleCreate

DEMO_TENANT = "demo"

DEMO_SCHEDULES = [
    ScheduleCreate(
        name="heartbeat-every-minute",
        cron_expr="* * * * *",
        job_type="sleep",
        payload={"seconds": 0.2},
    ),
    ScheduleCreate(
        name="flaky-every-5-minutes",
        cron_expr="*/5 * * * *",
        job_type="flaky",
        payload={"fail_rate": 0.5},
        max_attempts=4,
    ),
    ScheduleCreate(
        name="daily-report-9am-ist",
        cron_expr="0 9 * * *",
        timezone="Asia/Kolkata",
        job_type="generate_report",
        payload={"rows": 500},
        priority=5,
    ),
]


async def seed_demo(api_key: str | None = None) -> str | None:
    api_key = api_key or os.environ.get("DEMO_API_KEY")
    async with session_scope() as session:
        tenant = await get_tenant_by_name(session, DEMO_TENANT)
        if tenant is None:
            tenant, api_key = await create_tenant(
                session, DEMO_TENANT, rate_limit_per_minute=300, max_concurrency=20, api_key=api_key
            )
            print(f"created tenant 'demo' - API key (shown once): {api_key}")
        else:
            print("tenant 'demo' already exists - keeping its API key")
            api_key = None
        existing = {s.name for s in await list_schedules(session, tenant.id)}
        for spec in DEMO_SCHEDULES:
            if spec.name not in existing:
                await create_schedule(session, tenant.id, spec)
                print(f"created schedule {spec.name} ({spec.cron_expr} {spec.timezone})")
        # A small pipeline: extract -> (transform-a, transform-b) -> load
        await create_batch(
            session,
            tenant.id,
            [
                BatchJobItem(ref="extract", type="sleep", payload={"seconds": 1}),
                BatchJobItem(
                    ref="transform-a",
                    type="fibonacci",
                    payload={"n": 20000},
                    depends_on_refs=["extract"],
                ),
                BatchJobItem(
                    ref="transform-b",
                    type="flaky",
                    payload={"fail_rate": 0.3},
                    depends_on_refs=["extract"],
                ),
                BatchJobItem(
                    ref="load",
                    type="generate_report",
                    payload={"rows": 200},
                    depends_on_refs=["transform-a", "transform-b"],
                ),
            ],
        )
        print("created demo DAG: extract -> transform-a, transform-b -> load")
    await dispose_engine()
    return api_key
