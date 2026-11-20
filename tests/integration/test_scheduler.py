"""Cron schedules, leader election and idempotent firing."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx

from taskflow.scheduler.leader import LeaderElector, fire_due_schedules, run_scheduler
from tests.conftest import sql, wait_for


async def create(client: httpx.AsyncClient, tenant: dict[str, Any], **body: Any) -> dict[str, Any]:
    payload = {"name": "every-minute", "cron_expr": "* * * * *", "job_type": "sleep", **body}
    r = await client.post("/v1/schedules", json=payload, headers=tenant["headers"])
    assert r.status_code == 201, r.text
    out: dict[str, Any] = r.json()
    return out


async def make_due(schedule_id: str, seconds_ago: int = 1) -> None:
    await sql(
        "UPDATE schedules SET next_run_at = date_trunc('minute', now()) "
        "- make_interval(secs => :s) WHERE id = :id",
        s=seconds_ago,
        id=schedule_id,
    )


async def test_schedule_crud(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    s = await create(client, tenant, timezone="Asia/Kolkata", payload={"seconds": 1})
    assert s["next_run_at"] and s["enabled"] is True
    h = tenant["headers"]
    assert len((await client.get("/v1/schedules", headers=h)).json()) == 1
    assert (await client.get(f"/v1/schedules/{s['id']}", headers=h)).json()[
        "name"
    ] == "every-minute"
    dup = await client.post(
        "/v1/schedules",
        json={"name": "every-minute", "cron_expr": "* * * * *", "job_type": "sleep"},
        headers=h,
    )
    assert dup.status_code == 409
    patched = await client.patch(
        f"/v1/schedules/{s['id']}", json={"cron_expr": "0 0 1 1 *", "enabled": False}, headers=h
    )
    assert patched.status_code == 200
    assert patched.json()["cron_expr"] == "0 0 1 1 *" and patched.json()["enabled"] is False
    assert (await client.delete(f"/v1/schedules/{s['id']}", headers=h)).status_code == 204
    assert (await client.get(f"/v1/schedules/{s['id']}", headers=h)).status_code == 404
    assert (await client.delete(f"/v1/schedules/{s['id']}", headers=h)).status_code == 404


async def test_schedule_validation(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    h = tenant["headers"]
    bad_cron = await client.post(
        "/v1/schedules",
        json={"name": "x", "cron_expr": "99 * * * *", "job_type": "sleep"},
        headers=h,
    )
    assert bad_cron.status_code == 422
    bad_type = await client.post(
        "/v1/schedules", json={"name": "x", "cron_expr": "* * * * *", "job_type": "nah"}, headers=h
    )
    assert bad_type.status_code == 400


async def test_fire_creates_job_with_idempotency_key(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    s = await create(client, tenant, payload={"seconds": 0.1}, priority=3)
    await make_due(s["id"], 0)
    assert await fire_due_schedules() == 1
    jobs = await sql("SELECT * FROM jobs")
    assert len(jobs) == 1
    job = jobs[0]
    assert job["idempotency_key"].startswith(f"sched:{s['id']}:")
    assert str(job["schedule_id"]) == s["id"] and job["priority"] == 3
    after = (await client.get(f"/v1/schedules/{s['id']}", headers=tenant["headers"])).json()
    assert after["last_run_at"] and after["next_run_at"] > after["last_run_at"]
    # Nothing is due any more.
    assert await fire_due_schedules() == 0


# A yearly schedule with a fixed due slot: a minute boundary during the test can then
# never produce a second, legitimately different fire time.
YEARLY = "0 0 1 1 *"


async def make_due_fixed(schedule_id: str) -> None:
    await sql(
        "UPDATE schedules SET next_run_at = date_trunc('year', now()) WHERE id = :id",
        id=schedule_id,
    )


async def test_split_brain_double_fire_creates_one_job(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    """Two scheduler instances that both think they lead fire the same slot."""
    s = await create(client, tenant, cron_expr=YEARLY)
    for _ in range(5):
        await make_due_fixed(s["id"])
        results = await asyncio.gather(*[fire_due_schedules() for _ in range(4)])
        assert sum(results) <= 1
        # Even if the row lock is bypassed (next_run_at rewound), the key dedupes.
        await make_due_fixed(s["id"])
        await asyncio.gather(*[fire_due_schedules() for _ in range(4)])
    keys = await sql("SELECT idempotency_key FROM jobs")
    assert len(keys) == len({k["idempotency_key"] for k in keys}) == 1


async def test_two_running_schedulers_one_job_per_fire_time(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    s = await create(client, tenant, cron_expr=YEARLY)
    await make_due_fixed(s["id"])
    stop = asyncio.Event()
    loops = [asyncio.create_task(run_scheduler(stop)) for _ in range(2)]

    async def fired() -> bool:
        return bool((await sql("SELECT count(*) AS n FROM jobs"))[0]["n"] >= 1)

    await wait_for(fired)
    await asyncio.sleep(1.5)
    stop.set()
    await asyncio.gather(*loops)
    assert (await sql("SELECT count(*) AS n FROM jobs"))[0]["n"] == 1


async def test_leader_election_single_leader_and_failover() -> None:
    a, b = LeaderElector(ttl_ms=500), LeaderElector(ttl_ms=500)
    assert await a.try_acquire_or_renew() is True
    assert await b.try_acquire_or_renew() is False
    assert await a.try_acquire_or_renew() is True  # renewal keeps leadership
    await a.release()
    assert await b.try_acquire_or_renew() is True
    # Leader dies without releasing: lease expires and the other takes over.
    c = LeaderElector(ttl_ms=500)
    assert await c.try_acquire_or_renew() is False
    await asyncio.sleep(0.7)
    assert await c.try_acquire_or_renew() is True
    assert await b.try_acquire_or_renew() is False  # b lost the lock, renew fails


async def test_leader_election_degrades_without_redis(monkeypatch: Any) -> None:
    monkeypatch.setattr("taskflow.scheduler.leader.get_redis", lambda: None)
    e = LeaderElector(ttl_ms=500)
    assert await e.try_acquire_or_renew() is True and e.degraded


async def test_disabled_schedule_does_not_fire(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    s = await create(client, tenant, enabled=False)
    await make_due(s["id"], 0)
    assert await fire_due_schedules() == 0


async def test_trigger_now(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    s = await create(client, tenant, payload={"seconds": 0.2})
    r = await client.post(f"/v1/schedules/{s['id']}/trigger", headers=tenant["headers"])
    assert r.status_code == 201 and r.json()["schedule_id"] == s["id"]
    r2 = await client.post(f"/v1/schedules/{s['id']}/trigger", headers=tenant["headers"])
    assert r2.json()["id"] != r.json()["id"]  # manual triggers are not deduplicated


async def test_broken_schedule_does_not_block_others(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    good = await create(client, tenant, name="good")
    bad = await create(client, tenant, name="bad")
    await sql("UPDATE schedules SET job_type = 'gone' WHERE id = :id", id=bad["id"])
    await make_due(good["id"], 0)
    await make_due(bad["id"], 0)
    assert await fire_due_schedules() == 1
    rows = await sql(
        "SELECT next_run_at > now() AS moved FROM schedules WHERE id = :id", id=bad["id"]
    )
    assert rows[0]["moved"] is True  # advanced, so it does not hot-loop


async def test_missed_runs_not_backfilled(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    s = await create(client, tenant)
    await make_due(s["id"], 3600)  # an hour of missed minutes
    assert await fire_due_schedules() == 1
    assert (await sql("SELECT count(*) AS n FROM jobs"))[0]["n"] == 1
