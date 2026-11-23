"""Rate limiting, events/SSE, ops endpoints and degraded (no-Redis) mode."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx

from taskflow.infra import ratelimit
from taskflow.infra.events import channel_for, publish_job_event
from taskflow.infra.redis import get_redis
from tests.conftest import job_status, make_tenant, sql, wait_for


async def test_rate_limit_returns_429_with_retry_after(client: httpx.AsyncClient) -> None:
    t = await make_tenant(client, rate_limit_per_minute=3)
    codes = []
    for _ in range(5):
        r = await client.post("/v1/jobs", json={"type": "sleep"}, headers=t["headers"])
        codes.append(r.status_code)
    assert codes == [201, 201, 201, 429, 429]
    assert int(r.headers["retry-after"]) >= 1
    assert r.json()["title"] == "Too many requests"


async def test_rate_limit_is_per_tenant(client: httpx.AsyncClient) -> None:
    a = await make_tenant(client, rate_limit_per_minute=1)
    b = await make_tenant(client, rate_limit_per_minute=1)
    assert (
        await client.post("/v1/jobs", json={"type": "sleep"}, headers=a["headers"])
    ).status_code == 201
    assert (
        await client.post("/v1/jobs", json={"type": "sleep"}, headers=a["headers"])
    ).status_code == 429
    assert (
        await client.post("/v1/jobs", json={"type": "sleep"}, headers=b["headers"])
    ).status_code == 201


async def test_batch_costs_one_token_per_job(client: httpx.AsyncClient) -> None:
    t = await make_tenant(client, rate_limit_per_minute=5)
    batch = {"jobs": [{"type": "sleep"}] * 4}
    assert (
        await client.post("/v1/jobs/batch", json=batch, headers=t["headers"])
    ).status_code == 201
    assert (
        await client.post("/v1/jobs/batch", json=batch, headers=t["headers"])
    ).status_code == 429


async def test_token_bucket_refills() -> None:
    import uuid

    tid = uuid.uuid4()
    assert (await ratelimit.check_rate_limit(tid, 60, cost=60)).allowed  # drain (1 token/s)
    denied = await ratelimit.check_rate_limit(tid, 60)
    assert not denied.allowed and denied.retry_after_seconds == 1
    await asyncio.sleep(1.1)
    assert (await ratelimit.check_rate_limit(tid, 60)).allowed


async def test_rate_limit_fails_open_when_redis_down(
    client: httpx.AsyncClient, monkeypatch: Any
) -> None:
    t = await make_tenant(client, rate_limit_per_minute=1)

    class Broken:
        async def eval(self, *a: Any, **k: Any) -> Any:
            raise ConnectionError("redis is down")

        async def publish(self, *a: Any, **k: Any) -> Any:
            raise ConnectionError("redis is down")

    monkeypatch.setattr(ratelimit, "get_redis", lambda: Broken())
    monkeypatch.setattr("taskflow.infra.events.get_redis", lambda: Broken())
    for _ in range(3):
        r = await client.post("/v1/jobs", json={"type": "sleep"}, headers=t["headers"])
        assert r.status_code == 201  # fail open, and event publish failure is swallowed


async def test_jobs_processed_without_redis(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any, monkeypatch: Any
) -> None:
    for target in (
        "taskflow.infra.events.get_redis",
        "taskflow.infra.ratelimit.get_redis",
        "taskflow.scheduler.leader.get_redis",
    ):
        monkeypatch.setattr(target, lambda: None)
    r = await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])
    workers()
    await wait_for(lambda: _is(r.json()["id"], "succeeded"))


async def _is(job_id: str, status: str) -> bool:
    return await job_status(job_id) == status


async def test_state_changes_are_published(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    redis = get_redis()
    assert redis is not None
    pubsub = redis.pubsub()
    await pubsub.subscribe(channel_for(tenant["id"]))
    r = await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])
    job_id = r.json()["id"]
    workers()
    seen: list[str] = []
    for _ in range(100):
        msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
        if msg:
            data = json.loads(msg["data"])
            if data["job_id"] == job_id:
                seen.append(data["status"])
        if "succeeded" in seen:
            break
    await pubsub.aclose()
    assert seen == ["pending", "running", "succeeded"]


def _parse_sse(raw: str) -> list[tuple[str, dict[str, Any]]]:
    events = []
    for block in raw.split("\n\n"):
        name, data = None, None
        for line in block.splitlines():
            if line.startswith("event: "):
                name = line[7:]
            elif line.startswith("data: "):
                data = json.loads(line[6:])
        if name and data is not None:
            events.append((name, data))
    return events


async def test_sse_stream_until_terminal(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    job = (
        await client.post(
            "/v1/jobs",
            json={"type": "sleep", "payload": {"seconds": 0.3}},
            headers=tenant["headers"],
        )
    ).json()

    async def read() -> str:
        async with client.stream(
            "GET", f"/v1/jobs/{job['id']}/events", params={"api_key": tenant["api_key"]}
        ) as resp:
            assert resp.status_code == 200
            assert resp.headers["content-type"].startswith("text/event-stream")
            return "".join([chunk async for chunk in resp.aiter_text()])

    reader = asyncio.create_task(read())
    await asyncio.sleep(0.3)
    workers()
    raw = await asyncio.wait_for(reader, timeout=10)
    events = _parse_sse(raw)
    assert events[0][0] == "snapshot" and events[0][1]["status"] == "pending"
    statuses = [d["status"] for n, d in events if n == "status"]
    assert statuses[-1] == "succeeded" and "running" in statuses
    assert events[-1] == ("end", {"reason": "terminal"})


async def test_sse_terminal_job_closes_immediately(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    job = (await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])).json()
    await client.post(f"/v1/jobs/{job['id']}/cancel", headers=tenant["headers"])
    r = await client.get(f"/v1/jobs/{job['id']}/events", headers=tenant["headers"])
    events = _parse_sse(r.text)
    assert events[0][1]["status"] == "cancelled" and events[-1][0] == "end"


async def test_sse_falls_back_to_polling_without_redis(
    client: httpx.AsyncClient, tenant: dict[str, Any], monkeypatch: Any
) -> None:
    monkeypatch.setattr("taskflow.api.routers.jobs.get_redis", lambda: None)
    job = (await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])).json()

    async def cancel_later() -> None:
        await asyncio.sleep(1.2)
        await sql("UPDATE jobs SET status = 'cancelled' WHERE id = :id", id=job["id"])

    task = asyncio.create_task(cancel_later())
    r = await client.get(f"/v1/jobs/{job['id']}/events", headers=tenant["headers"])
    await task
    events = _parse_sse(r.text)
    assert ("status", {"job_id": job["id"], "status": "cancelled", "polled": True}) in events


async def test_sse_times_out_with_reconnect_hint(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    job = (
        await client.post(
            "/v1/jobs", json={"type": "sleep", "delay_seconds": 600}, headers=tenant["headers"]
        )
    ).json()
    r = await client.get(f"/v1/jobs/{job['id']}/events", headers=tenant["headers"])
    assert _parse_sse(r.text)[-1] == ("end", {"reason": "timeout", "reconnect": True})


async def test_sse_auth(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    job = (await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])).json()
    assert (await client.get(f"/v1/jobs/{job['id']}/events")).status_code == 401
    r = await client.get(f"/v1/jobs/{job['id']}/events", params={"api_key": "bad"})
    assert r.status_code == 401


async def test_publish_never_raises(monkeypatch: Any) -> None:
    class Broken:
        async def publish(self, *a: Any) -> None:
            raise OSError("down")

    monkeypatch.setattr("taskflow.infra.events.get_redis", lambda: Broken())
    await publish_job_event("t", "j", "running")


async def test_health_ready_metrics(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    assert (await client.get("/healthz")).json() == {"status": "ok"}
    ready = await client.get("/readyz")
    assert ready.status_code == 200 and ready.json()["checks"] == {"database": "ok", "redis": "ok"}
    await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])
    metrics = (await client.get("/metrics")).text
    assert 'taskflow_queue_depth{status="pending"} 1.0' in metrics
    assert "taskflow_jobs_enqueued_total" in metrics
    assert "taskflow_http_request_duration_seconds_bucket" in metrics


async def test_readyz_reports_db_failure(client: httpx.AsyncClient, monkeypatch: Any) -> None:
    def broken() -> Any:
        raise OSError("db down")

    monkeypatch.setattr("taskflow.api.routers.ops.get_sessionmaker", broken)
    r = await client.get("/readyz")
    assert r.status_code == 503 and r.json()["status"] == "not_ready"


async def test_stats_and_timeseries(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    for _ in range(5):
        await client.post(
            "/v1/jobs",
            json={"type": "sleep", "payload": {"seconds": 0.05}},
            headers=tenant["headers"],
        )
    await client.post("/v1/jobs", json={"type": "test_permanent"}, headers=tenant["headers"])
    workers()

    async def done() -> bool:
        rows = await sql("SELECT count(*) AS n FROM jobs WHERE status IN ('succeeded', 'dead')")
        return bool(rows[0]["n"] == 6)

    await wait_for(done)
    stats = (await client.get("/v1/stats", headers=tenant["headers"])).json()
    assert stats["queue_depth"]["succeeded"] == 5 and stats["queue_depth"]["dead"] == 1
    assert stats["completed_last_5m"] == 5 and stats["failed_attempts_last_5m"] == 1
    assert stats["duration_p95_ms"] >= 40 and stats["workers_online"] >= 1
    series = (
        await client.get("/v1/stats/timeseries", params={"minutes": 10}, headers=tenant["headers"])
    ).json()
    assert len(series) == 10
    assert sum(p["succeeded"] for p in series) == 5 and sum(p["dead"] for p in series) == 1


async def test_task_catalog(client: httpx.AsyncClient) -> None:
    tasks = {t["name"]: t for t in (await client.get("/v1/tasks")).json()}
    assert tasks["sleep"]["example"] == {"seconds": 2}
    assert tasks["sleep"]["payload_schema"]["properties"]["seconds"]["type"] == "number"


async def test_user_tick_processes_queue(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    for _ in range(3):
        await client.post(
            "/v1/jobs", json={"type": "sleep", "payload": {"seconds": 0}}, headers=tenant["headers"]
        )
    r = await client.post("/v1/tick", headers=tenant["headers"])
    assert r.status_code == 200 and r.json()["processed"] == 3
    assert (await sql("SELECT count(*) AS n FROM jobs WHERE status = 'succeeded'"))[0]["n"] == 3
    offline = await sql("SELECT status FROM workers")
    assert {w["status"] for w in offline} == {"offline"}


async def test_cron_tick_requires_secret(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    assert (await client.get("/internal/tick")).status_code == 403
    assert (
        await client.get("/internal/tick", headers={"Authorization": "Bearer wrong"})
    ).status_code == 403
    await client.post(
        "/v1/schedules",
        json={
            "name": "m",
            "cron_expr": "* * * * *",
            "job_type": "sleep",
            "payload": {"seconds": 0},
        },
        headers=tenant["headers"],
    )
    await sql("UPDATE schedules SET next_run_at = now() - interval '1 second'")
    r = await client.get("/internal/tick", headers={"Authorization": "Bearer test-cron-secret"})
    assert r.status_code == 200
    body = r.json()
    assert body["scheduled"] == 1 and body["processed"] == 1


async def test_demo_config_and_dashboard(client: httpx.AsyncClient) -> None:
    cfg = (await client.get("/demo/config")).json()
    assert cfg["embedded_workers"] is False and "demo_api_key" in cfg
    page = await client.get("/")
    assert page.status_code == 200 and "TaskFlow" in page.text
    assert (await client.get("/assets/app.js")).status_code == 200
