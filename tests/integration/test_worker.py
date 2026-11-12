"""Worker: claiming, execution, retries, timeouts, fencing, concurrency limits."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import httpx

from taskflow.config import get_settings
from taskflow.core.claim import claim_jobs, complete_success, heartbeat
from taskflow.db.engine import get_sessionmaker
from taskflow.reaper.reaper import reap_expired_leases
from tests.conftest import fetch_job, job_status, make_tenant, sql, wait_for


async def submit(client: httpx.AsyncClient, tenant: dict[str, Any], **body: Any) -> str:
    r = await client.post("/v1/jobs", json=body, headers=tenant["headers"])
    assert r.status_code == 201, r.text
    return str(r.json()["id"])


async def test_worker_runs_job_to_success(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    job_id = await submit(client, tenant, type="generate_report", payload={"rows": 50})
    workers(concurrency=4)
    await wait_for(lambda: _is(job_id, "succeeded"))
    job = await fetch_job(job_id)
    assert job["attempts"] == 1 and job["locked_by"] is None and job["finished_at"]
    assert job["result"]["rows"] == 50 and job["result"]["csv"].startswith("region,revenue")
    runs = (await client.get(f"/v1/jobs/{job_id}/runs", headers=tenant["headers"])).json()
    assert len(runs) == 1 and runs[0]["status"] == "succeeded" and runs[0]["duration_ms"] >= 0


async def _is(job_id: str, status: str) -> bool:
    return await job_status(job_id) == status


async def test_all_builtin_cpu_handlers(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    fib = await submit(client, tenant, type="fibonacci", payload={"n": 90})
    probe = await submit(client, tenant, type="exactly_once_probe", payload={"key": "k1"})
    flaky_ok = await submit(client, tenant, type="flaky", payload={"fail_rate": 0})
    workers()
    await wait_for(lambda: _is(fib, "succeeded"))
    await wait_for(lambda: _is(probe, "succeeded"))
    await wait_for(lambda: _is(flaky_ok, "succeeded"))
    assert (await fetch_job(fib))["result"]["last_12_digits"] == 2880067194370816120 % 10**12
    assert (await fetch_job(probe))["result"]["executions"] == 1


async def test_retry_with_backoff_then_success(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    job_id = await submit(
        client, tenant, type="test_fail_until", payload={"ok_on": 3}, backoff_base_seconds=1
    )
    workers()
    await wait_for(lambda: _is(job_id, "succeeded"), timeout=20)
    runs = await sql(
        "SELECT attempt, status, error FROM job_runs WHERE job_id = :id ORDER BY attempt",
        id=job_id,
    )
    assert [r["status"] for r in runs] == ["failed", "failed", "succeeded"]
    assert "attempt 1 fails" in runs[0]["error"]


async def test_failed_state_is_visible_between_attempts(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    job_id = await submit(
        client,
        tenant,
        type="test_fail_until",
        payload={"ok_on": 2},
        backoff_base_seconds=30,
        backoff_max_seconds=30,
    )
    workers()
    await wait_for(lambda: _is(job_id, "failed"))
    job = await fetch_job(job_id)
    assert job["attempts"] == 1 and "attempt 1 fails" in job["last_error"]
    # run_at moved into the future by 30s * jitter(0.5..1.5)
    assert 14 <= (job["run_at"] - job["updated_at"]).total_seconds() <= 46


async def test_retries_exhausted_go_dead(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    job_id = await submit(
        client,
        tenant,
        type="flaky",
        payload={"fail_rate": 1},
        max_attempts=2,
        backoff_base_seconds=1,
    )
    workers()
    await wait_for(lambda: _is(job_id, "dead"), timeout=20)
    job = await fetch_job(job_id)
    assert job["attempts"] == 2 and "simulated failure" in job["last_error"]


async def test_permanent_error_skips_retries(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    job_id = await submit(client, tenant, type="test_permanent", max_attempts=5)
    workers()
    await wait_for(lambda: _is(job_id, "dead"))
    job = await fetch_job(job_id)
    assert job["attempts"] == 1 and job["last_error"].startswith("PermanentError")


async def test_timeout_counts_as_failed_attempt(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    job_id = await submit(
        client, tenant, type="sleep", payload={"seconds": 10}, timeout_seconds=1, max_attempts=1
    )
    workers()
    await wait_for(lambda: _is(job_id, "dead"), timeout=10)
    assert "timed out after 1s" in (await fetch_job(job_id))["last_error"]


async def test_unknown_type_at_execution_is_permanent(tenant: dict[str, Any], workers: Any) -> None:
    # Simulates deploy skew: the job type was valid when submitted, but this worker
    # build no longer has the handler.
    job_id = uuid.uuid4()
    await sql(
        "INSERT INTO jobs (id, tenant_id, type) VALUES (:id, :t, 'removed_handler')",
        id=job_id,
        t=tenant["id"],
    )
    workers()
    await wait_for(lambda: _is(str(job_id), "dead"))


async def test_http_request_handler_status_mapping(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any, monkeypatch: Any
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        code = int(request.url.path.strip("/"))
        return httpx.Response(code, text="x")

    real = httpx.AsyncClient

    def fake_client(*a: Any, **k: Any) -> httpx.AsyncClient:
        return real(transport=httpx.MockTransport(handler))

    monkeypatch.setattr("taskflow.worker.runner.httpx.AsyncClient", fake_client)
    ok = await submit(client, tenant, type="http_request", payload={"url": "http://x/200"})
    bad = await submit(
        client, tenant, type="http_request", payload={"url": "http://x/404"}, max_attempts=3
    )
    flaky = await submit(
        client,
        tenant,
        type="http_request",
        payload={"url": "http://x/503"},
        max_attempts=2,
        backoff_base_seconds=1,
    )
    workers()
    await wait_for(lambda: _is(ok, "succeeded"))
    await wait_for(lambda: _is(bad, "dead"))
    await wait_for(lambda: _is(flaky, "dead"), timeout=15)
    assert (await fetch_job(bad))["attempts"] == 1  # 4xx: permanent
    assert (await fetch_job(flaky))["attempts"] == 2  # 5xx: retried


async def test_priority_order(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    low = await submit(client, tenant, type="sleep", priority=1)
    high = await submit(client, tenant, type="sleep", priority=10)
    mid = await submit(client, tenant, type="sleep", priority=5)
    async with get_sessionmaker()() as session, session.begin():
        claimed = await claim_jobs(session, "w-test", 3, 30)
    assert [str(j.id) for j in claimed] == [high, mid, low]


async def test_delayed_jobs_are_not_claimed_early(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    await submit(client, tenant, type="sleep", delay_seconds=3600)
    async with get_sessionmaker()() as session, session.begin():
        assert await claim_jobs(session, "w-test", 10, 30) == []


async def test_skip_locked_two_claimers_never_overlap(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    for _ in range(40):
        await submit(client, tenant, type="sleep")

    async def claim(name: str) -> set[uuid.UUID]:
        async with get_sessionmaker()() as session, session.begin():
            jobs = await claim_jobs(session, name, 25, 30)
            await asyncio.sleep(0.2)  # hold the row locks while the other claims
            return {j.id for j in jobs}

    a, b = await asyncio.gather(claim("w-a"), claim("w-b"))
    assert not (a & b)
    assert len(a | b) == 40


async def test_tenant_max_concurrency(client: httpx.AsyncClient, workers: Any) -> None:
    small = await make_tenant(client, max_concurrency=2, rate_limit_per_minute=10_000)
    for _ in range(8):
        await submit(client, small, type="sleep", payload={"seconds": 0.4})
    peak = 0

    async def sample() -> bool:
        nonlocal peak
        rows = await sql(
            "SELECT count(*) AS n FROM jobs WHERE tenant_id = :t AND status = 'running'",
            t=small["id"],
        )
        peak = max(peak, rows[0]["n"])
        done = await sql(
            "SELECT count(*) AS n FROM jobs WHERE tenant_id = :t AND status = 'succeeded'",
            t=small["id"],
        )
        return bool(done[0]["n"] == 8)

    workers(concurrency=10, batch_size=1)
    await wait_for(sample, timeout=20, interval=0.02)
    assert 1 <= peak <= 2


async def test_fencing_rejects_stale_completion(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    job_id = await submit(client, tenant, type="sleep")
    sm = get_sessionmaker()
    async with sm() as s, s.begin():
        (stale,) = await claim_jobs(s, "zombie", 1, 30)
    # The zombie's lease expires and the reaper hands the job to someone else.
    await sql(
        "UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = :id", id=job_id
    )
    await sql(
        "UPDATE jobs SET backoff_base_seconds = 1, backoff_max_seconds = 1 WHERE id = :id",
        id=job_id,
    )
    assert await reap_expired_leases() == 1
    await sql("UPDATE jobs SET run_at = now() WHERE id = :id", id=job_id)
    async with sm() as s, s.begin():
        (fresh,) = await claim_jobs(s, "healthy", 1, 30)
    assert fresh.attempt == 2
    # The zombie wakes up and tries to report success: fenced out.
    async with sm() as s, s.begin():
        outcome = await complete_success(s, stale, "zombie", {"from": "zombie"})
    assert not outcome.applied and outcome.status == "fenced"
    # Even the same worker id cannot complete an attempt it no longer owns.
    await sql("UPDATE jobs SET locked_by = 'zombie' WHERE id = :id", id=job_id)
    async with sm() as s, s.begin():
        outcome = await complete_success(s, stale, "zombie", {"from": "zombie"})
    assert not outcome.applied
    await sql("UPDATE jobs SET locked_by = 'healthy' WHERE id = :id", id=job_id)
    async with sm() as s, s.begin():
        outcome = await complete_success(s, fresh, "healthy", {"from": "healthy"})
    assert outcome.applied
    assert (await fetch_job(job_id))["result"] == {"from": "healthy"}


async def test_heartbeat_extends_only_own_running_leases(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    a = await submit(client, tenant, type="sleep")
    b = await submit(client, tenant, type="sleep")
    sm = get_sessionmaker()
    async with sm() as s, s.begin():
        await claim_jobs(s, "w-1", 1, 5)
        await claim_jobs(s, "w-2", 1, 5)
    before = {
        r["id"]: r["lease_expires_at"] for r in await sql("SELECT id, lease_expires_at FROM jobs")
    }
    await asyncio.sleep(0.05)
    async with sm() as s, s.begin():
        assert await heartbeat(s, "w-1", 60) == 1
    after = {
        r["id"]: r["lease_expires_at"]
        for r in await sql("SELECT id, locked_by, lease_expires_at FROM jobs")
    }
    w1 = (await sql("SELECT id FROM jobs WHERE locked_by = 'w-1'"))[0]["id"]
    w2 = (await sql("SELECT id FROM jobs WHERE locked_by = 'w-2'"))[0]["id"]
    assert (after[w1] - before[w1]).total_seconds() > 50
    assert after[w2] == before[w2]
    assert {str(w1), str(w2)} == {a, b}


async def test_worker_heartbeat_keeps_long_job_alive(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    # Lease is 3s in tests; the job runs 5s. Without heartbeats the reaper would steal it.
    job_id = await submit(client, tenant, type="sleep", payload={"seconds": 5})
    workers()
    await wait_for(lambda: _is(job_id, "running"))
    for _ in range(6):
        await asyncio.sleep(1)
        assert await reap_expired_leases() == 0
    await wait_for(lambda: _is(job_id, "succeeded"))
    assert (await fetch_job(job_id))["attempts"] == 1


async def test_worker_registers_and_lists(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    w = workers(concurrency=3)

    async def listed() -> bool:
        r = await client.get("/v1/workers", headers=tenant["headers"])
        return any(x["id"] == w.id and x["concurrency"] == 3 for x in r.json())

    await wait_for(listed)
    assert get_settings().lease_seconds == 3
