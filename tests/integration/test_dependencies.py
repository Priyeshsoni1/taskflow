"""DAG dependencies: blocked -> pending, cascade cancel, races."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx

from taskflow.core.claim import claim_jobs, complete_failure, complete_success
from taskflow.db.engine import get_sessionmaker
from tests.conftest import job_status, sql, wait_for


async def submit(client: httpx.AsyncClient, tenant: dict[str, Any], **body: Any) -> dict[str, Any]:
    r = await client.post("/v1/jobs", json=body, headers=tenant["headers"])
    assert r.status_code == 201, r.text
    out: dict[str, Any] = r.json()
    return out


async def test_child_blocked_until_parent_succeeds(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    parent = await submit(client, tenant, type="sleep", payload={"seconds": 0.3})
    child = await submit(client, tenant, type="sleep", depends_on=[parent["id"]])
    assert child["status"] == "blocked" and child["depends_on"] == [parent["id"]]
    workers()
    await wait_for(lambda: _is(child["id"], "succeeded"))
    p = await sql("SELECT finished_at FROM jobs WHERE id = :id", id=parent["id"])
    c = await sql("SELECT started_at FROM jobs WHERE id = :id", id=child["id"])
    assert c[0]["started_at"] >= p[0]["finished_at"]


async def _is(job_id: str, status: str) -> bool:
    return await job_status(job_id) == status


async def test_dependency_on_succeeded_job_starts_pending(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    parent = await submit(client, tenant, type="sleep")
    await sql("UPDATE jobs SET status = 'succeeded' WHERE id = :id", id=parent["id"])
    child = await submit(client, tenant, type="sleep", depends_on=[parent["id"]])
    assert child["status"] == "pending"


async def test_unknown_or_dead_dependencies_rejected(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    r = await client.post(
        "/v1/jobs",
        json={"type": "sleep", "depends_on": ["00000000-0000-0000-0000-000000000000"]},
        headers=tenant["headers"],
    )
    assert r.status_code == 422 and r.json()["missing"]
    parent = await submit(client, tenant, type="sleep")
    await sql("UPDATE jobs SET status = 'dead' WHERE id = :id", id=parent["id"])
    r = await client.post(
        "/v1/jobs", json={"type": "sleep", "depends_on": [parent["id"]]}, headers=tenant["headers"]
    )
    assert r.status_code == 409


async def test_multi_parent_waits_for_all(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    a = await submit(client, tenant, type="sleep")
    b = await submit(client, tenant, type="sleep")
    child = await submit(client, tenant, type="sleep", depends_on=[a["id"], b["id"]])
    sm = get_sessionmaker()
    async with sm() as s, s.begin():
        claimed = {str(j.id): j for j in await claim_jobs(s, "w", 10, 30)}
    async with sm() as s, s.begin():
        await complete_success(s, claimed[a["id"]], "w", {})
    assert await job_status(child["id"]) == "blocked"
    async with sm() as s, s.begin():
        out = await complete_success(s, claimed[b["id"]], "w", {})
    assert (child["id"], "pending") in {(str(j), st) for j, _, st in out.transitions}
    assert await job_status(child["id"]) == "pending"


async def test_concurrent_parent_completion_race_unblocks_child(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    """Both parents finish at the same moment in two transactions.

    Without locking the child before re-checking parents, READ COMMITTED lets
    each transaction see the other parent as still running, and the child would
    be stuck in 'blocked' forever. Repeat to make the race likely.
    """
    sm = get_sessionmaker()
    for _ in range(15):
        a = await submit(client, tenant, type="sleep")
        b = await submit(client, tenant, type="sleep")
        child = await submit(client, tenant, type="sleep", depends_on=[a["id"], b["id"]])
        async with sm() as s, s.begin():
            claimed = {str(j.id): j for j in await claim_jobs(s, "w", 2, 30)}

        async def finish(job: Any) -> None:
            async with sm() as s, s.begin():
                await complete_success(s, job, "w", {})

        await asyncio.gather(finish(claimed[a["id"]]), finish(claimed[b["id"]]))
        assert await job_status(child["id"]) == "pending"
        await sql("UPDATE jobs SET status = 'succeeded' WHERE id = :id", id=child["id"])


async def test_dead_parent_cascade_cancels_descendants(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    root = await submit(client, tenant, type="sleep", max_attempts=1)
    mid = await submit(client, tenant, type="sleep", depends_on=[root["id"]])
    leaf = await submit(client, tenant, type="sleep", depends_on=[mid["id"]])
    other = await submit(client, tenant, type="sleep")
    sm = get_sessionmaker()
    async with sm() as s, s.begin():
        claimed = {str(j.id): j for j in await claim_jobs(s, "w", 10, 30)}
    async with sm() as s, s.begin():
        out = await complete_failure(s, claimed[root["id"]], "w", "boom")
    assert out.status == "dead"
    for jid in (mid["id"], leaf["id"]):
        assert await job_status(jid) == "cancelled"
    rows = await sql("SELECT last_error FROM jobs WHERE id = :id", id=leaf["id"])
    assert root["id"] in rows[0]["last_error"]
    assert await job_status(other["id"]) == "running"  # unrelated job untouched


async def test_cancel_parent_cascades(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    root = await submit(client, tenant, type="sleep", delay_seconds=600)
    child = await submit(client, tenant, type="sleep", depends_on=[root["id"]])
    r = await client.post(f"/v1/jobs/{root['id']}/cancel", headers=tenant["headers"])
    assert r.status_code == 200
    assert await job_status(child["id"]) == "cancelled"
    # Retrying the child is refused while its parent can never succeed...
    r = await client.post(f"/v1/jobs/{child['id']}/retry", headers=tenant["headers"])
    assert r.status_code == 409
    # ...but after retrying the parent, the child can be retried and waits again.
    assert (await client.post(f"/v1/jobs/{root['id']}/retry", headers=tenant["headers"])).json()[
        "status"
    ] == "pending"
    r = await client.post(f"/v1/jobs/{child['id']}/retry", headers=tenant["headers"])
    assert r.status_code == 200 and r.json()["status"] == "blocked"


async def test_full_pipeline_via_batch(
    client: httpx.AsyncClient, tenant: dict[str, Any], workers: Any
) -> None:
    body = {
        "jobs": [
            {"ref": "extract", "type": "sleep", "payload": {"seconds": 0.1}},
            {
                "ref": "a",
                "type": "fibonacci",
                "payload": {"n": 100},
                "depends_on_refs": ["extract"],
            },
            {
                "ref": "b",
                "type": "sleep",
                "payload": {"seconds": 0.1},
                "depends_on_refs": ["extract"],
            },
            {"ref": "load", "type": "generate_report", "depends_on_refs": ["a", "b"]},
        ]
    }
    out = (await client.post("/v1/jobs/batch", json=body, headers=tenant["headers"])).json()
    load = out["items"][3]["id"]
    workers(concurrency=4)
    await wait_for(lambda: _is(load, "succeeded"))
    order = await sql("SELECT id, started_at, finished_at FROM jobs ORDER BY started_at")
    assert str(order[0]["id"]) == out["items"][0]["id"]
    assert str(order[-1]["id"]) == load
