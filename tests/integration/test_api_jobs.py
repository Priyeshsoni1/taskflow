"""Full API flows against real Postgres + Redis."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import httpx

from tests.conftest import ADMIN, fetch_job, make_tenant, sql


async def test_auth_required(client: httpx.AsyncClient) -> None:
    r = await client.get("/v1/jobs")
    assert r.status_code == 401
    assert r.headers["content-type"].startswith("application/problem+json")
    body = r.json()
    assert body["status"] == 401 and body["title"] == "Unauthorized"
    r = await client.get("/v1/jobs", headers={"X-API-Key": "tf_wrong"})
    assert r.status_code == 401


async def test_admin_key_required(client: httpx.AsyncClient) -> None:
    r = await client.post("/admin/tenants", json={"name": "x"})
    assert r.status_code == 403
    r = await client.post("/admin/tenants", json={"name": "x"}, headers={"X-Admin-Key": "bad"})
    assert r.status_code == 403


async def test_tenant_created_once_key_hashed(client: httpx.AsyncClient) -> None:
    t = await make_tenant(client, name="acme")
    assert t["api_key"].startswith("tf_")
    rows = await sql("SELECT api_key_hash FROM tenants WHERE name = 'acme'")
    assert rows[0]["api_key_hash"] != t["api_key"] and len(rows[0]["api_key_hash"]) == 64
    dup = await client.post("/admin/tenants", json={"name": "acme"}, headers=ADMIN)
    assert dup.status_code == 409
    listed = await client.get("/admin/tenants", headers=ADMIN)
    assert [x["name"] for x in listed.json()] == ["acme"]


async def test_request_id_is_generated_or_echoed(client: httpx.AsyncClient) -> None:
    r = await client.get("/healthz")
    assert len(r.headers["x-request-id"]) == 32
    r = await client.get("/healthz", headers={"X-Request-ID": "abc-123"})
    assert r.headers["x-request-id"] == "abc-123"


async def test_create_and_get_job(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    r = await client.post(
        "/v1/jobs",
        json={"type": "sleep", "payload": {"seconds": 1}, "priority": 7, "delay_seconds": 60},
        headers=tenant["headers"],
    )
    assert r.status_code == 201, r.text
    job = r.json()
    assert job["status"] == "pending" and job["priority"] == 7
    assert r.headers["location"] == f"/v1/jobs/{job['id']}"
    got = await client.get(f"/v1/jobs/{job['id']}", headers=tenant["headers"])
    assert got.status_code == 200 and got.json()["payload"] == {"seconds": 1.0}
    row = await fetch_job(job["id"])
    assert (row["run_at"] - row["created_at"]).total_seconds() >= 59


async def test_tenant_isolation(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    other = await make_tenant(client)
    job = (await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])).json()
    r = await client.get(f"/v1/jobs/{job['id']}", headers=other["headers"])
    assert r.status_code == 404
    r = await client.get(f"/v1/jobs/{job['id']}/runs", headers=other["headers"])
    assert r.status_code == 404


async def test_unknown_type_and_bad_payload(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    r = await client.post("/v1/jobs", json={"type": "nope"}, headers=tenant["headers"])
    assert r.status_code == 400 and r.json()["title"] == "Unknown job type"
    r = await client.post(
        "/v1/jobs", json={"type": "sleep", "payload": {"seconds": -5}}, headers=tenant["headers"]
    )
    assert r.status_code == 422
    r = await client.post("/v1/jobs", json={"payload": {}}, headers=tenant["headers"])
    assert r.status_code == 422 and r.json()["errors"]


async def test_idempotent_replay(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    headers = {**tenant["headers"], "Idempotency-Key": "order-42"}
    body = {"type": "sleep", "payload": {"seconds": 1}}
    first = await client.post("/v1/jobs", json=body, headers=headers)
    second = await client.post("/v1/jobs", json=body, headers=headers)
    assert first.status_code == 201 and second.status_code == 200
    assert second.headers["idempotent-replayed"] == "true"
    assert first.json()["id"] == second.json()["id"]
    assert (await sql("SELECT count(*) AS n FROM jobs"))[0]["n"] == 1
    # Same key, different request -> conflict rather than silently returning the old job.
    conflict = await client.post(
        "/v1/jobs", json={"type": "sleep", "payload": {"seconds": 2}}, headers=headers
    )
    assert conflict.status_code == 409


async def test_idempotency_under_concurrent_requests(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    headers = {**tenant["headers"], "Idempotency-Key": "race"}
    results = await asyncio.gather(
        *[client.post("/v1/jobs", json={"type": "sleep"}, headers=headers) for _ in range(20)]
    )
    codes = sorted(r.status_code for r in results)
    assert codes.count(201) == 1 and codes.count(200) == 19
    assert len({r.json()["id"] for r in results}) == 1


async def test_idempotency_keys_are_per_tenant(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    other = await make_tenant(client)
    a = await client.post(
        "/v1/jobs", json={"type": "sleep"}, headers={**tenant["headers"], "Idempotency-Key": "k"}
    )
    b = await client.post(
        "/v1/jobs", json={"type": "sleep"}, headers={**other["headers"], "Idempotency-Key": "k"}
    )
    assert a.status_code == b.status_code == 201 and a.json()["id"] != b.json()["id"]


async def test_keyset_pagination_and_filters(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    ids = []
    for i in range(25):
        t = "sleep" if i % 2 == 0 else "fibonacci"
        r = await client.post("/v1/jobs", json={"type": t}, headers=tenant["headers"])
        ids.append(r.json()["id"])
    seen: list[str] = []
    cursor = None
    pages = 0
    while True:
        params: dict[str, Any] = {"limit": 10}
        if cursor:
            params["cursor"] = cursor
        page = (await client.get("/v1/jobs", params=params, headers=tenant["headers"])).json()
        seen += [j["id"] for j in page["items"]]
        pages += 1
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert pages == 3
    assert seen == list(reversed(ids))  # newest first, no gaps, no duplicates
    only_fib = (
        await client.get("/v1/jobs", params={"type": "fibonacci"}, headers=tenant["headers"])
    ).json()
    assert len(only_fib["items"]) == 12
    by_status = (
        await client.get(
            "/v1/jobs",
            params=[("status", "pending"), ("status", "dead")],
            headers=tenant["headers"],
        )
    ).json()
    assert len(by_status["items"]) == 25
    bad = await client.get("/v1/jobs", params={"cursor": "zzz"}, headers=tenant["headers"])
    assert bad.status_code == 422


async def test_cancel_rules(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    job = (await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])).json()
    r = await client.post(f"/v1/jobs/{job['id']}/cancel", headers=tenant["headers"])
    assert r.status_code == 200 and r.json()["status"] == "cancelled"
    again = await client.post(f"/v1/jobs/{job['id']}/cancel", headers=tenant["headers"])
    assert again.status_code == 409
    await sql("UPDATE jobs SET status = 'running' WHERE id = :id", id=job["id"])
    running = await client.post(f"/v1/jobs/{job['id']}/cancel", headers=tenant["headers"])
    assert running.status_code == 409
    missing = await client.post(f"/v1/jobs/{uuid.uuid4()}/cancel", headers=tenant["headers"])
    assert missing.status_code == 404


async def test_retry_rules(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    job = (await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])).json()
    r = await client.post(f"/v1/jobs/{job['id']}/retry", headers=tenant["headers"])
    assert r.status_code == 409  # pending is not retryable
    await sql(
        "UPDATE jobs SET status = 'dead', attempts = 5, last_error = 'boom', finished_at = now() "
        "WHERE id = :id",
        id=job["id"],
    )
    r = await client.post(f"/v1/jobs/{job['id']}/retry", headers=tenant["headers"])
    assert r.status_code == 200
    out = r.json()
    assert out["status"] == "pending" and out["attempts"] == 0 and out["finished_at"] is None
    missing = await client.post(f"/v1/jobs/{uuid.uuid4()}/retry", headers=tenant["headers"])
    assert missing.status_code == 404


async def test_batch_create_with_refs(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    body = {
        "jobs": [
            {"ref": "load", "type": "sleep", "depends_on_refs": ["a", "b"]},
            {"ref": "a", "type": "sleep", "depends_on_refs": ["extract"]},
            {"ref": "b", "type": "sleep", "depends_on_refs": ["extract"]},
            {"ref": "extract", "type": "sleep", "idempotency_key": "extract-1"},
        ]
    }
    r = await client.post("/v1/jobs/batch", json=body, headers=tenant["headers"])
    assert r.status_code == 201, r.text
    out = r.json()
    assert out["created"] == 4
    items = out["items"]
    by_ref = dict(zip(["load", "a", "b", "extract"], items, strict=True))
    assert by_ref["extract"]["status"] == "pending"
    assert {by_ref[k]["status"] for k in ("load", "a", "b")} == {"blocked"}
    assert set(by_ref["load"]["depends_on"]) == {by_ref["a"]["id"], by_ref["b"]["id"]}
    # Replaying the batch reuses the idempotent item.
    again = await client.post("/v1/jobs/batch", json=body, headers=tenant["headers"])
    assert again.json()["existing"] == 1 and again.json()["created"] == 3


async def test_batch_rejects_cycles_and_unknown_refs(
    client: httpx.AsyncClient, tenant: dict[str, Any]
) -> None:
    cyc = {
        "jobs": [
            {"ref": "a", "type": "sleep", "depends_on_refs": ["c"]},
            {"ref": "b", "type": "sleep", "depends_on_refs": ["a"]},
            {"ref": "c", "type": "sleep", "depends_on_refs": ["b"]},
        ]
    }
    r = await client.post("/v1/jobs/batch", json=cyc, headers=tenant["headers"])
    assert r.status_code == 422 and "cycle" in r.json()["detail"]
    assert (await sql("SELECT count(*) AS n FROM jobs"))[0]["n"] == 0  # atomic: nothing written
    unknown = {"jobs": [{"type": "sleep", "depends_on_refs": ["ghost"]}]}
    r = await client.post("/v1/jobs/batch", json=unknown, headers=tenant["headers"])
    assert r.status_code == 422
    dup = {"jobs": [{"ref": "x", "type": "sleep"}, {"ref": "x", "type": "sleep"}]}
    r = await client.post("/v1/jobs/batch", json=dup, headers=tenant["headers"])
    assert r.status_code == 422


async def test_batch_is_atomic(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    body = {"jobs": [{"type": "sleep"}, {"type": "sleep"}, {"type": "does-not-exist"}]}
    r = await client.post("/v1/jobs/batch", json=body, headers=tenant["headers"])
    assert r.status_code == 400
    assert (await sql("SELECT count(*) AS n FROM jobs"))[0]["n"] == 0


async def test_absolute_run_at(client: httpx.AsyncClient, tenant: dict[str, Any]) -> None:
    r = await client.post(
        "/v1/jobs",
        json={"type": "sleep", "run_at": "2030-05-01T10:00:00+05:30"},
        headers=tenant["headers"],
    )
    assert r.status_code == 201
    assert r.json()["run_at"].startswith("2030-05-01T04:30:00")


async def test_unhandled_errors_are_problem_json(
    client: httpx.AsyncClient, tenant: dict[str, Any], monkeypatch: Any
) -> None:
    from taskflow.db.repositories import jobs as repo

    async def boom(*a: Any, **k: Any) -> None:
        raise RuntimeError("kaboom")

    monkeypatch.setattr(repo, "list_runs", boom)
    job = (await client.post("/v1/jobs", json={"type": "sleep"}, headers=tenant["headers"])).json()
    from taskflow.api.app import create_app

    app = create_app()
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        r = await c.get(f"/v1/jobs/{job['id']}/runs", headers=tenant["headers"])
    assert r.status_code == 500 and r.json()["title"] == "Internal error"
    assert "kaboom" not in r.text  # no internals leaked
