"""Shared fixtures.

Integration tests run against *real* PostgreSQL and Redis. By default they are
started with testcontainers; set TEST_DATABASE_URL / TEST_REDIS_URL to reuse
existing servers instead (CI service containers, or a local install).
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from typing import Any

import httpx
import pytest
from sqlalchemy import text

# Fast timings for tests; must be set before taskflow reads its settings.
os.environ.update(
    {
        "LOG_JSON": "false",
        "LOG_LEVEL": "WARNING",
        "ADMIN_KEY": "test-admin-key",
        "LEASE_SECONDS": "3",
        "WORKER_POLL_INTERVAL": "0.05",
        "SHUTDOWN_GRACE_SECONDS": "5",
        "DB_POOL_SIZE": "20",
        "DB_MAX_OVERFLOW": "40",
        "EMBEDDED_WORKERS": "false",
        "CRON_SECRET": "test-cron-secret",
        "TICK_USER_MAX_SECONDS": "1",
        "TICK_MAX_SECONDS": "1",
        "SSE_MAX_SECONDS": "5",
        "QUEUE_DEPTH_REFRESH_SECONDS": "0",
    }
)

from taskflow.config import get_settings
from taskflow.db.engine import get_sessionmaker
from taskflow.tasks import PermanentError, TaskContext, task

TABLES = "job_dependencies, job_runs, jobs, schedules, tenants, workers, exactly_once_probe"


# ---- test-only handlers ------------------------------------------------------------


@task("test_permanent", description="always raises PermanentError")
async def _permanent(ctx: TaskContext, payload: dict[str, Any]) -> dict[str, Any]:
    raise PermanentError("nope")


@task("test_fail_until", description="fails until attempt >= payload.ok_on")
async def _fail_until(ctx: TaskContext, payload: dict[str, Any]) -> dict[str, Any]:
    if ctx.attempt < int(payload.get("ok_on", 2)):
        raise RuntimeError(f"attempt {ctx.attempt} fails")
    return {"attempt": ctx.attempt}


# ---- infrastructure ---------------------------------------------------------------


@pytest.fixture(scope="session")
def infra_urls() -> Iterator[tuple[str, str]]:
    db_url = os.environ.get("TEST_DATABASE_URL")
    redis_url = os.environ.get("TEST_REDIS_URL")
    containers: list[Any] = []
    if not db_url:
        from testcontainers.postgres import PostgresContainer

        pg = PostgresContainer("postgres:16-alpine", driver=None)
        pg.start()
        containers.append(pg)
        db_url = pg.get_connection_url()
    if not redis_url:
        from testcontainers.redis import RedisContainer

        rc = RedisContainer("redis:7-alpine")
        rc.start()
        containers.append(rc)
        redis_url = f"redis://{rc.get_container_host_ip()}:{rc.get_exposed_port(6379)}/0"
    try:
        yield db_url, redis_url
    finally:
        for c in containers:
            c.stop()


def _configure(db_url: str, redis_url: str | None) -> None:
    os.environ["DATABASE_URL"] = db_url
    if redis_url is None:
        os.environ.pop("REDIS_URL", None)
        os.environ["REDIS_URL"] = ""
    else:
        os.environ["REDIS_URL"] = redis_url
    get_settings.cache_clear()


@pytest.fixture(scope="session")
def migrated(infra_urls: tuple[str, str]) -> None:
    """Fresh schema via the real Alembic migration (sync: runs outside the test loop)."""
    db_url, redis_url = infra_urls
    _configure(db_url, redis_url)
    from alembic import command
    from alembic.config import Config
    from sqlalchemy.ext.asyncio import create_async_engine

    async def reset() -> None:
        eng = create_async_engine(get_settings().async_database_url)
        async with eng.begin() as conn:
            await conn.execute(text("DROP SCHEMA public CASCADE"))
            await conn.execute(text("CREATE SCHEMA public"))
        await eng.dispose()

    asyncio.run(reset())
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    cfg = Config(os.path.join(root, "alembic.ini"))
    cfg.set_main_option("script_location", os.path.join(root, "migrations"))
    command.upgrade(cfg, "head")


@pytest.fixture
async def _clean_db() -> None:
    async with get_sessionmaker()() as session:
        await session.execute(text(f"TRUNCATE {TABLES} CASCADE"))
        await session.commit()
    from taskflow.infra.redis import get_redis

    client = get_redis()
    if client is not None:
        await client.flushdb()


@pytest.fixture(autouse=True)
def clean(request: pytest.FixtureRequest) -> None:
    """Every integration test starts from empty tables and an empty Redis."""
    if "unit" in request.node.nodeid.split("/"):
        return
    infra_urls = request.getfixturevalue("infra_urls")
    request.getfixturevalue("migrated")
    _configure(*infra_urls)
    request.getfixturevalue("_clean_db")


# ---- helpers ----------------------------------------------------------------------


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    from taskflow.api.app import create_app

    app = create_app(get_settings())
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


ADMIN = {"X-Admin-Key": "test-admin-key"}


async def make_tenant(
    client: httpx.AsyncClient, name: str | None = None, **kw: Any
) -> dict[str, Any]:
    body = {"name": name or f"t-{uuid.uuid4().hex[:8]}", **kw}
    resp = await client.post("/admin/tenants", json=body, headers=ADMIN)
    assert resp.status_code == 201, resp.text
    data: dict[str, Any] = resp.json()
    data["headers"] = {"X-API-Key": data["api_key"]}
    return data


@pytest.fixture
async def tenant(client: httpx.AsyncClient) -> dict[str, Any]:
    return await make_tenant(client, rate_limit_per_minute=100_000, max_concurrency=1000)


async def wait_for(
    predicate: Callable[[], Awaitable[bool]], timeout: float = 15.0, interval: float = 0.05
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await predicate():
            return
        await asyncio.sleep(interval)
    raise AssertionError("condition not met within timeout")


async def job_status(job_id: str | uuid.UUID) -> str:
    async with get_sessionmaker()() as session:
        return str(
            (
                await session.execute(
                    text("SELECT status FROM jobs WHERE id = :id"), {"id": str(job_id)}
                )
            ).scalar_one()
        )


async def fetch_job(job_id: str | uuid.UUID) -> dict[str, Any]:
    async with get_sessionmaker()() as session:
        row = (
            await session.execute(text("SELECT * FROM jobs WHERE id = :id"), {"id": str(job_id)})
        ).one()
        return dict(row._mapping)


async def sql(query: str, **params: Any) -> list[dict[str, Any]]:
    async with get_sessionmaker()() as session:
        result = await session.execute(text(query), params)
        rows = [dict(r._mapping) for r in result] if result.returns_rows else []
        await session.commit()
        return rows


@pytest.fixture
async def workers() -> AsyncIterator[Callable[..., Any]]:
    """Start workers as background tasks; stopped (gracefully) at teardown."""
    from taskflow.worker.runner import Worker

    started: list[tuple[Worker, asyncio.Task[None]]] = []

    def start(**kw: Any) -> Worker:
        worker = Worker(get_settings(), **kw)
        started.append((worker, asyncio.create_task(worker.run())))
        return worker

    yield start
    for w, _ in started:
        w.request_stop()
    await asyncio.gather(*(t for _, t in started), return_exceptions=True)
