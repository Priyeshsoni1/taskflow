"""The headline test: 2,000 jobs, 8 concurrent workers, zero duplicate executions."""

from __future__ import annotations

import asyncio
import time
import uuid
from typing import Any

import pytest

from taskflow.config import get_settings
from taskflow.worker.runner import Worker
from tests.conftest import sql

N_JOBS = 2_000
N_WORKERS = 8


@pytest.mark.slow
async def test_no_duplicate_execution_with_8_workers(tenant: dict[str, Any]) -> None:
    # Bulk insert straight into Postgres: we are testing the worker side here.
    await sql(
        """
        INSERT INTO jobs (id, tenant_id, type, payload)
        SELECT gen_random_uuid(), :t, 'exactly_once_probe',
               jsonb_build_object('key', 'probe-' || g)
        FROM generate_series(1, :n) AS g
        """,
        t=uuid.UUID(tenant["id"]),
        n=N_JOBS,
    )
    pool = [
        Worker(get_settings(), worker_id=f"proof-{i}", concurrency=16, batch_size=16)
        for i in range(N_WORKERS)
    ]
    tasks = [asyncio.create_task(w.run()) for w in pool]
    started = time.monotonic()
    deadline = started + 120
    while time.monotonic() < deadline:
        done = (await sql("SELECT count(*) AS n FROM jobs WHERE status = 'succeeded'"))[0]["n"]
        if done == N_JOBS:
            break
        await asyncio.sleep(0.2)
    elapsed = time.monotonic() - started
    for w in pool:
        w.request_stop()
    await asyncio.gather(*tasks)

    statuses = await sql("SELECT status, count(*) AS n FROM jobs GROUP BY status")
    assert statuses == [{"status": "succeeded", "n": N_JOBS}]
    probe = (
        await sql(
            "SELECT count(*) AS rows, sum(executions) AS execs, max(executions) AS mx "
            "FROM exactly_once_probe"
        )
    )[0]
    assert probe["rows"] == N_JOBS
    assert probe["execs"] == N_JOBS and probe["mx"] == 1  # no job ran twice
    runs = (await sql("SELECT count(*) AS n FROM job_runs"))[0]["n"]
    assert runs == N_JOBS  # exactly one attempt per job
    per_worker = await sql("SELECT worker_id, count(*) AS n FROM job_runs GROUP BY worker_id")
    assert len(per_worker) == N_WORKERS  # the load really was spread out
    print(f"\n{N_JOBS} jobs on {N_WORKERS} workers in {elapsed:.2f}s")
