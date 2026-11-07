"""Demo handlers. Importing this module registers them."""

from __future__ import annotations

import asyncio
import csv
import io
import random
from typing import Any, Literal

import httpx
from pydantic import BaseModel, Field, HttpUrl
from sqlalchemy import text

from taskflow.tasks.registry import PermanentError, TaskContext, task


class SleepPayload(BaseModel):
    seconds: float = Field(default=1.0, ge=0, le=3600)


@task(
    "sleep",
    payload_model=SleepPayload,
    description="Sleeps for N seconds. Used for load testing.",
    example={"seconds": 2},
)
async def sleep_task(ctx: TaskContext, payload: dict[str, Any]) -> dict[str, Any]:
    await asyncio.sleep(float(payload["seconds"]))
    return {"slept": payload["seconds"]}


class HttpPayload(BaseModel):
    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"] = "GET"
    url: HttpUrl
    body: dict[str, Any] | None = None
    headers: dict[str, str] = Field(default_factory=dict)


@task(
    "http_request",
    payload_model=HttpPayload,
    description="Calls an external URL. 5xx is retried, 4xx fails permanently.",
    example={"method": "GET", "url": "https://httpbin.org/status/200"},
)
async def http_request_task(ctx: TaskContext, payload: dict[str, Any]) -> dict[str, Any]:
    try:
        resp = await ctx.http.request(
            payload["method"], payload["url"], json=payload.get("body"), headers=payload["headers"]
        )
    except httpx.TransportError as exc:
        # Network errors are transient: let the retry machinery handle them.
        raise RuntimeError(f"transport error: {exc}") from exc
    if resp.status_code >= 500:
        raise RuntimeError(f"upstream returned {resp.status_code}")
    if resp.status_code >= 400:
        raise PermanentError(f"upstream returned {resp.status_code}")
    return {"status_code": resp.status_code, "bytes": len(resp.content)}


class FlakyPayload(BaseModel):
    fail_rate: float = Field(default=0.5, ge=0, le=1)


@task(
    "flaky",
    payload_model=FlakyPayload,
    description="Fails randomly with the given probability, to demonstrate retries.",
    example={"fail_rate": 0.6},
)
async def flaky_task(ctx: TaskContext, payload: dict[str, Any]) -> dict[str, Any]:
    if random.random() < float(payload["fail_rate"]):
        raise RuntimeError(f"simulated failure on attempt {ctx.attempt}")
    return {"succeeded_on_attempt": ctx.attempt}


class FibPayload(BaseModel):
    n: int = Field(default=30, ge=0, le=100_000)


def _fib(n: int) -> int:
    a, b = 0, 1
    for _ in range(n):
        a, b = b, a + b
    return a


@task(
    "fibonacci",
    payload_model=FibPayload,
    description="CPU-bound work, offloaded with asyncio.to_thread.",
    example={"n": 5000},
)
async def fibonacci_task(ctx: TaskContext, payload: dict[str, Any]) -> dict[str, Any]:
    # CPU work must not block the event loop that also runs heartbeats.
    value = await asyncio.to_thread(_fib, int(payload["n"]))
    # str() of huge ints is capped by Python (int_max_str_digits), so estimate the
    # digit count from the bit length and report the last 12 digits exactly.
    approx_digits = max(1, int(value.bit_length() * 0.30102999566) + 1)
    return {"n": payload["n"], "approx_digits": approx_digits, "last_12_digits": value % 10**12}


class ReportPayload(BaseModel):
    rows: int = Field(default=100, ge=1, le=100_000)


@task(
    "generate_report",
    payload_model=ReportPayload,
    description="Builds a CSV summary and stores it in the job result.",
    example={"rows": 250},
)
async def generate_report_task(ctx: TaskContext, payload: dict[str, Any]) -> dict[str, Any]:
    rows = int(payload["rows"])
    rng = random.Random(str(ctx.job_id))  # deterministic per job: retries yield the same report
    regions = ["north", "south", "east", "west"]
    totals: dict[str, float] = dict.fromkeys(regions, 0.0)
    for _ in range(rows):
        region = rng.choice(regions)
        totals[region] += round(rng.uniform(10, 500), 2)
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["region", "revenue"])
    for region, total in totals.items():
        writer.writerow([region, f"{total:.2f}"])
    return {"rows": rows, "csv": buf.getvalue()}


class ProbePayload(BaseModel):
    key: str = Field(min_length=1, max_length=200)


@task(
    "exactly_once_probe",
    payload_model=ProbePayload,
    description="Inserts a unique key; counts duplicates. Proves no double execution.",
    example={"key": "probe-1"},
)
async def exactly_once_probe_task(ctx: TaskContext, payload: dict[str, Any]) -> dict[str, Any]:
    async with ctx.sessionmaker() as session, session.begin():
        row = await session.execute(
            text(
                """
                INSERT INTO exactly_once_probe (key, job_id) VALUES (:key, :job_id)
                ON CONFLICT (key) DO UPDATE SET executions = exactly_once_probe.executions + 1
                RETURNING executions
                """
            ),
            {"key": payload["key"], "job_id": ctx.job_id},
        )
        executions = int(row.scalar_one())
    return {"key": payload["key"], "executions": executions}
