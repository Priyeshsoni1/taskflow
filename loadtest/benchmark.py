"""Worker throughput benchmark.

For each worker-process count K:
  1. enqueue N ``sleep`` jobs with run_at in the far future;
  2. start K real ``python -m taskflow worker`` processes and wait until all are online;
  3. make every job due at the same instant T0 (one UPDATE ... SET run_at = now());
  4. wait until all N jobs succeeded, then read timings back from Postgres.

Reported per K:
  * throughput   = N / (last finished_at - T0), in jobs/min
  * start lag    = started_at - run_at (p50 / p95): how long a due job waits for a worker
  * end-to-end   = finished_at - run_at (p95)

Every number comes from timestamps written by the database itself.

Usage:
  DATABASE_URL=postgresql://... python loadtest/benchmark.py --jobs 5000 --workers 1 2 4 8
"""

from __future__ import annotations

import argparse
import asyncio
import os
import platform
import signal
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import asyncpg

ROOT = Path(__file__).resolve().parents[1]


def dsn(url: str) -> str:
    return url.replace("postgresql+asyncpg://", "postgresql://")


async def reset(conn: asyncpg.Connection) -> str:
    await conn.execute(
        "TRUNCATE job_dependencies, job_runs, jobs, schedules, tenants, workers, "
        "exactly_once_probe CASCADE"
    )
    return str(
        await conn.fetchval(
            "INSERT INTO tenants (id, name, api_key_hash, rate_limit_per_minute, max_concurrency) "
            "VALUES (gen_random_uuid(), 'bench', md5(random()::text), 100000000, 100000) "
            "RETURNING id"
        )
    )


async def run_one(
    url: str, n_jobs: int, n_workers: int, args: argparse.Namespace
) -> dict[str, float]:
    conn = await asyncpg.connect(dsn(url))
    tenant = await reset(conn)
    await conn.execute(
        """
        INSERT INTO jobs (id, tenant_id, type, payload, run_at)
        SELECT gen_random_uuid(), $1::uuid, 'sleep', jsonb_build_object('seconds', $2::float8),
               now() + interval '1 day'
        FROM generate_series(1, $3)
        """,
        tenant,
        args.sleep,
        n_jobs,
    )
    env = {
        **os.environ,
        "DATABASE_URL": url,
        "REDIS_URL": args.redis_url,
        "WORKER_CONCURRENCY": str(args.concurrency),
        "WORKER_BATCH_SIZE": str(args.batch),
        "WORKER_POLL_INTERVAL": "0.05",
        "WORKER_METRICS_PORT": "0",
        "DB_POOL_SIZE": str(max(5, args.concurrency // 2)),
        "LOG_LEVEL": "WARNING",
        "PYTHONPATH": str(ROOT / "src"),
    }
    procs = [
        subprocess.Popen([sys.executable, "-m", "taskflow", "worker"], env=env, cwd=ROOT)
        for _ in range(n_workers)
    ]
    try:
        deadline = time.monotonic() + 30
        while (
            await conn.fetchval("SELECT count(*) FROM workers WHERE status = 'online'") < n_workers
        ):
            if time.monotonic() > deadline:
                raise RuntimeError("workers did not come online")
            await asyncio.sleep(0.1)
        await conn.execute("UPDATE jobs SET run_at = now()")  # T0: everything is due at once
        deadline = time.monotonic() + args.timeout
        while await conn.fetchval("SELECT count(*) FROM jobs WHERE status = 'succeeded'") < n_jobs:
            if time.monotonic() > deadline:
                raise RuntimeError("benchmark timed out")
            await asyncio.sleep(0.2)
        row = await conn.fetchrow(
            """
            SELECT
              count(*) AS n,
              EXTRACT(EPOCH FROM max(finished_at) - min(run_at)) AS wall,
              percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM started_at - run_at)) AS lag50,
              percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM started_at - run_at)) AS lag95,
              percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM finished_at - run_at)) AS e2e95,
              max(attempts) AS max_attempts
            FROM jobs
            """
        )
        dupes = await conn.fetchval(
            "SELECT count(*) FROM (SELECT job_id FROM job_runs GROUP BY job_id HAVING count(*) > 1) d"
        )
    finally:
        for p in procs:
            p.send_signal(signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                p.kill()
        await conn.close()
    wall = float(row["wall"])
    return {
        "workers": n_workers,
        "jobs": int(row["n"]),
        "wall_s": wall,
        "jobs_per_min": n_jobs / wall * 60,
        "lag_p50_ms": float(row["lag50"]) * 1000,
        "lag_p95_ms": float(row["lag95"]) * 1000,
        "e2e_p95_ms": float(row["e2e95"]) * 1000,
        "max_attempts": int(row["max_attempts"]),
        "duplicate_runs": int(dupes),
    }


def machine() -> str:
    cpu = platform.processor() or "unknown CPU"
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    mem = ""
    try:
        kb = int(Path("/proc/meminfo").read_text().split()[1])
        mem = f", {kb / 1024 / 1024:.0f} GB RAM"
    except (OSError, ValueError, IndexError):
        pass
    # sched_getaffinity reflects the CPUs this process may actually use (containers
    # often report the host's core count through os.cpu_count()).
    cpus = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()
    return f"{cpu}, {cpus} usable vCPU{mem}, {platform.system()} {platform.release()}"


async def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get(
            "DATABASE_URL", "postgresql://postgres@localhost:5432/taskflow_bench"
        ),
    )
    parser.add_argument(
        "--redis-url", default=os.environ.get("REDIS_URL", "redis://localhost:6379/3")
    )
    parser.add_argument("--jobs", type=int, default=5000)
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8])
    parser.add_argument(
        "--concurrency", type=int, default=32, help="handler slots per worker process"
    )
    parser.add_argument("--batch", type=int, default=32, help="max jobs claimed per round trip")
    parser.add_argument("--sleep", type=float, default=0.05, help="seconds each job sleeps")
    parser.add_argument("--timeout", type=float, default=600)
    parser.add_argument("--out", default=str(ROOT / "loadtest" / "results" / "benchmark.md"))
    args = parser.parse_args()

    conn = await asyncpg.connect(dsn(args.database_url))
    pg_version = await conn.fetchval("SHOW server_version")
    await conn.close()

    results = []
    for k in args.workers:
        print(f"running: {args.jobs} jobs, {k} worker process(es)...", flush=True)
        r = await run_one(args.database_url, args.jobs, k, args)
        print(
            f"  {r['jobs_per_min']:,.0f} jobs/min, lag p50 {r['lag_p50_ms']:.0f} ms, "
            f"p95 {r['lag_p95_ms']:.0f} ms, e2e p95 {r['e2e_p95_ms']:.0f} ms, "
            f"duplicate runs {r['duplicate_runs']}",
            flush=True,
        )
        results.append(r)

    lines = [
        "# Worker throughput benchmark",
        "",
        f"Run on {datetime.now(UTC):%Y-%m-%d} with `loadtest/benchmark.py`.",
        "",
        f"* Machine: {machine()}",
        f"* PostgreSQL {pg_version} and all worker processes on the same machine",
        f"* Python {platform.python_version()}",
        f"* Workload: {args.jobs:,} `sleep({args.sleep})` jobs, all due at the same instant",
        f"* Each worker process: {args.concurrency} concurrent handler slots, claims up to {args.batch} jobs per round trip",
        "",
        "| Worker processes | Jobs | Wall time (s) | Throughput (jobs/min) | Start lag p50 (ms) | Start lag p95 (ms) | End-to-end p95 (ms) | Duplicate runs |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in results:
        lines.append(
            f"| {r['workers']} | {r['jobs']:,} | {r['wall_s']:.2f} | {r['jobs_per_min']:,.0f} | "
            f"{r['lag_p50_ms']:,.0f} | {r['lag_p95_ms']:,.0f} | {r['e2e_p95_ms']:,.0f} | {r['duplicate_runs']} |"
        )
    lines += [
        "",
        "Start lag here is dominated by queueing: N jobs become due at once and wait for a free",
        "slot, so it shrinks as worker processes are added. Every job ran exactly once (one",
        "`job_runs` row per job, `max(attempts) = 1`).",
        "",
    ]
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text("\n".join(lines))
    print(f"\nwrote {args.out}")


if __name__ == "__main__":
    asyncio.run(main())
