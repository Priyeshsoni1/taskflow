# TaskFlow: a distributed job scheduler on PostgreSQL

[![CI](https://github.com/Priyeshsoni1/taskflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Priyeshsoni1/taskflow/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12-blue)
![Coverage](https://img.shields.io/badge/coverage-92%25-brightgreen)
![License](https://img.shields.io/badge/license-MIT-lightgrey)

TaskFlow is a multi-tenant job scheduling service I built from scratch, with **no Celery, RQ or
queue library**: the queue *is* PostgreSQL. Clients submit one-off, delayed, recurring (cron)
or dependent (DAG) jobs over a REST API. Horizontally scalable workers claim them with
`SELECT … FOR UPDATE SKIP LOCKED`, hold them under leases kept alive by heartbeats, and
report results through *fenced* updates, so a crashed or paused worker can never lose a job or
overwrite someone else's result. Retries use exponential backoff with jitter, poison jobs end in a
dead-letter state, and every state change streams live to the browser over Server-Sent Events.

**Live demo:** `https://<your-project>.vercel.app` (set this after deploying, see [docs/DEPLOY.md](docs/DEPLOY.md))

![TaskFlow console](docs/images/console.png)

## Highlights (all measured, see [Benchmarks](#benchmarks))

* **Zero duplicate executions**: 2,000 jobs, 8 concurrent workers, exactly 2,000 probe rows
  (`tests/chaos/test_concurrency_proof.py`, runs in CI)
* **Crash recovery**: a worker killed mid-job is detected by lease expiry; the job is retried on
  another worker and the zombie's late result is rejected by fencing
* **18,229 jobs/min** peak worker throughput, **0 failed requests** across 15,957 API calls
  under load, all on a 2-vCPU machine
* **134 tests, 92% coverage**, against real PostgreSQL and Redis (no mocks for the database)

## Architecture

```mermaid
flowchart LR
    C[Client / Console] -- HTTPS --> API[API<br/>FastAPI]
    API -- insert, read --> PG[(PostgreSQL<br/>source of truth)]
    API -- token bucket Lua --> R[(Redis<br/>optional)]
    R -- pub/sub --> API
    API -- SSE --> C
    W1[Worker 1] & W2[Worker 2] & WN[Worker N] -- "claim (SKIP LOCKED)<br/>heartbeat, complete (fenced)" --> PG
    W1 & W2 & WN -- publish events --> R
    S[Scheduler<br/>leader-elected] -- "due cron → job<br/>(idempotency key)" --> PG
    S -. "SET NX PX lock" .-> R
    RP[Reaper] -- "expired leases → retry / dead" --> PG
```

One Docker image runs four roles: `python -m taskflow api | worker | scheduler | reaper`.
**PostgreSQL is the only source of truth.** Redis carries rate limiting, leader election and live
events. If Redis goes down, jobs keep flowing: rate limiting fails open, the scheduler relies on
its idempotency keys, and the SSE stream falls back to polling Postgres.

More detail, including the job state machine and the failure-mode table, is in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Design trade-offs are recorded as ADRs in
[docs/DECISIONS.md](docs/DECISIONS.md).

## Features

| Area | What it does |
|---|---|
| Claiming | `FOR UPDATE SKIP LOCKED` batch claim in one statement (claim and history row in a single round trip), priority then `run_at` ordering, partial indexes so the hot path only touches claimable rows |
| Reliability | Leases and heartbeats (every lease/3), reaper for expired leases, fencing token (`locked_by` + attempt number) on every completion, graceful SIGTERM drain that releases unfinished jobs without charging an attempt |
| Retries | `min(max, base · 2^(n-1)) · U(0.5, 1.5)` backoff with jitter, per-job timeouts, `PermanentError` to skip retries, `dead` state, manual retry |
| Idempotency | `Idempotency-Key` header (201 then 200 on replay, 409 if reused with a different body), safe under concurrent duplicate requests |
| Scheduling | Cron with IANA timezones and documented DST behaviour, Redis leader election, `sched:{id}:{fire_time}` keys make split-brain double fires harmless, no backfill storms |
| Dependencies | DAG via `depends_on` (or refs inside a batch), `blocked → pending` unblocking in the parent's transaction, recursive cascade-cancel, cycle detection |
| Multi-tenancy | Hashed API keys, per-tenant token-bucket rate limit (atomic Lua), per-tenant max concurrency enforced in the claim query |
| Real time | SSE per job over Redis pub/sub, with Postgres polling as the fallback |
| Observability | Prometheus metrics (throughput, duration, lag, queue depth, lease expiries, fenced completions, HTTP latency), provisioned Grafana dashboard, structlog JSON logs carrying `request_id`, `tenant_id`, `job_id`, `worker_id`, `attempt` |
| API | RFC 7807 `problem+json` errors, `X-Request-ID` on every response, keyset (cursor) pagination, batch create of up to 500 jobs in one transaction |
| Console | A dependency-free web console: live pipeline of states, throughput chart, job drawer with attempt timeline and a live event stream, job composer, schedules and workers views |

## Quickstart

```bash
git clone https://github.com/Priyeshsoni1/taskflow.git && cd taskflow
cp .env.example .env
make up      # postgres, redis, migrate, api, 3 workers, 2 schedulers, reaper, prometheus, grafana
make seed    # demo tenant (prints its API key), 3 cron schedules, a sample DAG
```

* Console: <http://localhost:8000> (paste the API key from `make seed`)
* API docs (OpenAPI): <http://localhost:8000/docs>
* Grafana: <http://localhost:3000> (dashboard "TaskFlow")
* Prometheus: <http://localhost:9090>

Without Docker (Python 3.12, local Postgres and Redis):

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
export DATABASE_URL=postgresql://postgres@localhost:5432/taskflow ADMIN_KEY=dev-admin-key
python -m taskflow migrate
python -m taskflow seed
EMBEDDED_WORKERS=true python -m taskflow api      # API + worker + scheduler + reaper in one process
```

## Using the API

```bash
export TF=http://localhost:8000 KEY=tf_...   # key from `make seed` or POST /admin/tenants

# Create a tenant (admin)
curl -X POST $TF/admin/tenants -H "X-Admin-Key: dev-admin-key" \
  -H "Content-Type: application/json" -d '{"name":"acme","rate_limit_per_minute":600}'

# Submit a job, idempotently
curl -X POST $TF/v1/jobs -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-1042" \
  -d '{"type":"generate_report","payload":{"rows":500},"priority":5,"max_attempts":3}'

# Run B after A
curl -X POST $TF/v1/jobs -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"type":"sleep","payload":{"seconds":1},"depends_on":["<job A id>"]}'

# A whole pipeline in one transaction (refs resolve inside the batch)
curl -X POST $TF/v1/jobs/batch -H "X-API-Key: $KEY" -H "Content-Type: application/json" -d '{
  "jobs": [
    {"ref":"extract","type":"sleep","payload":{"seconds":1}},
    {"ref":"transform","type":"fibonacci","payload":{"n":20000},"depends_on_refs":["extract"]},
    {"ref":"load","type":"generate_report","depends_on_refs":["transform"]}
  ]}'

# Cron in a timezone
curl -X POST $TF/v1/schedules -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"name":"nightly","cron_expr":"0 2 * * *","timezone":"Asia/Kolkata","job_type":"generate_report"}'

# Follow a job live (Server-Sent Events)
curl -N $TF/v1/jobs/<id>/events -H "X-API-Key: $KEY"

# Attempt history, cancel, retry, stats
curl $TF/v1/jobs/<id>/runs -H "X-API-Key: $KEY"
curl -X POST $TF/v1/jobs/<id>/cancel -H "X-API-Key: $KEY"
curl -X POST $TF/v1/jobs/<id>/retry  -H "X-API-Key: $KEY"
curl $TF/v1/stats -H "X-API-Key: $KEY"
```

| Method | Path | Notes |
|---|---|---|
| POST | `/v1/jobs` | 201 created, 200 on idempotent replay, 409 on key reuse with a different body, 429 + `Retry-After` when rate limited |
| POST | `/v1/jobs/batch` | up to 500 jobs, atomic, intra-batch `depends_on_refs`, cycle detection |
| GET | `/v1/jobs` | filters `status` (repeatable), `type`, `created_after`; `cursor` keyset pagination |
| GET | `/v1/jobs/{id}`, `/v1/jobs/{id}/runs` | job and per-attempt history |
| POST | `/v1/jobs/{id}/cancel` | pending, blocked or failed (awaiting retry) only, else 409; cascades to dependents |
| POST | `/v1/jobs/{id}/retry` | dead or cancelled only, else 409; attempts reset |
| GET | `/v1/jobs/{id}/events` | SSE; `?api_key=` supported because `EventSource` cannot set headers |
| CRUD | `/v1/schedules[/{id}]`, `POST /v1/schedules/{id}/trigger` | cron validated on create |
| GET | `/v1/workers`, `/v1/stats`, `/v1/stats/timeseries`, `/v1/tasks` | ops |
| GET | `/healthz`, `/readyz`, `/metrics` | liveness, readiness (DB required, Redis reported), Prometheus |
| POST | `/admin/tenants` | `X-Admin-Key`; returns the API key once, stores only its SHA-256 |

## Built-in handlers

Handlers are plain async functions registered with a decorator; payloads are validated with
Pydantic **at submit time**, so malformed jobs never enter the queue.

```python
@task("http_request", payload_model=HttpPayload)
async def http_request_task(ctx: TaskContext, payload: dict) -> dict:
    resp = await ctx.http.request(payload["method"], payload["url"], json=payload.get("body"))
    if resp.status_code >= 500:
        raise RuntimeError("upstream 5xx")  # retried with backoff
    if resp.status_code >= 400:
        raise PermanentError("upstream 4xx")  # straight to dead
    return {"status_code": resp.status_code}
```

`sleep`, `http_request`, `flaky`, `fibonacci` (CPU work via `asyncio.to_thread`),
`generate_report` (CSV in the result), `exactly_once_probe` (proves no double execution).

## Benchmarks

All numbers below were measured, not estimated. Machine: Intel Xeon @ 2.10 GHz, **2 usable
vCPUs**, 8 GB RAM, Linux, PostgreSQL 16, Python 3.12. PostgreSQL, Redis, the workers and the
load generator all share those 2 vCPUs. Raw output: [`loadtest/results/`](loadtest/results).

**Worker throughput**: `python loadtest/benchmark.py --jobs 5000 --workers 1 2 4 8`.
5,000 `sleep(0.05)` jobs become due at the same instant; each worker process has 32 handler
slots and claims up to 32 jobs per round trip. Timings come from database timestamps.

| Worker processes | Wall time (s) | Throughput (jobs/min) | Start lag p50 (ms) | Start lag p95 (ms) | End-to-end p95 (ms) | Duplicate runs |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 24.31 | 12,341 | 12,469 | 23,119 | 23,184 | 0 |
| 2 | 18.08 | 16,590 | 8,975 | 17,069 | 17,212 | 0 |
| 4 | 16.46 | 18,229 | 8,377 | 15,437 | 15,681 | 0 |
| 8 | 18.58 | 16,149 | 9,024 | 17,140 | 17,595 | 0 |

The curve flattens after two processes because the box runs out of CPU, not because of lock
contention: during the 4-process run, Postgres backends sat in `ClientRead`, waiting on CPU-starved
Python clients, and disabling `synchronous_commit` changed nothing. Start lag here is backlog
drain time (5,000 jobs due at once), not idle pickup latency.

**API submission** (Locust, 50 users, 60 s, one Uvicorn process):

| Endpoint | Requests | Failures | req/s | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| `POST /v1/jobs` | 10,604 | 0 | 176.6 | 140 | 290 | 420 |
| `POST /v1/jobs` + `Idempotency-Key` | 2,122 | 0 | 35.3 | 150 | 310 | 440 |
| `GET /v1/jobs/{id}` | 2,179 | 0 | 36.3 | 100 | 260 | 410 |
| All | 15,957 | 0 | 265.8 | 140 | 290 | 420 |

**Correctness under concurrency** (`pytest tests/chaos/test_concurrency_proof.py`): 2,000
`exactly_once_probe` jobs on 8 concurrent workers finished in about 15 s with 2,000 probe rows,
`max(executions) = 1` and exactly one `job_runs` row per job.

## Observability

<!-- Grafana screenshot: run `make up`, open http://localhost:3000, save as docs/images/grafana.png
     and replace this comment with: ![Grafana dashboard](docs/images/grafana.png) -->
> Grafana screenshot: add one after `make up` (see the comment in this file).

The provisioned dashboard shows throughput by outcome, p50/p95/p99 duration, start lag, queue
depth by status, retries, dead jobs, lease recoveries and fenced completions, API p95 per route
and active workers.

## Tests

```bash
make test            # starts Postgres + Redis with testcontainers
# or point at running servers:
TEST_DATABASE_URL=postgresql://postgres@localhost/taskflow_test \
TEST_REDIS_URL=redis://localhost:6379/1 pytest --cov
```

| Suite | What it proves |
|---|---|
| `tests/unit` | backoff math, cron next-run incl. timezones and both DST transitions, DAG cycle detection, schema validation, URL normalisation |
| `tests/integration` | full API flows, idempotent replay under 20 concurrent duplicates, keyset pagination, cancel/retry rules, rate-limit 429 and fail-open, SSE (Redis and polling fallback), two concurrent schedulers creating one job per fire time, leader election failover, unblock race between two parents finishing at once |
| `tests/chaos` | worker killed mid-job is recovered by the reaper and finished elsewhere; stale completion rejected by fencing; graceful drain and release; a real `python -m taskflow worker` process drained by SIGTERM; 2,000 jobs on 8 workers with zero duplicates |

## Deploying

The free deployment uses **Vercel** (API, console and serverless workers) + **Neon** (Postgres)
+ **Upstash** (Redis). Vercel has no long-running processes, so workers run in bounded bursts
through `/internal/tick` (Vercel Cron, an external cron, or the console's *Run workers* button).
For always-on workers, the same image runs anywhere containers run. Step-by-step instructions are
in [docs/DEPLOY.md](docs/DEPLOY.md).

## Project layout

```
src/taskflow/
  __main__.py          CLI: api | worker | scheduler | reaper | migrate | seed
  config.py            pydantic-settings, Neon/Heroku URL normalisation
  core/                claim + lease + fencing, backoff, DAG, idempotency
  worker/              runner (semaphore, timeouts), heartbeat, signal handling
  scheduler/           cron (tz + DST), leader election + idempotent fire
  reaper/              expired-lease recovery, stale workers
  api/                 app factory, auth, problem+json, middleware, routers
  db/                  models, engine, repositories
  infra/               redis, Lua token bucket, events, metrics, logging
  tasks/               @task registry and demo handlers
  web/                 the console (HTML, CSS, vanilla JS)
api/index.py           Vercel entrypoint
migrations/            Alembic
tests/                 unit, integration, chaos
loadtest/              benchmark.py, locustfile.py, results/
deploy/                Prometheus + Grafana provisioning
```

## License

MIT. Built by [Priyesh Soni](https://github.com/Priyeshsoni1).
