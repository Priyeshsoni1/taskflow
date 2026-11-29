# Resume entry

Every number below is measured and reproducible from this repository
(`loadtest/results/`, `tests/chaos/`). Keep the hardware caveat in mind if asked: the throughput
figures come from a 2-vCPU machine shared by PostgreSQL and all workers.

**TaskFlow: Distributed Job Scheduler** | Python, FastAPI, PostgreSQL, Redis, Docker, Vercel
[github.com/Priyeshsoni1/taskflow](https://github.com/Priyeshsoni1/taskflow)

* Built a multi-tenant job scheduler from scratch on PostgreSQL (no Celery or queue library),
  using `FOR UPDATE SKIP LOCKED` claiming, leases with heartbeats and fencing tokens; processed
  **2,000 jobs on 8 concurrent workers with zero duplicate executions** and recovered jobs from
  killed workers automatically.
* Added cron schedules (timezone- and DST-aware, Redis leader election, idempotent fires),
  DAG job dependencies with cascade-cancel, retries with exponential backoff and jitter,
  per-tenant Redis Lua rate limiting and live job events over SSE; covered by **134 tests (92%
  coverage)** against real Postgres and Redis.
* Load-tested with Locust and a custom benchmark: **18,229 jobs/min** worker throughput and
  **0 errors across 15,957 API requests** (p95 290 ms for job submission) on a 2-vCPU box;
  shipped Prometheus metrics, a Grafana dashboard, GitHub Actions CI with GHCR images, and a
  free Vercel + Neon + Upstash deployment.

## Shorter variant (one line per bullet)

* Built a PostgreSQL-backed distributed job queue (SKIP LOCKED, leases, fencing): 2,000 jobs on
  8 workers, zero duplicate runs, automatic crash recovery.
* Cron with DST-safe timezones, DAG dependencies, jittered retries, Redis Lua rate limiting,
  SSE events; 134 tests, 92% coverage on real Postgres/Redis.
* Measured 18.2k jobs/min and 0 errors over 15,957 load-test requests on 2 vCPUs; Prometheus,
  Grafana, CI/CD to GHCR, deployed on Vercel + Neon + Upstash.
