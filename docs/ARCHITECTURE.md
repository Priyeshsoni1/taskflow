# Architecture

## Components

| Role | Command | Responsibility |
|---|---|---|
| API | `python -m taskflow api` | Auth, validation, rate limiting, enqueue, reads, SSE, console |
| Worker | `python -m taskflow worker` | Claim, execute with bounded concurrency, heartbeat, complete with fencing |
| Scheduler | `python -m taskflow scheduler` | Leader-elected; turns due cron schedules into jobs |
| Reaper | `python -m taskflow reaper` | Recovers jobs whose lease expired, marks silent workers offline |

All four share one image and one codebase. In single-box deployments `EMBEDDED_WORKERS=true`
runs the worker, scheduler and reaper loops as background tasks inside the API process. On
serverless (Vercel) the same loops run in bounded bursts via `/internal/tick`.

## Job state machine

```mermaid
stateDiagram-v2
    [*] --> blocked: submitted with unfinished dependencies
    [*] --> pending: submitted (no deps, or all deps succeeded)
    blocked --> pending: last dependency succeeded
    blocked --> cancelled: a dependency went dead/cancelled (cascade), or user cancel
    pending --> running: claimed (SKIP LOCKED), lease granted
    pending --> cancelled: user cancel
    running --> succeeded: handler returned (fenced update)
    running --> failed: handler raised / timed out, attempts left
    running --> dead: attempts exhausted, or PermanentError
    running --> failed: lease expired (reaper), attempts left
    running --> dead: lease expired (reaper), no attempts left
    running --> pending: graceful shutdown released it (attempt not charged)
    failed --> running: run_at (backoff) reached, claimed again
    failed --> cancelled: user cancel
    dead --> pending: user retry
    cancelled --> pending: user retry
    succeeded --> [*]
```

`failed` means "an attempt failed and a retry is scheduled at `run_at`". It is claimable once
`run_at <= now()`, exactly like `pending`, so the claim query and its partial index cover
`status IN ('pending', 'failed')`. Keeping it separate from `pending` makes "retrying" visible in
the API and console instead of hiding it.

## Claim, lease, heartbeat, fencing

### Claim

```sql
WITH next AS (
  SELECT j.id FROM jobs j JOIN tenants t ON t.id = j.tenant_id
  WHERE j.status IN ('pending','failed') AND j.run_at <= now()
    AND (SELECT count(*) FROM jobs r
         WHERE r.tenant_id = j.tenant_id AND r.status = 'running') < t.max_concurrency
  ORDER BY j.priority DESC, j.run_at
  LIMIT :batch
  FOR UPDATE OF j SKIP LOCKED
), claimed AS (
  UPDATE jobs SET status='running', locked_by=:worker,
    lease_expires_at = now() + make_interval(secs => :lease),
    attempts = attempts + 1, started_at = now()
  FROM next WHERE jobs.id = next.id RETURNING jobs.*
), runs AS (
  INSERT INTO job_runs (job_id, attempt, worker_id, status, started_at)
  SELECT id, attempts, :worker, 'running', started_at FROM claimed RETURNING job_id, id
)
SELECT … FROM claimed JOIN runs …
```

* `FOR UPDATE` locks the candidate rows; `SKIP LOCKED` makes a concurrent claimer *skip* rows
  that another claimer has locked instead of blocking on them. Two workers can never return the
  same row, and nobody queues behind a slow claimer.
* The status flip to `running` happens in the same statement, so after commit the row is no
  longer claimable. Claim and the `job_runs` history row cost one round trip.
* A worker only asks for as many jobs as it has free slots, so it never holds leases on jobs it
  cannot start.
* Partial index `(priority DESC, run_at) WHERE status IN ('pending','failed')` keeps the claim
  path small even with millions of finished jobs in the table.

**Per-tenant max concurrency is approximate.** The `count(*)` of running jobs is read from the
statement snapshot; two workers claiming at the same instant can both see 9/10 and both take one
more. The overshoot is bounded by batch size × concurrent claimers and corrects itself on the
next cycle. An exact limit would need a per-tenant lock (serialising every claim for that
tenant) or a counter row updated on every start and finish (a hot row). For a fairness limit, a
small bounded overshoot is the better trade.

### Lease and heartbeat

Every claimed job gets `lease_expires_at = now() + LEASE_SECONDS`. A heartbeat task in each
worker runs every `LEASE_SECONDS / 3` and extends the lease of *all* of that worker's running jobs
in one UPDATE (`WHERE locked_by = :me AND status = 'running'`). Beating at a third of the lease
tolerates two missed beats (a slow query, a DB blip) before the job is considered lost.

### Reaper

```sql
SELECT … FROM jobs WHERE status = 'running' AND lease_expires_at < now()
FOR UPDATE SKIP LOCKED
```

Expired jobs go through the same retry logic as a handler failure (error
`lease expired (worker crash?)`), and their `job_runs` row is marked `lost`. Because the reaper
holds the row lock, a late heartbeat waits for the reaper's commit, then re-checks
`status = 'running'`, no longer matches, and cannot resurrect the lease. Several reapers can run
at once thanks to `SKIP LOCKED`.

### Fencing

Every completion carries a fencing predicate:

```sql
WHERE id = :id AND locked_by = :me AND status = 'running' AND attempts = :my_attempt
```

If the worker was paused past its lease (GC pause, network partition, laptop lid), the reaper
has re-queued the job, and maybe another worker or even the same worker id claimed it again as
a new attempt. The predicate then matches 0 rows: the zombie's result is discarded, logged, and
counted in `taskflow_fenced_completions_total`. `attempts` is a monotonically increasing fencing
token, so even the same worker id cannot complete an attempt it no longer owns.

## Dependencies

* A job with `depends_on` starts `blocked` unless every parent already succeeded. Parents are
  locked `FOR SHARE` during submission, so a parent finishing at that moment must wait for the
  child's commit, and its unblock step will see the new dependency row.
* When a job succeeds, its blocked children whose parents have **all** succeeded move to
  `pending` in the same transaction. Two parents finishing simultaneously is a classic race
  under READ COMMITTED: each transaction sees the other parent as still running and nobody
  unblocks the child. TaskFlow locks the child rows first, then checks the parents in a *new
  statement*, which takes a fresh snapshot after the lock is granted. The second transaction to
  lock the child is therefore guaranteed to see the first parent's committed success. There is
  a regression test for this race.
* The success update and the unblock step are deliberately separate statements: a sub-select
  inside the success UPDATE would use the snapshot from *before* it waited on a concurrent
  submitter's `FOR SHARE` lock and could miss a just-added child.
* A dead or cancelled job cascade-cancels all transitive blocked dependents with one recursive
  CTE.
* Cycles can only be expressed inside a batch (outside one, a job can only depend on jobs that
  already exist). Batches are checked with an iterative DFS before anything is written, and
  inserted in topological order.

## Scheduler

* The leader holds a Redis lease (`SET key token NX PX ttl`, renewed with a compare-and-pexpire
  Lua script, released with compare-and-delete).
* Each pass selects due schedules `FOR UPDATE SKIP LOCKED` and inserts the job with idempotency
  key `sched:{schedule_id}:{fire_time_iso}` (`ON CONFLICT DO NOTHING`).
* Leadership is an optimisation, not a correctness requirement: during a GC pause two
  schedulers can both believe they lead, and the idempotency key still yields one job per fire
  time (tested with two schedulers running concurrently). If Redis is unavailable, schedulers
  assume leadership for the same reason.
* **No backfill storms**: if the scheduler was down for an hour on a `* * * * *` schedule, it
  fires once for the most recent missed slot and continues with the next future slot.
* **DST**: cron expressions are evaluated in the schedule's IANA timezone. A wall-clock time
  that does not exist (02:30 on spring-forward day) fires at the first valid instant after the
  gap (03:00). A wall-clock time that occurs twice (01:30 on fall-back day) fires once, like
  classic cron.

## Rate limiting

A per-tenant token bucket lives in a Redis hash and is updated atomically by a Lua script
(`infra/ratelimit.lua`), so API replicas never race on read-modify-write. Capacity equals one
minute of quota; batch submissions cost one token per job. On rejection the API returns 429 with
`Retry-After`. If Redis is unreachable the limiter **fails open** and logs a warning: an outage
of an optional dependency must not stop job intake.

## Events

After every committed state change (never before), the API or worker publishes
`{"job_id", "status", "ts"}` to `jobs:{tenant_id}`. Publishing is fire-and-forget; a Redis error
is logged and never fails a job. `GET /v1/jobs/{id}/events` sends a snapshot, then status events,
then `end` on a terminal state. Without Redis it polls Postgres once a second. Streams are
bounded by `SSE_MAX_SECONDS` and the browser's `EventSource` reconnects automatically. That
fits serverless function time limits too.

## Graceful shutdown

On SIGTERM or SIGINT the worker:

1. marks itself `draining` and stops claiming;
2. waits up to `SHUTDOWN_GRACE_SECONDS` for in-flight handlers;
3. cancels the stragglers and releases their jobs back to `pending` with `attempts - 1` (an
   interrupted attempt is not the job's fault) and marks their `job_runs` rows `released`;
4. marks itself `offline`.

Fencing keeps step 3 safe even if a straggler finishes at the same moment. Docker Compose sets
`stop_grace_period: 40s` (longer than the default 30 s grace) so the drain is not cut short.

## Failure modes

| Failure | What happens | Data loss? |
|---|---|---|
| Worker crashes (kill -9, OOM, node loss) | Heartbeats stop; after `LEASE_SECONDS` the reaper re-queues the job with backoff (or marks it dead if attempts are exhausted). The attempt is recorded as `lost`. | No. The job runs again (at-least-once). |
| Worker paused past its lease, then resumes | Reaper re-queued the job; the zombie's completion fails the fencing predicate and is discarded. | No. Only the current owner's result is stored. |
| Database restart / failover | Claims fail and back off exponentially; completions retry briefly. If a completion cannot be written at all, the lease expires and the job is retried. | No committed state is lost; a job may run twice, so handlers should be idempotent. |
| Redis down | Rate limiting fails open, schedulers assume leadership (idempotency keys prevent duplicates), events are dropped, SSE falls back to polling. Jobs keep flowing. | No job data (Redis holds none). |
| Two schedulers both think they lead | Both fire the same slot; the unique `(tenant_id, idempotency_key)` constraint keeps one job. | No duplicates. |
| Network partition between a worker and the DB | The worker cannot heartbeat; its leases expire and the reaper hands the jobs to healthy workers. When the partition heals, fencing rejects the stale worker's results. | No. |
| API replica dies mid-request | The transaction rolls back. Clients retry with the same `Idempotency-Key` and get the original job if it had committed. | No duplicates when clients use idempotency keys. |
| Poison job (always fails) | Retries with backoff until `max_attempts`, then `dead`; dependents are cascade-cancelled. | Visible in the API and console, retryable manually. |
| Handler hangs | `asyncio.wait_for(timeout_seconds)` turns it into a failed attempt. | No. |

## Delivery semantics

TaskFlow guarantees **exactly-once claiming** (at most one live lease per job at any time) and
**at-least-once execution**. A worker can die after doing the side effect but before recording
success, so the job may run again. That is unavoidable without two-phase commit with the side
effect's system. The remedy is idempotent handlers: `TaskContext` exposes `job_id` and `attempt`
for that purpose, and the `exactly_once_probe` handler shows the pattern (a unique key in the
side effect's own store).
