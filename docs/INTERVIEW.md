# Interview prep: explaining TaskFlow

Questions an interviewer is likely to ask, grouped by build phase, with short answers grounded in
this codebase. File references point at where to look before the interview.

## Phase 0-1: foundations, API, idempotency

**Why build a queue on Postgres instead of using Celery or Kafka?**
Job state needs transactions, rich queries and relational integrity (dependencies,
idempotency, per-tenant limits). Postgres gives all of it with one system to operate, and
enqueueing can share a transaction with the caller's data, with no dual-write. Kafka is a log
for high-volume streams; it has no per-message delay, priority, cancel or status query.
See `docs/DECISIONS.md` ADR-001.

**How does `Idempotency-Key` work, and what happens with two identical requests at the same moment?**
`UNIQUE (tenant_id, idempotency_key)` plus `INSERT … ON CONFLICT DO NOTHING RETURNING`. The
loser's insert waits on the unique index until the winner commits, returns nothing, and we load
the existing row and answer 200. Reusing a key with a different body returns 409. Tested with 20
concurrent duplicates: one 201, nineteen 200s (`tests/integration/test_api_jobs.py`).

**Why keyset pagination instead of OFFSET?**
OFFSET rescans skipped rows (slow on deep pages) and produces gaps and duplicates while new jobs
are inserted. A `(created_at, id)` cursor walks the composite index and is stable under inserts.

**How are API keys stored?**
SHA-256 hash only, looked up through a unique index. The keys are 256-bit random tokens, so a
slow KDF adds nothing; the plaintext is shown once at creation. The admin key is compared with
`hmac.compare_digest` to avoid timing leaks.

## Phase 2: claiming and execution

**Walk me through the claim query. Why `SKIP LOCKED`?**
A CTE selects due jobs by priority then `run_at`, locks them `FOR UPDATE SKIP LOCKED`, flips
them to `running` with a lease, and inserts the `job_runs` rows, all in one statement. `SKIP
LOCKED` means concurrent claimers skip each other's locked rows instead of waiting, so N workers
claim disjoint batches in parallel (`src/taskflow/core/claim.py`).

**How do you bound concurrency inside a worker?**
An `asyncio.Semaphore` caps running handlers, and the claim loop only requests as many jobs as
there are free slots, so a worker never holds leases on jobs it cannot start.

**How do you know two workers never ran the same job?**
`tests/chaos/test_concurrency_proof.py`: 2,000 jobs on 8 concurrent workers; each job inserts a
unique key into a probe table and increments a counter on conflict. Result: 2,000 rows,
`max(executions) = 1`, one `job_runs` row per job.

**What about CPU-bound handlers?**
They run via `asyncio.to_thread`, so they don't block the event loop that also runs heartbeats.
A blocked loop would stop heartbeats and get the job's lease reaped.

## Phase 3: failures, leases, fencing

**A worker dies mid-job. What happens, step by step?**
Heartbeats stop. After `LEASE_SECONDS` the reaper's `SELECT … WHERE lease_expires_at < now()
FOR UPDATE SKIP LOCKED` finds the job, marks the attempt `lost`, and applies normal retry logic
(backoff, or dead if attempts are exhausted). Another worker claims it as attempt 2. Covered by
`tests/chaos/test_crash_recovery.py`.

**What is fencing, and why are leases alone not enough?**
A worker can be paused (GC, partition) past its lease and wake up after someone else took the
job. Every completion has `WHERE locked_by = me AND status = 'running' AND attempts = my_attempt`;
the zombie's update matches 0 rows and its result is discarded. `attempts` is a monotonic
fencing token, so even the same worker id cannot finish an attempt it no longer owns.

**Why heartbeat every lease/3?**
It tolerates two missed beats (slow query, short DB blip) before the job is considered lost, and
one UPDATE extends all of a worker's leases, so the cost is constant regardless of concurrency.

**Explain your backoff formula.**
`min(max, base · 2^(attempts-1)) · U(0.5, 1.5)`. Exponential growth spaces out retries; the cap
bounds the wait; jitter stops jobs that failed together (a downstream outage) from retrying in
lockstep and hammering the dependency when it recovers.

**Exactly-once or at-least-once?**
Exactly-once claiming, at-least-once execution. A crash between the side effect and the success
write means a re-run; true exactly-once would need the side effect inside a distributed
transaction. Handlers get `job_id` and `attempt` to deduplicate side effects.

## Phase 4: dependencies

**Two parents of the same child finish at the same instant. What can go wrong?**
Under READ COMMITTED each transaction sees the other parent as still running, so neither
unblocks the child, which stays blocked forever. I lock the child rows first, then check the
parents in a new statement; that statement takes a fresh snapshot after the lock is granted, so
the second transaction always sees the first parent's success. There is a test that repeats the
race (`test_concurrent_parent_completion_race_unblocks_child`).

**Why not fold the dependency check into the success UPDATE to save a round trip?**
A sub-select inside the UPDATE uses the statement's original snapshot, taken *before* it waited
on a concurrent submitter's `FOR SHARE` lock, so it could miss a child added in that window.

**How do you detect cycles?**
Outside a batch a job can only depend on existing jobs, so new cycles are impossible. Inside a
batch, refs can form one; an iterative DFS (no recursion-limit issues) finds it before anything
is written, and the batch is inserted in topological order.

**What happens to dependents when a parent dies?**
A recursive CTE cancels every transitive blocked descendant in one statement, in the same
transaction as the parent's transition.

## Phase 5: scheduler

**How do you avoid double-firing a cron job with two schedulers?**
Two layers. A Redis leader lease (`SET NX PX`, renewed and released with compare-and-set Lua) so
normally one scheduler works. Correctness doesn't depend on it: due schedules are locked `FOR
UPDATE SKIP LOCKED`, and every fire uses the idempotency key `sched:{id}:{fire_time}`, so even a
split brain creates one job. Tested with two schedulers running concurrently.

**What if Redis is down?**
Every scheduler assumes leadership; the idempotency key still guarantees one job per fire time.

**How do you handle DST?**
Cron is evaluated in the schedule's IANA zone. A nonexistent time (02:30 on spring-forward day)
fires at 03:00; a repeated time (01:30 on fall-back day) fires once. Both are unit-tested.

**The scheduler was down for an hour. Does it fire 60 times?**
No: it fires once for the most recent missed slot and resumes. Backfilling is rarely wanted and
can stampede downstream systems.

## Phase 6: rate limiting, events

**Why a Lua script for rate limiting?**
A token bucket is read-modify-write; across API replicas that races. A Lua script runs atomically
inside Redis. If Redis is down we fail open: losing an optional dependency must not stop intake.

**How does SSE scale, and what if Redis is gone?**
Each stream subscribes to its tenant's pub/sub channel and filters by job id; without Redis it
polls Postgres once a second. Streams are time-bounded and `EventSource` reconnects, which also
fits serverless time limits. Events are only published after commit, so clients never see a
state that was rolled back.

## Phase 7: shutdown, observability

**What happens on SIGTERM?**
Stop claiming, mark draining, wait up to the grace period for in-flight jobs, cancel the rest and
release them to `pending` with `attempts - 1` (not their fault), then mark offline. A real
subprocess gets SIGTERM in `tests/chaos/test_shutdown.py`.

**Which metrics would you alert on?**
Rising `taskflow_job_lag_seconds` p95 (workers can't keep up), `taskflow_queue_depth{status="pending"}`
growing, `rate(taskflow_lease_expired_total)` (crashing workers), dead jobs per minute, and
`taskflow_fenced_completions_total` (pauses or partitions longer than the lease).

## Phase 8: performance

**What throughput did you measure, and what limits it?**
12.3k jobs/min with one worker process and 18.2k with four, on a 2-vCPU machine that also ran
Postgres. It plateaus because the box is CPU-saturated: Postgres backends sat in `ClientRead`
waiting on the Python clients, and turning off `synchronous_commit` changed nothing. I also cut
the success path from three statements to two. On real hardware, workers on separate hosts scale
until Postgres write capacity is the limit.

**How would you scale further?**
Larger claim batches; batched completions; partitioning `jobs` by time and archiving finished
rows to keep indexes and vacuum cheap; several queue tables or shards by tenant; and, if needed,
LISTEN/NOTIFY to cut idle polling.

## Phase 9: deployment

**How do workers run on Vercel, which has no long-running processes?**
`/internal/tick` runs a scheduler pass, a reaper pass and the worker loop for a bounded time, then
drains. It is triggered by Vercel Cron (daily on Hobby), an external per-minute cron, or the
console. It reuses the exact claim, lease and fencing code, so overlapping ticks are safe. The
same image runs always-on workers anywhere containers run.

**Anything special about serverless Postgres?**
No connection pool across invocations (`DB_NULL_POOL=true`), Neon's pooled endpoint, and unique
prepared-statement names with statement caching disabled, because a transaction-mode pooler may
route each transaction to a different server connection.
