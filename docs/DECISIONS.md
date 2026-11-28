# Architecture decision records

## ADR-001: PostgreSQL as the queue instead of Kafka, RabbitMQ or SQS

**Context.** Jobs need durable state, rich queries (by tenant, status, schedule), transactional
dependency updates, idempotency and an audit trail of attempts.

**Decision.** Store jobs in PostgreSQL and build the queue semantics on top of it.

**Why.**
* One source of truth: enqueueing a job can share a transaction with the caller's own data,
  with no dual-write problem between a database and a broker.
* Dependencies, cascade cancels, idempotency and per-tenant limits are relational problems;
  SQL with row locks expresses them directly.
* Operability: one stateful system to back up, monitor and fail over.
* Brokers like Kafka are built for very high-volume streams; a job scheduler needs priorities,
  delays, retries with per-job backoff, cancellation and status queries, which a log does not
  give you without a separate state store.

**Trade-offs.** Throughput is bounded by write capacity on the jobs table (thousands of jobs per
second on modest hardware, not millions). Hot rows create dead tuples, so autovacuum must keep
up. Partial indexes keep the hot paths small. Finished jobs should be archived or partitioned
by time at large scale.

## ADR-002: `FOR UPDATE SKIP LOCKED` for claiming

**Options considered.**
1. `SELECT … FOR UPDATE` (no skip): correct, but every worker queues behind the first one;
   throughput collapses to one claimer at a time.
2. Optimistic `UPDATE … WHERE status = 'pending'` on a pre-selected id: lots of wasted work and
   retries when workers collide on the same head-of-queue rows.
3. Advisory locks: work, but need extra bookkeeping and are easy to leak.
4. **`SKIP LOCKED`**: each claimer locks a disjoint set of rows; rows locked by an in-flight
   claim are simply skipped.

**Decision.** Option 4, with claim, status flip and history row in one statement.

**Consequence.** Ordering is "best effort" across concurrent claimers (a skipped row may run a
few milliseconds after a lower-priority one). That is acceptable for a job queue.

## ADR-003: At-least-once execution, exactly-once claiming

Exactly-once *execution* across a process boundary and an external side effect is not
achievable without the side effect taking part in a distributed transaction. TaskFlow instead
guarantees:

* **exactly-once claiming**: no two workers hold a live lease on the same job (`SKIP LOCKED`,
  plus fencing on completion);
* **at-least-once execution**: a job whose worker dies is re-run (leases plus reaper);
* **idempotency tools** so duplicates are harmless: `Idempotency-Key` on submission,
  deterministic scheduler keys, and `job_id`/`attempt` in the handler context so handlers can
  deduplicate side effects.

The concurrency proof (2,000 jobs, 8 workers, zero duplicate executions) shows that in the
absence of crashes every job runs exactly once.

## ADR-004: Redis is optional by design

Redis holds no job state. It provides rate limiting, scheduler leader election and pub/sub for
live events, all of which degrade safely:

| Feature | Without Redis |
|---|---|
| Rate limiting | fails open (requests allowed, warning logged) |
| Leader election | every scheduler acts as leader; idempotency keys plus `SKIP LOCKED` on schedules keep exactly one job per fire time |
| Live events | dropped; the SSE endpoint polls Postgres instead |

This removes Redis from the availability path of the core product and lets the free-tier deploy
run with or without it.

## ADR-005: Leases with heartbeats, plus fencing tokens

Leases alone are not enough: a worker can be paused past its lease, come back, and overwrite the
state written by the worker that took over. Every completion therefore carries a fencing
predicate (`locked_by`, `status = 'running'`, `attempts = my attempt`). `attempts` increases on
every claim, so it doubles as a fencing token. Heartbeats run every lease/3 and extend all of a
worker's leases in one UPDATE, so their cost does not grow with concurrency.

## ADR-006: `failed` as a visible retry state

The spec could have folded "waiting to retry" into `pending`. A separate `failed` status
(claimable once `run_at` passes) makes backoff observable in the API, metrics and console, at
the cost of the claim index covering two statuses.

## ADR-007: No backfill on scheduler downtime

After downtime the scheduler fires once for the most recent missed slot, then resumes. Catching
up N missed runs at once is rarely what anyone wants ("send the daily digest" 24 times) and can
stampede downstream systems.

## ADR-008: Serverless deployment uses bounded ticks

Vercel functions are request-scoped and time-limited, so there is nowhere for an always-on worker
loop to live. `/internal/tick` runs one scheduler pass, one reaper pass and then the normal
worker loop for a bounded number of seconds, then drains gracefully. The tick is triggered by
Vercel Cron, an external cron, or the console. Correctness does not change: ticks use the same
claim, lease and fencing code as long-running workers, and overlapping ticks are safe for the
same reasons multiple workers are. The trade-off is latency (jobs wait for the next tick), which
is why the same image also runs as always-on containers.
