# Worker throughput benchmark

Run on 2026-11-29 with `loadtest/benchmark.py`.

* Machine: Intel(R) Xeon(R) Processor @ 2.10GHz, 2 usable vCPU, 8 GB RAM, Linux 6.18.44-fc-v880
* PostgreSQL 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1) and all worker processes on the same machine
* Python 3.12.3
* Workload: 5,000 `sleep(0.05)` jobs, all due at the same instant
* Each worker process: 32 concurrent handler slots, claims up to 32 jobs per round trip

| Worker processes | Jobs | Wall time (s) | Throughput (jobs/min) | Start lag p50 (ms) | Start lag p95 (ms) | End-to-end p95 (ms) | Duplicate runs |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5,000 | 24.31 | 12,341 | 12,469 | 23,119 | 23,184 | 0 |
| 2 | 5,000 | 18.08 | 16,590 | 8,975 | 17,069 | 17,212 | 0 |
| 4 | 5,000 | 16.46 | 18,229 | 8,377 | 15,437 | 15,681 | 0 |
| 8 | 5,000 | 18.58 | 16,149 | 9,024 | 17,140 | 17,595 | 0 |

How to read this:

* **This machine has 2 usable vCPUs shared by PostgreSQL and every worker process.** Going
  from 1 to 2 processes adds about 34% throughput, then the box is CPU-saturated, so 4 and 8
  processes land on a plateau (about 16-18k jobs/min). The plateau is the host, not lock
  contention: during the 4-process run almost every Postgres backend was
  `idle in transaction / ClientRead`, i.e. waiting on the (CPU-starved) Python clients.
  On separate hosts each process adds its own capacity; re-run the script there.
* Turning off `synchronous_commit` made no difference, so the run is not bound by WAL fsync.
* Start lag is dominated by queueing: all 5,000 jobs become due at the same instant and wait
  for a free slot, so it is a backlog-drain number, not idle-queue pickup latency
  (`WORKER_POLL_INTERVAL` bounds that, 50 ms here).
* Every job ran exactly once: one `job_runs` row per job, `max(attempts) = 1`, zero duplicate runs.
