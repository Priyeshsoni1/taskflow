"""Prometheus metrics. Each process exposes its own registry; Prometheus aggregates."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

DURATION_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300)
LAG_BUCKETS = (0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300, 900)

JOBS_ENQUEUED = Counter("taskflow_jobs_enqueued_total", "Jobs accepted by the API", ["type"])
JOBS_COMPLETED = Counter(
    "taskflow_jobs_completed_total",
    "Job attempts finished, by outcome (succeeded|retry|dead|lost)",
    ["type", "status"],
)
JOB_DURATION = Histogram(
    "taskflow_job_duration_seconds", "Handler execution time", ["type"], buckets=DURATION_BUCKETS
)
JOB_LAG = Histogram(
    "taskflow_job_lag_seconds",
    "Delay between run_at and the moment a worker started the job",
    ["type"],
    buckets=LAG_BUCKETS,
)
QUEUE_DEPTH = Gauge("taskflow_queue_depth", "Jobs per status (all tenants)", ["status"])
WORKERS_ACTIVE = Gauge("taskflow_workers_active", "Workers with a recent heartbeat")
LEASE_EXPIRED = Counter("taskflow_lease_expired_total", "Jobs recovered by the reaper")
FENCED_COMPLETIONS = Counter(
    "taskflow_fenced_completions_total", "Completions rejected because the lease was lost"
)
SCHEDULER_FIRES = Counter("taskflow_schedule_fires_total", "Cron fires that created a job")
HTTP_LATENCY = Histogram(
    "taskflow_http_request_duration_seconds",
    "HTTP request latency",
    ["method", "route", "status"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)
