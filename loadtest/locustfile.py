"""API submission load test.

Measures request rate and latency of ``POST /v1/jobs`` (plus a small share of
reads). Workers are not needed: this exercises the API + Postgres insert path.

    export TASKFLOW_API_KEY=tf_...        # a tenant with a high rate limit
    locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s \
        --host http://localhost:8000 --csv loadtest/results/locust
"""

from __future__ import annotations

import os
import random
import uuid

from locust import FastHttpUser, between, task

API_KEY = os.environ.get("TASKFLOW_API_KEY", "")


class Submitter(FastHttpUser):
    wait_time = between(0.0, 0.05)

    def on_start(self) -> None:
        self.headers = {"X-API-Key": API_KEY, "Content-Type": "application/json"}
        self.job_ids: list[str] = []

    @task(10)
    def submit_job(self) -> None:
        body = {
            "type": "sleep",
            "payload": {"seconds": 0.05},
            "priority": random.randint(0, 5),
            "delay_seconds": 3600,  # keep them out of any worker's way
        }
        with self.client.post(
            "/v1/jobs", json=body, headers=self.headers, name="POST /v1/jobs", catch_response=True
        ) as resp:
            if resp.status_code == 201:
                self.job_ids.append(resp.json()["id"])
                self.job_ids = self.job_ids[-50:]
                resp.success()
            else:
                resp.failure(f"status {resp.status_code}")

    @task(2)
    def submit_idempotent(self) -> None:
        headers = {**self.headers, "Idempotency-Key": f"locust-{uuid.uuid4().hex[:6]}"}
        self.client.post(
            "/v1/jobs",
            json={"type": "sleep", "payload": {"seconds": 0}, "delay_seconds": 3600},
            headers=headers,
            name="POST /v1/jobs (Idempotency-Key)",
        )

    @task(2)
    def get_job(self) -> None:
        if self.job_ids:
            self.client.get(
                f"/v1/jobs/{random.choice(self.job_ids)}",
                headers=self.headers,
                name="GET /v1/jobs/{id}",
            )

    @task(1)
    def stats(self) -> None:
        self.client.get("/v1/stats", headers=self.headers, name="GET /v1/stats")
