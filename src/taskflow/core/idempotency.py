"""Idempotent job creation.

The database enforces ``UNIQUE (tenant_id, idempotency_key)``. Creation uses
``INSERT ... ON CONFLICT DO NOTHING RETURNING``: if nothing is returned the key
already exists and we load the original row instead. Two concurrent requests
with the same key are serialised by the unique index itself: the loser's
INSERT waits for the winner to commit and then becomes a no-op, so exactly one
job exists no matter how many retries the client sends.
"""

from __future__ import annotations

from typing import Any

from taskflow.db.models import Job


class IdempotencyConflict(Exception):
    """The key was reused with a *different* request body."""


def same_request(existing: Job, job_type: str, payload: dict[str, Any]) -> bool:
    return existing.type == job_type and (existing.payload or {}) == payload


def ensure_same_request(existing: Job, job_type: str, payload: dict[str, Any]) -> None:
    if not same_request(existing, job_type, payload):
        raise IdempotencyConflict(
            f"Idempotency-Key {existing.idempotency_key!r} was already used "
            "with a different type or payload"
        )
