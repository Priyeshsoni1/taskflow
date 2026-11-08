"""Request/response models for jobs."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from taskflow.db.models import JobStatus


class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: str = Field(min_length=1, max_length=100, examples=["sleep"])
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=0, ge=-32768, le=32767, description="Higher runs sooner")
    run_at: datetime | None = Field(default=None, description="Absolute time to run (UTC)")
    delay_seconds: float | None = Field(default=None, ge=0, le=60 * 60 * 24 * 365)
    max_attempts: int = Field(default=5, ge=1, le=100)
    timeout_seconds: int = Field(default=60, ge=1, le=3600)
    backoff_base_seconds: int = Field(default=2, ge=1, le=3600)
    backoff_max_seconds: int = Field(default=300, ge=1, le=86400)
    depends_on: list[uuid.UUID] = Field(default_factory=list, max_length=100)

    @model_validator(mode="after")
    def _check(self) -> JobCreate:
        if self.run_at is not None and self.delay_seconds is not None:
            raise ValueError("use either run_at or delay_seconds, not both")
        if self.run_at is not None and self.run_at.tzinfo is None:
            raise ValueError("run_at must include a timezone offset")
        if self.backoff_max_seconds < self.backoff_base_seconds:
            raise ValueError("backoff_max_seconds must be >= backoff_base_seconds")
        if len(set(self.depends_on)) != len(self.depends_on):
            raise ValueError("depends_on contains duplicates")
        return self


class BatchJobItem(JobCreate):
    """A batch item may reference other items of the same batch by ``ref``."""

    ref: str | None = Field(default=None, max_length=100)
    depends_on_refs: list[str] = Field(default_factory=list, max_length=100)
    idempotency_key: str | None = Field(default=None, max_length=200)


class BatchJobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    jobs: list[BatchJobItem] = Field(min_length=1, max_length=500)


class JobOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    type: str
    payload: dict[str, Any]
    priority: int
    status: JobStatus
    run_at: datetime
    attempts: int
    max_attempts: int
    timeout_seconds: int
    idempotency_key: str | None
    locked_by: str | None
    lease_expires_at: datetime | None
    result: dict[str, Any] | None
    last_error: str | None
    schedule_id: uuid.UUID | None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    depends_on: list[uuid.UUID] = Field(default_factory=list)


class JobPage(BaseModel):
    items: list[JobOut]
    next_cursor: str | None


class BatchJobOut(BaseModel):
    items: list[JobOut]
    created: int
    existing: int


class JobRunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    attempt: int
    worker_id: str
    status: str
    started_at: datetime
    finished_at: datetime | None
    duration_ms: int | None
    error: str | None


class TaskInfo(BaseModel):
    name: str
    description: str
    example: dict[str, Any]
    payload_schema: dict[str, Any] | None
