"""Schedules, tenants, workers and stats models."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, ConfigDict, Field, field_validator

from taskflow.scheduler.cron import validate_cron


def _check_tz(value: str) -> str:
    try:
        ZoneInfo(value)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError(f"unknown timezone {value!r}") from exc
    return value


class ScheduleCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=100)
    cron_expr: str = Field(examples=["*/5 * * * *"])
    timezone: str = "UTC"
    job_type: str = Field(min_length=1, max_length=100)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=0, ge=-32768, le=32767)
    max_attempts: int = Field(default=5, ge=1, le=100)
    enabled: bool = True

    @field_validator("cron_expr")
    @classmethod
    def _cron(cls, v: str) -> str:
        return validate_cron(v)

    @field_validator("timezone")
    @classmethod
    def _tz(cls, v: str) -> str:
        return _check_tz(v)


class ScheduleUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cron_expr: str | None = None
    timezone: str | None = None
    payload: dict[str, Any] | None = None
    priority: int | None = Field(default=None, ge=-32768, le=32767)
    max_attempts: int | None = Field(default=None, ge=1, le=100)
    enabled: bool | None = None

    @field_validator("cron_expr")
    @classmethod
    def _cron(cls, v: str | None) -> str | None:
        return None if v is None else validate_cron(v)

    @field_validator("timezone")
    @classmethod
    def _tz(cls, v: str | None) -> str | None:
        return None if v is None else _check_tz(v)


class ScheduleOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    name: str
    cron_expr: str
    timezone: str
    job_type: str
    payload: dict[str, Any]
    priority: int
    max_attempts: int
    enabled: bool
    next_run_at: datetime | None
    last_run_at: datetime | None
    created_at: datetime


class TenantCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=100)
    rate_limit_per_minute: int = Field(default=600, ge=1, le=1_000_000)
    max_concurrency: int = Field(default=10, ge=1, le=10_000)
    api_key: str | None = Field(
        default=None, min_length=20, max_length=200, description="Optional: bring your own key"
    )


class TenantCreated(BaseModel):
    id: uuid.UUID
    name: str
    api_key: str = Field(description="Shown once. Only its SHA-256 hash is stored.")
    rate_limit_per_minute: int
    max_concurrency: int


class WorkerOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    started_at: datetime
    last_heartbeat_at: datetime
    status: str
    concurrency: int
    running_jobs: int = 0


class StatsOut(BaseModel):
    queue_depth: dict[str, int]
    throughput_per_min: float
    completed_last_5m: int
    failed_attempts_last_5m: int
    duration_p50_ms: float | None
    duration_p95_ms: float | None
    lag_p95_ms: float | None
    workers_online: int


class TimeseriesPoint(BaseModel):
    minute: datetime
    succeeded: int
    failed: int
    dead: int


class TickOut(BaseModel):
    processed: int
    reaped: int
    scheduled: int
    seconds: float
