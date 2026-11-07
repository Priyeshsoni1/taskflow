"""Decorator-based task registry: ``@task("name")`` on ``async (ctx, payload) -> dict``."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import httpx
import structlog
from pydantic import BaseModel, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class PermanentError(Exception):
    """Raise from a handler to skip retries and move the job straight to ``dead``."""


class PayloadError(ValueError):
    """Submitted payload does not match the handler's schema."""


@dataclass
class TaskContext:
    job_id: uuid.UUID
    tenant_id: uuid.UUID
    attempt: int
    max_attempts: int
    worker_id: str
    log: structlog.stdlib.BoundLogger
    http: httpx.AsyncClient
    sessionmaker: async_sessionmaker[AsyncSession]


Handler = Callable[[TaskContext, dict[str, Any]], Awaitable[dict[str, Any]]]


@dataclass(frozen=True)
class TaskSpec:
    name: str
    handler: Handler
    description: str
    payload_model: type[BaseModel] | None = None
    example: dict[str, Any] = field(default_factory=dict)


_REGISTRY: dict[str, TaskSpec] = {}


def task(
    name: str,
    *,
    payload_model: type[BaseModel] | None = None,
    description: str = "",
    example: dict[str, Any] | None = None,
) -> Callable[[Handler], Handler]:
    def decorator(fn: Handler) -> Handler:
        if name in _REGISTRY:
            raise ValueError(f"task {name!r} registered twice")
        _REGISTRY[name] = TaskSpec(
            name=name,
            handler=fn,
            description=description or (fn.__doc__ or "").strip().splitlines()[0],
            payload_model=payload_model,
            example=example or {},
        )
        return fn

    return decorator


def get_task(name: str) -> TaskSpec | None:
    return _REGISTRY.get(name)


def registered_tasks() -> list[TaskSpec]:
    return sorted(_REGISTRY.values(), key=lambda s: s.name)


def validate_payload(name: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Validate (and normalise) a payload at submit time, so bad jobs never enter the queue."""
    spec = get_task(name)
    if spec is None:
        raise KeyError(name)
    if spec.payload_model is None:
        return payload
    try:
        return spec.payload_model.model_validate(payload).model_dump(mode="json")
    except ValidationError as exc:
        raise PayloadError(str(exc)) from exc
