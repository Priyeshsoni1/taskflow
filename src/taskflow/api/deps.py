"""FastAPI dependencies: DB session, tenant auth, admin auth, rate limiting."""

from __future__ import annotations

import hmac
import uuid
from collections.abc import AsyncIterator, Sequence
from typing import Annotated

import structlog
from fastapi import Depends, Header
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.api.errors import ProblemException
from taskflow.config import Settings, get_settings
from taskflow.db.engine import get_sessionmaker
from taskflow.db.models import Tenant
from taskflow.db.repositories.tenants import get_tenant_by_api_key
from taskflow.infra.events import publish_many
from taskflow.infra.ratelimit import check_rate_limit


async def get_session() -> AsyncIterator[AsyncSession]:
    """Request-scoped unit of work: commit if the handler returns, roll back on error.

    Handlers with after-commit side effects (publishing events) call
    ``commit_and_publish`` themselves; the final commit here is then a no-op.
    """
    async with get_sessionmaker()() as session:
        try:
            yield session
            await session.commit()
        except BaseException:
            await session.rollback()
            raise


async def commit_and_publish(
    session: AsyncSession, transitions: Sequence[tuple[uuid.UUID, uuid.UUID, str]]
) -> None:
    """Events describe *committed* state, so they are only sent after COMMIT."""
    await session.commit()
    await publish_many(list(transitions))


SessionDep = Annotated[AsyncSession, Depends(get_session)]
SettingsDep = Annotated[Settings, Depends(get_settings)]


async def get_tenant(
    session: SessionDep,
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> Tenant:
    if not x_api_key:
        raise ProblemException(401, "Unauthorized", "missing X-API-Key header")
    tenant = await get_tenant_by_api_key(session, x_api_key)
    if tenant is None:
        raise ProblemException(401, "Unauthorized", "invalid API key")
    structlog.contextvars.bind_contextvars(tenant_id=str(tenant.id))
    return tenant


TenantDep = Annotated[Tenant, Depends(get_tenant)]


def require_admin(
    settings: SettingsDep,
    x_admin_key: Annotated[str | None, Header(alias="X-Admin-Key")] = None,
) -> None:
    # Constant-time comparison: no timing side channel on the admin secret.
    if not x_admin_key or not hmac.compare_digest(x_admin_key, settings.admin_key):
        raise ProblemException(403, "Forbidden", "invalid or missing X-Admin-Key")


def require_cron_secret(
    settings: SettingsDep,
    authorization: Annotated[str | None, Header()] = None,
) -> None:
    """Vercel Cron sends ``Authorization: Bearer $CRON_SECRET`` automatically."""
    expected = settings.cron_secret
    if not expected:
        raise ProblemException(403, "Forbidden", "CRON_SECRET is not configured")
    token = (authorization or "").removeprefix("Bearer ").strip()
    if not hmac.compare_digest(token, expected):
        raise ProblemException(403, "Forbidden", "invalid cron secret")


async def enforce_rate_limit(tenant: Tenant, cost: int = 1) -> None:
    result = await check_rate_limit(tenant.id, tenant.rate_limit_per_minute, cost)
    if not result.allowed:
        raise ProblemException(
            429,
            "Too many requests",
            f"rate limit of {tenant.rate_limit_per_minute} jobs/minute exceeded",
            headers={"Retry-After": str(result.retry_after_seconds)},
            retry_after_seconds=result.retry_after_seconds,
        )
