"""/admin endpoints (X-Admin-Key)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from taskflow.api.deps import SessionDep, require_admin
from taskflow.db.models import Tenant
from taskflow.db.repositories.tenants import create_tenant
from taskflow.errors import Conflict
from taskflow.schemas.other import TenantCreate, TenantCreated

router = APIRouter(prefix="/admin", tags=["admin"], dependencies=[Depends(require_admin)])


@router.post("/tenants", response_model=TenantCreated, status_code=status.HTTP_201_CREATED)
async def create_tenant_endpoint(body: TenantCreate, session: SessionDep) -> TenantCreated:
    try:
        async with session.begin_nested():
            tenant, api_key = await create_tenant(
                session, body.name, body.rate_limit_per_minute, body.max_concurrency, body.api_key
            )
    except IntegrityError as exc:
        raise Conflict(f"tenant {body.name!r} already exists") from exc
    return TenantCreated(
        id=tenant.id,
        name=tenant.name,
        api_key=api_key,
        rate_limit_per_minute=tenant.rate_limit_per_minute,
        max_concurrency=tenant.max_concurrency,
    )


@router.get("/tenants")
async def list_tenants(session: SessionDep) -> list[dict[str, Any]]:
    rows = await session.scalars(select(Tenant).order_by(Tenant.created_at))
    return [
        {
            "id": str(t.id),
            "name": t.name,
            "rate_limit_per_minute": t.rate_limit_per_minute,
            "max_concurrency": t.max_concurrency,
            "created_at": t.created_at.isoformat(),
        }
        for t in rows
    ]
