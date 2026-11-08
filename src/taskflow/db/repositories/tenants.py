"""Tenant persistence and API-key hashing."""

from __future__ import annotations

import hashlib
import secrets

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.db.models import Tenant


def hash_api_key(api_key: str) -> str:
    # API keys are high-entropy random tokens, so a fast hash (no salt/KDF) is
    # sufficient and keeps the per-request auth lookup O(1) via the unique index.
    return hashlib.sha256(api_key.encode()).hexdigest()


def generate_api_key() -> str:
    return "tf_" + secrets.token_urlsafe(32)


async def create_tenant(
    session: AsyncSession,
    name: str,
    rate_limit_per_minute: int = 600,
    max_concurrency: int = 10,
    api_key: str | None = None,
) -> tuple[Tenant, str]:
    key = api_key or generate_api_key()
    tenant = Tenant(
        name=name,
        api_key_hash=hash_api_key(key),
        rate_limit_per_minute=rate_limit_per_minute,
        max_concurrency=max_concurrency,
    )
    session.add(tenant)
    await session.flush()
    return tenant, key


async def get_tenant_by_api_key(session: AsyncSession, api_key: str) -> Tenant | None:
    return (
        await session.scalars(select(Tenant).where(Tenant.api_key_hash == hash_api_key(api_key)))
    ).first()


async def get_tenant_by_name(session: AsyncSession, name: str) -> Tenant | None:
    return (await session.scalars(select(Tenant).where(Tenant.name == name))).first()
