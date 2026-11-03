"""Application settings (12-factor: everything comes from the environment)."""

from __future__ import annotations

import uuid
from functools import lru_cache
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    env: str = "dev"
    service_name: str = "taskflow"

    # --- storage -------------------------------------------------------------
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/taskflow"
    # Redis is optional by design: rate limiting, leader election and live events
    # degrade when it is missing, but jobs keep flowing through Postgres.
    redis_url: str | None = "redis://localhost:6379/0"
    db_pool_size: int = 10
    db_max_overflow: int = 20
    # Serverless (Vercel) must not keep pooled connections between invocations.
    db_null_pool: bool = False

    # --- security --------------------------------------------------------------
    admin_key: str = "dev-admin-key"
    cron_secret: str | None = None
    # Optional key exposed to the dashboard so visitors of the live demo can try it.
    demo_api_key: str | None = None

    # --- logging ---------------------------------------------------------------
    log_level: str = "INFO"
    log_json: bool = True

    # --- worker ----------------------------------------------------------------
    worker_concurrency: int = Field(default=10, ge=1, le=1000)
    worker_batch_size: int = Field(default=10, ge=1, le=500)
    worker_poll_interval: float = 0.5
    worker_metrics_port: int = 9100
    lease_seconds: int = Field(default=30, ge=3)
    shutdown_grace_seconds: float = 30.0

    # --- scheduler / reaper ------------------------------------------------------
    scheduler_interval: float = 1.0
    leader_lock_ttl_ms: int = 10_000
    reaper_interval: float = 5.0

    # --- deployment modes --------------------------------------------------------
    # Run worker + scheduler + reaper loops inside the API process (single box deploys).
    embedded_workers: bool = False
    # Max seconds a /internal/tick invocation may process jobs (serverless mode).
    tick_max_seconds: float = 45.0
    # Max seconds the dashboard "Run workers" button may process jobs.
    tick_user_max_seconds: float = 8.0

    # --- api -------------------------------------------------------------------
    sse_max_seconds: float = 300.0
    queue_depth_refresh_seconds: float = 5.0
    batch_max_jobs: int = 500

    @property
    def async_database_url(self) -> str:
        return normalize_database_url(self.database_url)[0]

    @property
    def database_connect_args(self) -> dict[str, Any]:
        return normalize_database_url(self.database_url)[1]


def _unique_statement_name() -> str:
    return f"__asyncpg_{uuid.uuid4().hex}__"


def normalize_database_url(url: str) -> tuple[str, dict[str, Any]]:
    """Turn provider URLs (Neon, Heroku-style ``postgres://``) into asyncpg URLs.

    asyncpg does not understand libpq's ``sslmode``/``channel_binding`` query
    parameters, so we strip them and translate ``sslmode`` into ``connect_args``.
    PgBouncer-style poolers (Neon ``-pooler`` hosts) break asyncpg prepared
    statement caching, so it is switched off for them.
    """
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://") :]
    if url.startswith("postgresql://"):
        url = "postgresql+asyncpg://" + url[len("postgresql://") :]

    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query))
    connect_args: dict[str, Any] = {}
    sslmode = query.pop("sslmode", None)
    query.pop("channel_binding", None)
    if sslmode in {"require", "verify-ca", "verify-full", "prefer"}:
        connect_args["ssl"] = "require"
    if "pooler" in (parts.hostname or ""):
        # Transaction-mode poolers hand each transaction a different server connection,
        # so named prepared statements must be unique and not cached (SQLAlchemy docs).
        connect_args["statement_cache_size"] = 0
        connect_args["prepared_statement_name_func"] = _unique_statement_name
    clean = urlunsplit(parts._replace(query=urlencode(query)))
    return clean, connect_args


@lru_cache
def get_settings() -> Settings:
    return Settings()
