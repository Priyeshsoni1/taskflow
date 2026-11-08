"""FastAPI application factory."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from taskflow import __version__
from taskflow.api.errors import install_error_handlers
from taskflow.api.middleware import RequestContextMiddleware
from taskflow.api.routers import admin, jobs, ops, schedules
from taskflow.config import Settings, get_settings
from taskflow.db.engine import dispose_engine
from taskflow.infra.logging import configure_logging, get_logger
from taskflow.infra.redis import close_redis

WEB_DIR = Path(__file__).resolve().parent.parent / "web"
log = get_logger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level, settings.log_json)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        services = None
        if settings.embedded_workers:
            from taskflow.runtime import BackgroundServices

            services = BackgroundServices(settings)
            services.start()
        log.info("api.started", env=settings.env, embedded_workers=settings.embedded_workers)
        try:
            yield
        finally:
            if services is not None:
                await services.shutdown()
            await close_redis()
            await dispose_engine()

    app = FastAPI(
        title="TaskFlow",
        version=__version__,
        description=(
            "Distributed job scheduler on PostgreSQL: SKIP LOCKED claiming, leases with "
            "heartbeats, fencing, retries with jittered backoff, cron schedules and DAG "
            "dependencies."
        ),
        lifespan=lifespan,
    )
    app.add_middleware(RequestContextMiddleware)
    install_error_handlers(app)
    for module in (jobs, schedules, ops, admin):
        app.include_router(module.router)

    if WEB_DIR.exists():
        app.mount("/assets", StaticFiles(directory=WEB_DIR), name="assets")

        @app.get("/", include_in_schema=False)
        async def dashboard() -> FileResponse:
            return FileResponse(WEB_DIR / "index.html")

    return app
