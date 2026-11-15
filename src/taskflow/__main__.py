"""CLI entrypoint: ``python -m taskflow api|worker|scheduler|reaper|migrate|seed``."""

from __future__ import annotations

import argparse
import asyncio
import sys

from taskflow.config import get_settings
from taskflow.infra.logging import configure_logging, get_logger

log = get_logger("taskflow.cli")


def _run_api(host: str, port: int) -> None:
    import uvicorn

    uvicorn.run(
        "taskflow.api.app:create_app",
        factory=True,
        host=host,
        port=port,
        proxy_headers=True,
        log_config=None,
        # Uvicorn forwards SIGTERM to the lifespan, which drains embedded workers.
        timeout_graceful_shutdown=int(get_settings().shutdown_grace_seconds),
    )


async def _run_worker() -> None:
    from prometheus_client import start_http_server

    from taskflow.db.engine import dispose_engine
    from taskflow.worker.runner import Worker
    from taskflow.worker.shutdown import install_signal_handlers

    settings = get_settings()
    start_http_server(settings.worker_metrics_port)
    worker = Worker(settings)
    install_signal_handlers(worker.request_stop)
    try:
        await worker.run()
    finally:
        await dispose_engine()


async def _run_loop(kind: str) -> None:
    from prometheus_client import start_http_server

    from taskflow.db.engine import dispose_engine
    from taskflow.reaper.reaper import run_reaper
    from taskflow.scheduler.leader import run_scheduler
    from taskflow.worker.shutdown import install_signal_handlers

    settings = get_settings()
    start_http_server(settings.worker_metrics_port)
    stop = asyncio.Event()
    install_signal_handlers(stop.set)
    try:
        if kind == "scheduler":
            await run_scheduler(stop, settings)
        else:
            await run_reaper(stop, settings)
    finally:
        await dispose_engine()


def _migrate() -> None:
    from pathlib import Path

    from alembic import command
    from alembic.config import Config

    root = Path(__file__).resolve().parents[2]
    cfg = Config(str(root / "alembic.ini"))
    cfg.set_main_option("script_location", str(root / "migrations"))
    command.upgrade(cfg, "head")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="taskflow", description=__doc__)
    sub = parser.add_subparsers(dest="role", required=True)
    api = sub.add_parser("api", help="HTTP API (FastAPI + Uvicorn)")
    api.add_argument("--host", default="0.0.0.0")  # noqa: S104 - container default
    api.add_argument("--port", type=int, default=8000)
    sub.add_parser("worker", help="job worker")
    sub.add_parser("scheduler", help="cron scheduler (leader-elected)")
    sub.add_parser("reaper", help="expired-lease reaper")
    sub.add_parser("migrate", help="alembic upgrade head")
    seed = sub.add_parser("seed", help="create the demo tenant and schedules")
    seed.add_argument("--api-key", default=None)
    args = parser.parse_args(argv)

    settings = get_settings()
    configure_logging(settings.log_level, settings.log_json)
    if args.role == "api":
        _run_api(args.host, args.port)
    elif args.role == "worker":
        asyncio.run(_run_worker())
    elif args.role in {"scheduler", "reaper"}:
        asyncio.run(_run_loop(args.role))
    elif args.role == "migrate":
        _migrate()
    elif args.role == "seed":
        from taskflow.seed import seed_demo

        asyncio.run(seed_demo(args.api_key))
    else:  # pragma: no cover
        parser.print_help()
        sys.exit(2)


if __name__ == "__main__":
    main()
