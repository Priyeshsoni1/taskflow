"""Process roles composed from the worker, scheduler and reaper loops.

* ``BackgroundServices`` - EMBEDDED_WORKERS=true: run all loops inside the API
  process (single small box, e.g. a free VM).
* ``run_tick`` - serverless (Vercel): there are no long-lived processes, so a
  cron-invoked HTTP endpoint does one scheduler pass, one reaper pass and then
  works the queue for a bounded number of seconds.
"""

from __future__ import annotations

import asyncio
import contextlib
import time

from taskflow.config import Settings, get_settings
from taskflow.infra.logging import get_logger
from taskflow.reaper.reaper import reap_once, run_reaper
from taskflow.scheduler.leader import LeaderElector, fire_due_schedules, run_scheduler
from taskflow.schemas.other import TickOut
from taskflow.worker.runner import Worker, make_worker_id

log = get_logger(__name__)


class BackgroundServices:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.stop = asyncio.Event()
        self.worker = Worker(self.settings)
        self.tasks: list[asyncio.Task[None]] = []

    def start(self) -> None:
        self.tasks = [
            asyncio.create_task(self.worker.run(), name="embedded-worker"),
            asyncio.create_task(run_scheduler(self.stop, self.settings), name="embedded-scheduler"),
            asyncio.create_task(run_reaper(self.stop, self.settings), name="embedded-reaper"),
        ]
        log.info("embedded_services.started", worker_id=self.worker.id)

    async def shutdown(self) -> None:
        self.stop.set()
        self.worker.request_stop()
        for task in self.tasks:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(task, timeout=self.settings.shutdown_grace_seconds + 5)


async def run_tick(seconds: float, settings: Settings | None = None) -> TickOut:
    """One bounded unit of background work for serverless platforms."""
    settings = settings or get_settings()
    started = time.monotonic()
    scheduled = 0
    elector = LeaderElector(settings.leader_lock_ttl_ms, key="taskflow:scheduler:tick")
    if await elector.try_acquire_or_renew():
        try:
            scheduled = await fire_due_schedules()
        finally:
            await elector.release()
    reaped = await reap_once(settings)
    worker = Worker(settings, worker_id=f"tick-{make_worker_id()}")
    processed = await worker.run_for(max(0.0, seconds - (time.monotonic() - started)))
    return TickOut(
        processed=processed,
        reaped=reaped,
        scheduled=scheduled,
        seconds=round(time.monotonic() - started, 3),
    )
