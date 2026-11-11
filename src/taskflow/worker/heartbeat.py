"""Lease heartbeats (5.2)."""

from __future__ import annotations

import asyncio
import contextlib

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.core.claim import heartbeat
from taskflow.infra.logging import get_logger

log = get_logger(__name__)


class HeartbeatLoop:
    """Extends all of this worker's leases every ``lease/3`` seconds.

    Beating at a third of the lease tolerates two consecutive missed beats
    (a slow query, a short DB blip) before the reaper would consider the job
    lost. One UPDATE covers every running job of the worker, so the cost is
    O(1) round trips regardless of concurrency.
    """

    def __init__(
        self, worker_id: str, lease_seconds: float, sessionmaker: async_sessionmaker[AsyncSession]
    ) -> None:
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds
        self.interval = max(0.5, lease_seconds / 3)
        self.sessionmaker = sessionmaker
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self.beats = 0

    def start(self) -> None:
        if self._task is None:
            self._stop.clear()
            self._task = asyncio.create_task(self._run(), name=f"heartbeat-{self.worker_id}")

    async def beat_once(self) -> int:
        async with self.sessionmaker() as session, session.begin():
            n = await heartbeat(session, self.worker_id, self.lease_seconds)
        self.beats += 1
        return n

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.interval)
                return
            except TimeoutError:
                pass
            try:
                await self.beat_once()
            except Exception as exc:
                log.warning("heartbeat.failed", worker_id=self.worker_id, error=str(exc))

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
