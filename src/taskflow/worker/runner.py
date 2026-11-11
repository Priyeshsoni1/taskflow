"""Worker: claim -> execute (bounded concurrency) -> complete with fencing."""

from __future__ import annotations

import asyncio
import contextlib
import os
import socket
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

import httpx
import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.config import Settings, get_settings
from taskflow.core.claim import (
    ClaimedJob,
    Outcome,
    claim_jobs,
    complete_failure,
    complete_success,
    release_jobs,
)
from taskflow.db.engine import get_sessionmaker
from taskflow.infra.events import publish_job_event, publish_many
from taskflow.infra.logging import get_logger
from taskflow.infra.metrics import FENCED_COMPLETIONS, JOB_DURATION, JOB_LAG, JOBS_COMPLETED
from taskflow.tasks import PermanentError, TaskContext, get_task
from taskflow.worker.heartbeat import HeartbeatLoop

log = get_logger(__name__)
T = TypeVar("T")


def make_worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"


class Worker:
    """An async worker process (or one of several inside a process).

    Concurrency model: one claim loop, N handler tasks. ``asyncio.Semaphore``
    caps handlers at ``concurrency``; the claim loop only asks the database for
    as many jobs as there are free slots, so a worker never holds leases on jobs
    it cannot start (which would starve other workers).
    """

    def __init__(
        self,
        settings: Settings | None = None,
        *,
        worker_id: str | None = None,
        concurrency: int | None = None,
        batch_size: int | None = None,
        sessionmaker: async_sessionmaker[AsyncSession] | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.id = worker_id or make_worker_id()
        self.concurrency = concurrency or self.settings.worker_concurrency
        self.batch_size = batch_size or self.settings.worker_batch_size
        self.lease_seconds = float(self.settings.lease_seconds)
        self.sessionmaker = sessionmaker or get_sessionmaker()
        self._sem = asyncio.Semaphore(self.concurrency)
        self._inflight: set[asyncio.Task[None]] = set()
        self._stop_claiming = asyncio.Event()
        self._heartbeat = HeartbeatLoop(self.id, self.lease_seconds, self.sessionmaker)
        self._http: httpx.AsyncClient | None = None
        self.processed = 0
        self.state = "init"
        self.log = log.bind(worker_id=self.id)

    # ------------------------------------------------------------------ lifecycle

    async def _register(self) -> None:
        async with self.sessionmaker() as session, session.begin():
            await session.execute(
                text(
                    """
                    INSERT INTO workers (id, concurrency, status) VALUES (:id, :c, 'online')
                    ON CONFLICT (id) DO UPDATE SET status = 'online', concurrency = :c,
                      last_heartbeat_at = now()
                    """
                ),
                {"id": self.id, "c": self.concurrency},
            )

    async def _set_status(self, status: str) -> None:
        try:
            async with self.sessionmaker() as session, session.begin():
                await session.execute(
                    text(
                        "UPDATE workers SET status = :s, last_heartbeat_at = now() WHERE id = :id"
                    ),
                    {"s": status, "id": self.id},
                )
        except Exception as exc:
            self.log.warning("worker.status_update_failed", status=status, error=str(exc))

    def request_stop(self) -> None:
        """Stop claiming new jobs (idempotent, signal-handler safe)."""
        self._stop_claiming.set()

    @property
    def inflight(self) -> int:
        return len(self._inflight)

    async def run(self, *, deadline: float | None = None) -> None:
        """Run until ``request_stop()`` (or ``deadline``), then drain gracefully."""
        await self._register()
        self._http = httpx.AsyncClient(timeout=30.0)
        self._heartbeat.start()
        self.state = "online"
        self.log.info("worker.started", concurrency=self.concurrency)
        try:
            await self._claim_loop(deadline)
        finally:
            await self.shutdown(self.settings.shutdown_grace_seconds)

    async def run_for(self, seconds: float, *, grace: float = 5.0) -> int:
        """Serverless mode: process jobs for ``seconds`` then drain. Returns jobs done."""
        original = self.settings.shutdown_grace_seconds
        self.settings = self.settings.model_copy(update={"shutdown_grace_seconds": grace})
        try:
            await self.run(deadline=time.monotonic() + seconds)
        finally:
            self.settings = self.settings.model_copy(update={"shutdown_grace_seconds": original})
        return self.processed

    async def shutdown(self, grace: float) -> None:
        """5.10 graceful shutdown.

        1. mark draining and stop claiming;
        2. wait up to ``grace`` seconds for in-flight handlers;
        3. cancel stragglers and release their jobs back to ``pending`` with
           ``attempts - 1`` (an interrupted attempt is not the job's fault);
        4. mark the worker offline.
        Fencing makes step 3 safe even if a straggler finishes concurrently.
        """
        if self.state in {"stopping", "offline"}:
            return
        self.state = "stopping"
        self.request_stop()
        await self._set_status("draining")
        if self._inflight:
            self.log.info("worker.draining", inflight=len(self._inflight), grace=grace)
            _done, pending = await asyncio.wait(set(self._inflight), timeout=grace)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        released = await self._retry_db(self._release)
        if released:
            self.log.warning("worker.released_jobs", count=len(released))
            await publish_many(released)
        await self._heartbeat.stop()
        if self._http is not None:
            await self._http.aclose()
            self._http = None
        await self._set_status("offline")
        self.state = "offline"
        self.log.info("worker.stopped", processed=self.processed)

    async def _release(self) -> list[tuple[uuid.UUID, uuid.UUID, str]]:
        async with self.sessionmaker() as session, session.begin():
            return await release_jobs(session, self.id)

    # ------------------------------------------------------------------ claiming

    async def _claim(self, n: int) -> list[ClaimedJob]:
        async with self.sessionmaker() as session, session.begin():
            return await claim_jobs(session, self.id, n, self.lease_seconds)

    async def _claim_loop(self, deadline: float | None) -> None:
        poll = self.settings.worker_poll_interval
        errors = 0
        while not self._stop_claiming.is_set():
            if deadline is not None and time.monotonic() >= deadline:
                break
            free = self.concurrency - len(self._inflight)
            if free <= 0:
                # All slots busy: wait for any handler to finish (or a stop request).
                stop_waiter = asyncio.ensure_future(self._stop_claiming.wait())
                try:
                    await asyncio.wait(
                        [*self._inflight, stop_waiter],
                        timeout=None if deadline is None else max(0, deadline - time.monotonic()),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    stop_waiter.cancel()
                continue
            want = min(free, self.batch_size)
            try:
                jobs = await self._claim(want)
                errors = 0
            except Exception as exc:
                # DB restart / failover: back off exponentially, keep running.
                errors += 1
                self.log.warning("worker.claim_failed", error=str(exc), consecutive=errors)
                await self._sleep(min(30.0, poll * 2**errors))
                continue
            for job in jobs:
                task = asyncio.create_task(self._execute(job), name=f"job-{job.id}")
                self._inflight.add(task)
                task.add_done_callback(self._inflight.discard)
            if len(jobs) < want:
                await self._sleep(poll)  # queue is (locally) empty: poll again later

    async def _sleep(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop_claiming.wait(), timeout=seconds)

    # ------------------------------------------------------------------ execution

    async def _execute(self, job: ClaimedJob) -> None:
        async with self._sem:
            jlog = self.log.bind(job_id=str(job.id), attempt=job.attempt, type=job.type)
            lag = max(0.0, (job.started_at - job.run_at).total_seconds())
            JOB_LAG.labels(job.type).observe(lag)
            await publish_job_event(job.tenant_id, job.id, "running", attempt=job.attempt)
            spec = get_task(job.type)
            assert self._http is not None
            ctx = TaskContext(
                job_id=job.id,
                tenant_id=job.tenant_id,
                attempt=job.attempt,
                max_attempts=job.max_attempts,
                worker_id=self.id,
                log=jlog,
                http=self._http,
                sessionmaker=self.sessionmaker,
            )
            started = time.perf_counter()
            error: str | None = None
            permanent = False
            result: dict[str, Any] = {}
            with structlog.contextvars.bound_contextvars(job_id=str(job.id), attempt=job.attempt):
                try:
                    if spec is None:
                        raise PermanentError(f"no handler registered for {job.type!r}")
                    # 5.5: the timeout counts as a failed attempt.
                    raw = await asyncio.wait_for(
                        spec.handler(ctx, job.payload), timeout=job.timeout_seconds
                    )
                    result = raw if isinstance(raw, dict) else {"value": raw}
                except PermanentError as exc:
                    error, permanent = f"PermanentError: {exc}", True
                except TimeoutError:
                    error = f"timed out after {job.timeout_seconds}s"
                except asyncio.CancelledError:
                    # Hard stop during shutdown: shutdown() releases the job.
                    jlog.warning("job.cancelled_during_shutdown")
                    raise
                except Exception as exc:
                    error = f"{type(exc).__name__}: {exc}"
            duration = time.perf_counter() - started
            JOB_DURATION.labels(job.type).observe(duration)

            if error is None:
                outcome = await self._retry_db(lambda: self._complete_ok(job, result))
            else:
                err = error
                outcome = await self._retry_db(lambda: self._complete_err(job, err, permanent))
            if outcome is None:
                # Could not reach the DB at all; the lease will expire and the reaper
                # re-queues the job (at-least-once). Nothing else to do here.
                jlog.error("job.completion_lost", error=error)
                return
            if not outcome.applied:
                FENCED_COMPLETIONS.inc()
                jlog.warning("job.lease_lost_result_discarded")
                return
            self.processed += 1
            label = "retry" if outcome.status == "failed" else outcome.status
            JOBS_COMPLETED.labels(job.type, label).inc()
            if error is None:
                jlog.info("job.succeeded", duration_ms=round(duration * 1000, 1))
            else:
                jlog.warning("job.failed", error=error, outcome=outcome.status)
            await publish_many(outcome.transitions)

    async def _complete_ok(self, job: ClaimedJob, result: dict[str, Any]) -> Outcome:
        async with self.sessionmaker() as session, session.begin():
            return await complete_success(session, job, self.id, result)

    async def _complete_err(self, job: ClaimedJob, error: str, permanent: bool) -> Outcome:
        async with self.sessionmaker() as session, session.begin():
            return await complete_failure(session, job, self.id, error, permanent=permanent)

    async def _retry_db(self, fn: Callable[[], Awaitable[T]], attempts: int = 4) -> T | None:
        """Retry short DB blips (failover, restart). Gives up after ~3.5s."""
        delay = 0.25
        for i in range(attempts):
            try:
                return await fn()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if i == attempts - 1:
                    self.log.error("worker.db_write_failed", error=str(exc))
                    return None
                await asyncio.sleep(delay)
                delay *= 2
        return None  # pragma: no cover
