"""SIGTERM/SIGINT handling for long-running processes."""

from __future__ import annotations

import asyncio
import signal
from collections.abc import Callable

from taskflow.infra.logging import get_logger

log = get_logger(__name__)


def install_signal_handlers(on_stop: Callable[[], None]) -> None:
    """Call ``on_stop`` once on SIGTERM/SIGINT (Docker, Kubernetes, Ctrl-C).

    The callback only flips flags; the actual drain happens in the worker's own
    coroutine, never inside a signal handler.
    """
    loop = asyncio.get_running_loop()
    fired = False

    def handler(sig: signal.Signals) -> None:
        nonlocal fired
        if fired:
            log.warning("shutdown.second_signal_ignored", signal=sig.name)
            return
        fired = True
        log.info("shutdown.signal_received", signal=sig.name)
        on_stop()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, handler, sig)
        except (NotImplementedError, RuntimeError):  # pragma: no cover - Windows
            signal.signal(sig, lambda *_: on_stop())
