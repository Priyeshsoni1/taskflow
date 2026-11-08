"""Pure-ASGI middleware: request id, access log, latency histogram.

Written as raw ASGI (not BaseHTTPMiddleware) so streaming responses such as
Server-Sent Events pass through untouched.
"""

from __future__ import annotations

import time
import uuid

import structlog
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from taskflow.infra.logging import get_logger
from taskflow.infra.metrics import HTTP_LATENCY

log = get_logger("taskflow.http")
REQUEST_ID_HEADER = b"x-request-id"


class RequestContextMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = dict(scope.get("headers", []))
        incoming = headers.get(REQUEST_ID_HEADER, b"").decode()[:128]
        request_id = incoming or uuid.uuid4().hex
        scope.setdefault("state", {})["request_id"] = request_id
        status_code = 500
        started = time.perf_counter()

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
                raw = list(message.get("headers", []))
                raw.append((REQUEST_ID_HEADER, request_id.encode()))
                message["headers"] = raw
            await send(message)

        with structlog.contextvars.bound_contextvars(request_id=request_id):
            try:
                await self.app(scope, receive, send_wrapper)
            finally:
                elapsed = time.perf_counter() - started
                route = scope.get("route")
                template = getattr(route, "path", None) or "unmatched"
                path = scope.get("path", "")
                HTTP_LATENCY.labels(scope.get("method", "GET"), template, str(status_code)).observe(
                    elapsed
                )
                if not path.startswith(("/assets", "/metrics", "/healthz")):
                    log.info(
                        "http.request",
                        method=scope.get("method"),
                        path=path,
                        route=template,
                        status=status_code,
                        duration_ms=round(elapsed * 1000, 2),
                    )
