"""Domain errors, mapped to RFC 7807 problem responses by the API layer."""

from __future__ import annotations

from typing import Any


class DomainError(Exception):
    status: int = 400
    title: str = "Bad request"

    def __init__(self, detail: str, **extra: Any) -> None:
        super().__init__(detail)
        self.detail = detail
        self.extra = extra


class NotFound(DomainError):
    status = 404
    title = "Not found"


class Conflict(DomainError):
    status = 409
    title = "Conflict"


class InvalidRequest(DomainError):
    status = 422
    title = "Invalid request"


class UnknownTaskType(DomainError):
    status = 400
    title = "Unknown job type"
