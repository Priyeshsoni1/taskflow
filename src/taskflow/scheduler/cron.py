"""Cron helpers: timezone-aware next/previous fire times (croniter + zoneinfo).

All values entering and leaving this module are timezone-aware UTC datetimes;
cron expressions are interpreted in the schedule's own IANA timezone, so
``0 9 * * *`` in ``Asia/Kolkata`` means 09:00 IST all year round, and
``0 9 * * *`` in ``America/New_York`` follows daylight saving time.
"""

from __future__ import annotations

from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from croniter import croniter


def validate_cron(expr: str) -> str:
    expr = " ".join(expr.split())
    if len(expr.split(" ")) != 5:
        raise ValueError("cron expression must have exactly 5 fields (minute hour dom month dow)")
    if not croniter.is_valid(expr):
        raise ValueError(f"invalid cron expression {expr!r}")
    return expr


def _local(dt: datetime, tz: str) -> datetime:
    if dt.tzinfo is None:
        raise ValueError("naive datetime")
    return dt.astimezone(ZoneInfo(tz))


def next_fire(expr: str, tz: str, after: datetime) -> datetime:
    """First fire time strictly after ``after``.

    DST rules (documented in docs/ARCHITECTURE.md):
      * spring forward - a wall-clock time that does not exist (02:30 on the
        transition day) fires at the first valid instant after the gap (03:00);
      * fall back - a wall-clock time that occurs twice (01:30) fires only once,
        on its first occurrence, like classic cron.
    """
    local_after = _local(after, tz)
    it = croniter(expr, local_after)
    nxt: datetime = it.get_next(datetime)
    # Skip the second occurrence of a repeated wall-clock time (fall back).
    while nxt.replace(tzinfo=None) == local_after.replace(tzinfo=None) and nxt.utcoffset() != (
        local_after.utcoffset()
    ):
        nxt = it.get_next(datetime)
    return nxt.astimezone(UTC)


def latest_fire_at_or_before(expr: str, tz: str, at: datetime) -> datetime:
    """Most recent fire time <= ``at``."""
    local = _local(at, tz)
    candidate: datetime = croniter(expr, local).get_prev(datetime)
    # get_prev is strictly-before; if ``at`` is itself a fire time, include it.
    following: datetime = croniter(expr, candidate).get_next(datetime)
    if following <= local:
        candidate = following
    return candidate.astimezone(UTC)


def plan_fire(
    expr: str, tz: str, next_run_at: datetime, now: datetime
) -> tuple[datetime, datetime]:
    """For a *due* schedule return ``(fire_time, new_next_run_at)``.

    Missed runs are **not** backfilled: if the scheduler was down for an hour on
    a ``* * * * *`` schedule we fire once, for the most recent missed slot, and
    then continue with the next future slot. Catching up 60 runs at once is
    almost never what a user wants (think "send daily digest").
    """
    latest = latest_fire_at_or_before(expr, tz, now)
    fire_time = max(next_run_at, latest)
    new_next = next_fire(expr, tz, max(now, fire_time))
    return fire_time, new_next
