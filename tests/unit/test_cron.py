from datetime import UTC, datetime, timedelta

import pytest

from taskflow.scheduler.cron import latest_fire_at_or_before, next_fire, plan_fire, validate_cron


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)  # type: ignore[misc]


def test_validate_cron_accepts_and_normalises() -> None:
    assert validate_cron("*/5   *  * * *") == "*/5 * * * *"


@pytest.mark.parametrize("bad", ["", "* * * *", "* * * * * *", "61 * * * *", "nope"])
def test_validate_cron_rejects(bad: str) -> None:
    with pytest.raises(ValueError):
        validate_cron(bad)


def test_next_fire_is_strictly_after() -> None:
    assert next_fire("*/5 * * * *", "UTC", utc(2026, 1, 1, 10, 5)) == utc(2026, 1, 1, 10, 10)
    assert next_fire("*/5 * * * *", "UTC", utc(2026, 1, 1, 10, 4, 59)) == utc(2026, 1, 1, 10, 5)


def test_timezone_is_respected() -> None:
    # 09:00 in Kolkata (UTC+05:30) is 03:30 UTC.
    assert next_fire("0 9 * * *", "Asia/Kolkata", utc(2026, 1, 1)) == utc(2026, 1, 1, 3, 30)


def test_dst_spring_forward_skipped_time_fires_once_after_gap() -> None:
    # 2026-03-08 02:30 does not exist in New York; fires at 03:00 EDT == 07:00 UTC.
    first = next_fire("30 2 * * *", "America/New_York", utc(2026, 3, 7, 12))
    assert first == utc(2026, 3, 8, 7, 0)
    second = next_fire("30 2 * * *", "America/New_York", first)
    assert second == utc(2026, 3, 9, 6, 30)  # back to 02:30 EDT


def test_dst_fall_back_repeated_time_fires_once() -> None:
    # 2026-11-01 01:30 happens twice in New York; we fire only on the first one.
    first = next_fire("30 1 * * *", "America/New_York", utc(2026, 10, 31, 12))
    assert first == utc(2026, 11, 1, 5, 30)  # 01:30 EDT
    second = next_fire("30 1 * * *", "America/New_York", first)
    assert second == utc(2026, 11, 2, 6, 30)  # next day 01:30 EST, not 06:30 the same day


def test_dst_daily_job_keeps_local_wall_clock() -> None:
    before = next_fire("0 9 * * *", "Europe/Berlin", utc(2026, 3, 27))
    after = next_fire("0 9 * * *", "Europe/Berlin", utc(2026, 3, 30))
    assert before.hour == 8  # CET = UTC+1
    assert after.hour == 7  # CEST = UTC+2


def test_latest_fire_includes_exact_match() -> None:
    assert latest_fire_at_or_before("*/5 * * * *", "UTC", utc(2026, 1, 1, 10, 5)) == utc(
        2026, 1, 1, 10, 5
    )
    assert latest_fire_at_or_before("*/5 * * * *", "UTC", utc(2026, 1, 1, 10, 7)) == utc(
        2026, 1, 1, 10, 5
    )


def test_plan_fire_on_time() -> None:
    fire, nxt = plan_fire("* * * * *", "UTC", utc(2026, 1, 1, 10, 0), utc(2026, 1, 1, 10, 0, 1))
    assert fire == utc(2026, 1, 1, 10, 0)
    assert nxt == utc(2026, 1, 1, 10, 1)


def test_plan_fire_does_not_backfill_missed_runs() -> None:
    # Scheduler was down for an hour: fire once for the latest slot, then resume.
    fire, nxt = plan_fire("* * * * *", "UTC", utc(2026, 1, 1, 9, 0), utc(2026, 1, 1, 10, 0, 30))
    assert fire == utc(2026, 1, 1, 10, 0)
    assert nxt == utc(2026, 1, 1, 10, 1)
    assert nxt - fire == timedelta(minutes=1)
