import uuid
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from taskflow.config import normalize_database_url
from taskflow.db.repositories.jobs import decode_cursor, encode_cursor
from taskflow.errors import InvalidRequest
from taskflow.schemas.jobs import BatchJobCreate, JobCreate
from taskflow.schemas.other import ScheduleCreate, ScheduleUpdate, TenantCreate
from taskflow.tasks import PayloadError, get_task, registered_tasks, validate_payload


def test_job_create_defaults() -> None:
    job = JobCreate(type="sleep")
    assert job.priority == 0 and job.max_attempts == 5 and job.depends_on == []


@pytest.mark.parametrize(
    "body",
    [
        {"type": "sleep", "run_at": "2030-01-01T00:00:00Z", "delay_seconds": 5},
        {"type": "sleep", "run_at": "2030-01-01T00:00:00"},  # naive
        {"type": "sleep", "max_attempts": 0},
        {"type": "sleep", "backoff_base_seconds": 10, "backoff_max_seconds": 5},
        {"type": "sleep", "unknown_field": 1},
        {"type": ""},
    ],
)
def test_job_create_rejects(body: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        JobCreate.model_validate(body)


def test_duplicate_dependencies_rejected() -> None:
    dep = str(uuid.uuid4())
    with pytest.raises(ValidationError):
        JobCreate.model_validate({"type": "sleep", "depends_on": [dep, dep]})


def test_batch_limits() -> None:
    with pytest.raises(ValidationError):
        BatchJobCreate.model_validate({"jobs": []})
    with pytest.raises(ValidationError):
        BatchJobCreate.model_validate({"jobs": [{"type": "sleep"}] * 501})


def test_schedule_validation() -> None:
    ok = ScheduleCreate(
        name="n", cron_expr="0  9 * * 1-5", timezone="Asia/Kolkata", job_type="sleep"
    )
    assert ok.cron_expr == "0 9 * * 1-5"
    with pytest.raises(ValidationError):
        ScheduleCreate(name="n", cron_expr="every minute", job_type="sleep")
    with pytest.raises(ValidationError):
        ScheduleCreate(name="n", cron_expr="* * * * *", timezone="Mars/Olympus", job_type="sleep")
    assert ScheduleUpdate(enabled=False).cron_expr is None
    with pytest.raises(ValidationError):
        ScheduleUpdate(timezone="Nowhere/Land")


def test_tenant_create_bring_your_own_key_min_length() -> None:
    with pytest.raises(ValidationError):
        TenantCreate(name="x", api_key="short")


def test_registry_has_builtin_handlers_and_validates() -> None:
    names = {t.name for t in registered_tasks()}
    assert {"sleep", "http_request", "flaky", "fibonacci", "generate_report"} <= names
    assert {"exactly_once_probe"} <= names
    assert validate_payload("sleep", {"seconds": "1.5"}) == {"seconds": 1.5}
    with pytest.raises(PayloadError):
        validate_payload("sleep", {"seconds": -1})
    with pytest.raises(KeyError):
        validate_payload("missing", {})
    assert get_task("flaky") is not None


def test_duplicate_registration_fails() -> None:
    from taskflow.tasks import task

    with pytest.raises(ValueError):

        @task("sleep")
        async def again(ctx, payload):  # type: ignore[no-untyped-def]
            return {}


@pytest.mark.parametrize(
    ("url", "expected", "args"),
    [
        (
            "postgres://u:p@h:5432/db",
            "postgresql+asyncpg://u:p@h:5432/db",
            {},
        ),
        (
            "postgresql://u:p@ep-x-pooler.neon.tech/db?sslmode=require&channel_binding=require",
            "postgresql+asyncpg://u:p@ep-x-pooler.neon.tech/db",
            {"ssl": "require", "statement_cache_size": 0},
        ),
        (
            "postgresql+asyncpg://u@localhost/db",
            "postgresql+asyncpg://u@localhost/db",
            {},
        ),
    ],
)
def test_normalize_database_url(url: str, expected: str, args: dict[str, object]) -> None:
    clean, connect_args = normalize_database_url(url)
    namer = connect_args.pop("prepared_statement_name_func", None)
    assert (clean, connect_args) == (expected, args)
    if "pooler" in url:
        assert namer is not None and namer() != namer()


def test_cursor_roundtrip_and_garbage() -> None:
    ts, jid = datetime(2026, 1, 1, tzinfo=UTC), uuid.uuid4()
    assert decode_cursor(encode_cursor(ts, jid)) == (ts, jid)
    with pytest.raises(InvalidRequest):
        decode_cursor("not-a-cursor")
