"""initial schema: tenants, jobs, job_runs, job_dependencies, schedules, workers

Revision ID: 0001
Revises:
Create Date: 2026-11-03
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql as pg

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

STATUSES = ("blocked", "pending", "running", "succeeded", "failed", "dead", "cancelled")


def _ts(name: str, *, nullable: bool = True, default: bool = False) -> sa.Column:  # type: ignore[type-arg]
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        nullable=nullable,
        server_default=sa.func.now() if default else None,
    )


def upgrade() -> None:
    job_status = pg.ENUM(*STATUSES, name="job_status", create_type=False)
    job_status.create(op.get_bind(), checkfirst=True)

    op.create_table(
        "tenants",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("name", sa.Text, nullable=False, unique=True),
        sa.Column("api_key_hash", sa.Text, nullable=False, unique=True),
        sa.Column("rate_limit_per_minute", sa.Integer, nullable=False, server_default="600"),
        sa.Column("max_concurrency", sa.Integer, nullable=False, server_default="10"),
        _ts("created_at", nullable=False, default=True),
    )

    op.create_table(
        "schedules",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            pg.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("name", sa.Text, nullable=False),
        sa.Column("cron_expr", sa.Text, nullable=False),
        sa.Column("timezone", sa.Text, nullable=False, server_default="UTC"),
        sa.Column("job_type", sa.Text, nullable=False),
        sa.Column("payload", pg.JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("priority", sa.SmallInteger, nullable=False, server_default="0"),
        sa.Column("max_attempts", sa.Integer, nullable=False, server_default="5"),
        sa.Column("enabled", sa.Boolean, nullable=False, server_default=sa.text("true")),
        _ts("next_run_at"),
        _ts("last_run_at"),
        _ts("created_at", nullable=False, default=True),
        _ts("updated_at", nullable=False, default=True),
        sa.UniqueConstraint("tenant_id", "name", name="uq_schedules_tenant_name"),
    )
    op.create_index(
        "ix_schedules_due", "schedules", ["next_run_at"], postgresql_where=sa.text("enabled")
    )

    op.create_table(
        "jobs",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            pg.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("type", sa.Text, nullable=False),
        sa.Column("payload", pg.JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("priority", sa.SmallInteger, nullable=False, server_default="0"),
        sa.Column("status", job_status, nullable=False, server_default="pending"),
        _ts("run_at", nullable=False, default=True),
        sa.Column("attempts", sa.Integer, nullable=False, server_default="0"),
        sa.Column("max_attempts", sa.Integer, nullable=False, server_default="5"),
        sa.Column("backoff_base_seconds", sa.Integer, nullable=False, server_default="2"),
        sa.Column("backoff_max_seconds", sa.Integer, nullable=False, server_default="300"),
        sa.Column("timeout_seconds", sa.Integer, nullable=False, server_default="60"),
        sa.Column("idempotency_key", sa.Text),
        sa.Column("locked_by", sa.Text),
        _ts("lease_expires_at"),
        sa.Column("result", pg.JSONB),
        sa.Column("last_error", sa.Text),
        sa.Column(
            "schedule_id",
            pg.UUID(as_uuid=True),
            sa.ForeignKey("schedules.id", ondelete="SET NULL"),
        ),
        _ts("created_at", nullable=False, default=True),
        _ts("updated_at", nullable=False, default=True),
        _ts("started_at"),
        _ts("finished_at"),
        sa.UniqueConstraint("tenant_id", "idempotency_key", name="uq_jobs_tenant_idempotency"),
        sa.CheckConstraint("max_attempts >= 1", name="ck_jobs_max_attempts"),
        sa.CheckConstraint("timeout_seconds >= 1", name="ck_jobs_timeout"),
    )
    # Partial indexes keep the hot paths small: only claimable / running rows are indexed.
    op.create_index(
        "ix_jobs_claim",
        "jobs",
        [sa.text("priority DESC"), "run_at"],
        postgresql_where=sa.text("status IN ('pending', 'failed')"),
    )
    op.create_index(
        "ix_jobs_lease",
        "jobs",
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'running'"),
    )
    op.create_index("ix_jobs_tenant_status", "jobs", ["tenant_id", "status"])
    op.create_index(
        "ix_jobs_tenant_created",
        "jobs",
        ["tenant_id", sa.text("created_at DESC"), sa.text("id DESC")],
    )
    op.create_index("ix_jobs_schedule", "jobs", ["schedule_id"])

    op.create_table(
        "job_runs",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column(
            "job_id",
            pg.UUID(as_uuid=True),
            sa.ForeignKey("jobs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("attempt", sa.Integer, nullable=False),
        sa.Column("worker_id", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        _ts("started_at", nullable=False, default=True),
        _ts("finished_at"),
        sa.Column("duration_ms", sa.Integer),
        sa.Column("error", sa.Text),
    )
    op.create_index("ix_job_runs_job", "job_runs", ["job_id", "attempt"])
    op.create_index("ix_job_runs_finished", "job_runs", ["finished_at"])

    op.create_table(
        "job_dependencies",
        sa.Column(
            "job_id",
            pg.UUID(as_uuid=True),
            sa.ForeignKey("jobs.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column(
            "depends_on_job_id",
            pg.UUID(as_uuid=True),
            sa.ForeignKey("jobs.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.CheckConstraint("job_id <> depends_on_job_id", name="ck_no_self_dependency"),
    )
    op.create_index("ix_job_deps_parent", "job_dependencies", ["depends_on_job_id"])

    op.create_table(
        "workers",
        sa.Column("id", sa.Text, primary_key=True),
        _ts("started_at", nullable=False, default=True),
        _ts("last_heartbeat_at", nullable=False, default=True),
        sa.Column("status", sa.Text, nullable=False, server_default="online"),
        sa.Column("concurrency", sa.Integer, nullable=False),
    )

    op.create_table(
        "exactly_once_probe",
        sa.Column("key", sa.Text, primary_key=True),
        sa.Column("job_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("executions", sa.Integer, nullable=False, server_default="1"),
        _ts("created_at", nullable=False, default=True),
    )


def downgrade() -> None:
    for table in (
        "exactly_once_probe",
        "workers",
        "job_dependencies",
        "job_runs",
        "jobs",
        "schedules",
        "tenants",
    ):
        op.drop_table(table)
    pg.ENUM(name="job_status").drop(op.get_bind(), checkfirst=True)
