"""LLM-43 persistent queue and single active reservation

Revision ID: 0002
Revises: 0001
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "jobs",
        sa.Column("job_id", sa.Uuid(), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("project_id", sa.String(length=36), nullable=False),
        sa.Column("repository", sa.String(length=100), nullable=False),
        sa.Column("issue_id", sa.String(length=32), nullable=False),
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("manifest_revision", sa.Integer(), nullable=False),
        sa.Column("manifest_hash", sa.String(length=64), nullable=False),
        sa.Column("scope_hash", sa.String(length=64), nullable=False),
        sa.Column("policy_revision", sa.String(length=100), nullable=False),
        sa.Column("base_sha", sa.String(length=40), nullable=False),
        sa.Column("role", sa.String(length=3), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("model", sa.String(length=100), nullable=False),
        sa.Column("reasoning", sa.String(length=20), nullable=False),
        sa.Column("state", sa.String(length=16), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("time_budget_seconds", sa.Float(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("base_sha ~ '^[0-9a-f]{40}$'", name=op.f("ck_jobs_base_sha")),
        sa.CheckConstraint("issue_id ~ '^LLM-[0-9]+$'", name=op.f("ck_jobs_issue_id")),
        sa.CheckConstraint("manifest_hash ~ '^[0-9a-f]{64}$'", name=op.f("ck_jobs_manifest_hash")),
        sa.CheckConstraint(
            "project_id = '3d39f6ee-a82d-45c8-bbab-541b3bbc93b6'",
            name=op.f("ck_jobs_single_project"),
        ),
        sa.CheckConstraint("provider = 'codex'", name=op.f("ck_jobs_provider")),
        sa.CheckConstraint(
            "repository = 'slavch3g/Orchestrator'", name=op.f("ck_jobs_single_repository")
        ),
        sa.CheckConstraint("role IN ('DEV', 'REV', 'SUP')", name=op.f("ck_jobs_role")),
        sa.CheckConstraint("scope_hash ~ '^[0-9a-f]{64}$'", name=op.f("ck_jobs_scope_hash")),
        sa.CheckConstraint("state IN ('queued', 'leased', 'expired')", name=op.f("ck_jobs_state")),
        sa.CheckConstraint("available_at < expires_at", name=op.f("ck_jobs_window")),
        sa.CheckConstraint(
            "length(idempotency_key) > 0 AND length(model) > 0 "
            "AND length(reasoning) > 0 AND length(policy_revision) > 0",
            name=op.f("ck_jobs_nonempty"),
        ),
        sa.CheckConstraint("manifest_revision > 0", name=op.f("ck_jobs_manifest_revision")),
        sa.CheckConstraint(
            "time_budget_seconds > 0 AND time_budget_seconds <= 1800", name=op.f("ck_jobs_budget")
        ),
        sa.PrimaryKeyConstraint("job_id", name=op.f("pk_jobs")),
        sa.UniqueConstraint("idempotency_key", name=op.f("uq_jobs_idempotency_key")),
        schema="orchestration",
    )
    op.create_index(
        "ix_jobs_eligibility",
        "jobs",
        ["available_at", "created_at"],
        unique=False,
        schema="orchestration",
        postgresql_where=sa.text("state = 'queued'"),
    )
    op.create_table(
        "attempts",
        sa.Column("attempt_id", sa.Uuid(), nullable=False),
        sa.Column("job_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.String(length=100), nullable=False),
        sa.Column("state", sa.String(length=16), nullable=False),
        sa.Column("role", sa.String(length=3), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("model", sa.String(length=100), nullable=False),
        sa.Column("reasoning", sa.String(length=20), nullable=False),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("deadline", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("provider = 'codex'", name=op.f("ck_attempts_provider")),
        sa.CheckConstraint("role IN ('DEV', 'REV', 'SUP')", name=op.f("ck_attempts_role")),
        sa.CheckConstraint("state = 'leased'", name=op.f("ck_attempts_state")),
        sa.CheckConstraint("attempt_number > 0", name=op.f("ck_attempts_attempt_number")),
        sa.CheckConstraint("deadline > claimed_at", name=op.f("ck_attempts_deadline")),
        sa.CheckConstraint("length(worker_id) > 0", name=op.f("ck_attempts_worker_id")),
        sa.ForeignKeyConstraint(
            ["job_id"], ["orchestration.jobs.job_id"], name=op.f("fk_attempts_job_id_jobs")
        ),
        sa.PrimaryKeyConstraint("attempt_id", name=op.f("pk_attempts")),
        sa.UniqueConstraint("job_id", "attempt_number", name=op.f("uq_attempts_job_id")),
        schema="orchestration",
    )
    op.create_index(
        "uq_attempts_single_active",
        "attempts",
        ["state"],
        unique=True,
        schema="orchestration",
        postgresql_where=sa.text("state = 'leased'"),
    )
    op.create_table(
        "execution_slot",
        sa.Column("slot_id", sa.Integer(), nullable=False),
        sa.Column("active_attempt_id", sa.Uuid(), nullable=True),
        sa.CheckConstraint("slot_id = 1", name=op.f("ck_execution_slot_singleton")),
        sa.ForeignKeyConstraint(
            ["active_attempt_id"],
            ["orchestration.attempts.attempt_id"],
            name=op.f("fk_execution_slot_active_attempt_id_attempts"),
        ),
        sa.PrimaryKeyConstraint("slot_id", name=op.f("pk_execution_slot")),
        schema="orchestration",
    )
    op.bulk_insert(
        sa.table("execution_slot", sa.column("slot_id", sa.Integer), schema="orchestration"),
        [{"slot_id": 1}],
    )


def downgrade() -> None:
    op.drop_table("execution_slot", schema="orchestration")
    op.drop_index(
        "uq_attempts_single_active",
        table_name="attempts",
        schema="orchestration",
        postgresql_where=sa.text("state = 'leased'"),
    )
    op.drop_table("attempts", schema="orchestration")
    op.drop_index(
        "ix_jobs_eligibility",
        table_name="jobs",
        schema="orchestration",
        postgresql_where=sa.text("state = 'queued'"),
    )
    op.drop_table("jobs", schema="orchestration")
