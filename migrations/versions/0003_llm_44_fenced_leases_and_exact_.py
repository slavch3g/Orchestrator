"""LLM-44 fenced leases and exact reconciliation

Revision ID: 0003
Revises: 0002
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "attempt_checkpoints",
        sa.Column("checkpoint_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_id", sa.Uuid(), nullable=False),
        sa.Column("lease_id", sa.Uuid(), nullable=False),
        sa.Column("fencing_token", sa.BigInteger(), nullable=False),
        sa.Column("sequence", sa.Integer(), nullable=False),
        sa.Column("artifact_ref", sa.String(length=512), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "content_hash ~ '^[0-9a-f]{64}$'", name=op.f("ck_attempt_checkpoints_content_hash")
        ),
        sa.CheckConstraint(
            "sequence > 0 AND fencing_token > 0", name=op.f("ck_attempt_checkpoints_sequence_fence")
        ),
        sa.ForeignKeyConstraint(
            ["attempt_id"],
            ["orchestration.attempts.attempt_id"],
            name=op.f("fk_attempt_checkpoints_attempt_id_attempts"),
        ),
        sa.PrimaryKeyConstraint("checkpoint_id", name=op.f("pk_attempt_checkpoints")),
        sa.UniqueConstraint(
            "attempt_id", "sequence", name=op.f("uq_attempt_checkpoints_attempt_id")
        ),
        schema="orchestration",
    )
    op.add_column(
        "attempts", sa.Column("lease_id", sa.Uuid(), nullable=True), schema="orchestration"
    )
    op.add_column(
        "attempts",
        sa.Column("fencing_token", sa.BigInteger(), nullable=True),
        schema="orchestration",
    )
    op.add_column(
        "attempts",
        sa.Column("state_version", sa.Integer(), server_default="1", nullable=False),
        schema="orchestration",
    )
    op.add_column(
        "attempts",
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
        schema="orchestration",
    )
    op.add_column(
        "attempts",
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        schema="orchestration",
    )
    op.add_column(
        "attempts",
        sa.Column("execution_ref", sa.String(length=200), nullable=True),
        schema="orchestration",
    )
    op.add_column(
        "attempts",
        sa.Column("reported_outcome", sa.String(length=16), nullable=True),
        schema="orchestration",
    )
    op.add_column(
        "attempts",
        sa.Column("reconciliation_reason", sa.String(length=32), nullable=True),
        schema="orchestration",
    )
    op.add_column(
        "attempts",
        sa.Column("ended_at", sa.DateTime(timezone=True), nullable=True),
        schema="orchestration",
    )
    op.add_column(
        "attempts", sa.Column("verification_id", sa.Uuid(), nullable=True), schema="orchestration"
    )
    op.add_column(
        "attempts",
        sa.Column("stop_verification", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        schema="orchestration",
    )
    op.add_column(
        "attempts",
        sa.Column("reconciled_retry", sa.Boolean(), nullable=True),
        schema="orchestration",
    )
    # Existing reservations are quarantined; migration never proves a process stopped.
    op.execute(
        "UPDATE orchestration.attempts SET lease_id=gen_random_uuid(), "
        "heartbeat_at=claimed_at, lease_expires_at=deadline"
    )
    op.execute(
        "WITH fences AS (SELECT attempt_id, row_number() OVER "
        "(ORDER BY claimed_at, attempt_id) AS fence FROM orchestration.attempts) "
        "UPDATE orchestration.attempts a SET fencing_token=f.fence FROM fences f "
        "WHERE a.attempt_id=f.attempt_id"
    )
    for column in ("lease_id", "fencing_token", "heartbeat_at", "lease_expires_at"):
        op.alter_column("attempts", column, nullable=False, schema="orchestration")
    op.drop_constraint(op.f("ck_attempts_state"), "attempts", schema="orchestration", type_="check")
    op.drop_constraint(
        op.f("ck_attempts_attempt_number"), "attempts", schema="orchestration", type_="check"
    )
    op.drop_constraint(op.f("ck_jobs_state"), "jobs", schema="orchestration", type_="check")
    op.drop_index(
        op.f("uq_attempts_single_active"),
        table_name="attempts",
        schema="orchestration",
        postgresql_where="((state)::text = 'leased'::text)",
    )
    op.create_index(
        "uq_attempts_single_active",
        "attempts",
        [sa.literal_column("(fencing_token * 0)")],
        unique=True,
        schema="orchestration",
        postgresql_where=sa.text("state IN ('leased','running','reconciling')"),
    )
    op.create_unique_constraint(
        op.f("uq_attempts_lease_id"), "attempts", ["lease_id"], schema="orchestration"
    )
    op.create_unique_constraint(
        op.f("uq_attempts_verification_id"), "attempts", ["verification_id"], schema="orchestration"
    )
    op.add_column(
        "execution_slot",
        sa.Column("fencing_token", sa.BigInteger(), server_default="0", nullable=False),
        schema="orchestration",
    )
    op.add_column(
        "jobs",
        sa.Column("max_attempts", sa.Integer(), server_default="1", nullable=False),
        schema="orchestration",
    )
    op.execute(
        "UPDATE orchestration.execution_slot SET fencing_token="
        "(SELECT coalesce(max(fencing_token),0) FROM orchestration.attempts)"
    )
    op.execute(
        "UPDATE orchestration.attempts SET state='reconciling', "
        "reconciliation_reason='migration_recovery'"
    )
    op.execute("UPDATE orchestration.jobs SET state='reconciling' WHERE state='leased'")
    op.create_check_constraint(
        op.f("ck_attempts_state"),
        "attempts",
        "state IN ('leased','running','reconciling','succeeded','failed',"
        "'timed_out','interrupted','cancelled')",
        schema="orchestration",
    )
    op.create_check_constraint(
        op.f("ck_attempts_attempt_number"),
        "attempts",
        "attempt_number BETWEEN 1 AND 4",
        schema="orchestration",
    )
    op.create_check_constraint(
        op.f("ck_attempts_fence_version"),
        "attempts",
        "fencing_token > 0 AND state_version > 0",
        schema="orchestration",
    )
    op.create_check_constraint(
        op.f("ck_attempts_lease_window"),
        "attempts",
        "lease_expires_at > claimed_at AND lease_expires_at <= deadline",
        schema="orchestration",
    )
    op.create_check_constraint(
        op.f("ck_attempts_outcome"),
        "attempts",
        "reported_outcome IS NULL OR reported_outcome IN "
        "('succeeded','failed','timed_out','interrupted','cancelled')",
        schema="orchestration",
    )
    op.create_check_constraint(
        op.f("ck_jobs_state"),
        "jobs",
        "state IN ('queued','leased','expired','running','reconciling',"
        "'succeeded','failed','cancelled')",
        schema="orchestration",
    )
    op.create_check_constraint(
        op.f("ck_jobs_max_attempts"), "jobs", "max_attempts BETWEEN 1 AND 4", schema="orchestration"
    )
    op.create_check_constraint(
        op.f("ck_execution_slot_fence"),
        "execution_slot",
        "fencing_token >= 0",
        schema="orchestration",
    )


def downgrade() -> None:
    # Refuse to erase live ownership, checkpoints or completed-attempt evidence.
    op.execute(
        "DO $$ BEGIN IF EXISTS (SELECT 1 FROM orchestration.attempts) "
        "THEN RAISE EXCEPTION '0003 downgrade requires an empty queue history'; "
        "END IF; END $$"
    )
    op.drop_constraint(op.f("ck_jobs_max_attempts"), "jobs", schema="orchestration", type_="check")
    op.drop_constraint(
        op.f("ck_execution_slot_fence"), "execution_slot", schema="orchestration", type_="check"
    )
    for name in ("state", "attempt_number", "fence_version", "lease_window", "outcome"):
        op.drop_constraint(
            op.f("ck_attempts_" + name), "attempts", schema="orchestration", type_="check"
        )
    op.drop_constraint(op.f("ck_jobs_state"), "jobs", schema="orchestration", type_="check")
    op.create_check_constraint(
        op.f("ck_jobs_state"),
        "jobs",
        "state IN ('queued','leased','expired')",
        schema="orchestration",
    )
    op.create_check_constraint(
        op.f("ck_attempts_state"), "attempts", "state = 'leased'", schema="orchestration"
    )
    op.create_check_constraint(
        op.f("ck_attempts_attempt_number"), "attempts", "attempt_number > 0", schema="orchestration"
    )
    op.drop_column("jobs", "max_attempts", schema="orchestration")
    op.drop_column("execution_slot", "fencing_token", schema="orchestration")
    op.drop_constraint(
        op.f("uq_attempts_verification_id"), "attempts", schema="orchestration", type_="unique"
    )
    op.drop_constraint(
        op.f("uq_attempts_lease_id"), "attempts", schema="orchestration", type_="unique"
    )
    op.drop_index(
        "uq_attempts_single_active",
        table_name="attempts",
        schema="orchestration",
        postgresql_where=sa.text("state IN ('leased','running','reconciling')"),
    )
    op.create_index(
        op.f("uq_attempts_single_active"),
        "attempts",
        ["state"],
        unique=True,
        schema="orchestration",
        postgresql_where="((state)::text = 'leased'::text)",
    )
    op.drop_column("attempts", "reconciled_retry", schema="orchestration")
    op.drop_column("attempts", "stop_verification", schema="orchestration")
    op.drop_column("attempts", "verification_id", schema="orchestration")
    op.drop_column("attempts", "ended_at", schema="orchestration")
    op.drop_column("attempts", "reconciliation_reason", schema="orchestration")
    op.drop_column("attempts", "reported_outcome", schema="orchestration")
    op.drop_column("attempts", "execution_ref", schema="orchestration")
    op.drop_column("attempts", "lease_expires_at", schema="orchestration")
    op.drop_column("attempts", "heartbeat_at", schema="orchestration")
    op.drop_column("attempts", "state_version", schema="orchestration")
    op.drop_column("attempts", "fencing_token", schema="orchestration")
    op.drop_column("attempts", "lease_id", schema="orchestration")
    op.drop_table("attempt_checkpoints", schema="orchestration")
