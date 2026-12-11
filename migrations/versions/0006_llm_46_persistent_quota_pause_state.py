"""LLM-46 persistent subscription quota pause/resume decisions.

Revision ID: 0006
Revises: 0005
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0006"
down_revision: str | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "quota_states",
        sa.Column("job_id", sa.Uuid(), primary_key=True),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("attempt_id", sa.Uuid()),
        sa.Column("fencing_token", sa.BigInteger()),
        sa.Column("decision", JSONB, nullable=False),
        sa.ForeignKeyConstraint(["job_id"], ["orchestration.jobs.job_id"]),
        sa.CheckConstraint("version > 0", name=op.f("ck_quota_states_version")),
        sa.CheckConstraint(
            "(attempt_id IS NULL AND fencing_token IS NULL) OR "
            "(attempt_id IS NOT NULL AND fencing_token IS NOT NULL AND fencing_token > 0)",
            name=op.f("ck_quota_states_identity"),
        ),
        schema="orchestration",
    )

    op.execute("""
        CREATE FUNCTION orchestration.reject_quota_state_erasure() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            RAISE EXCEPTION 'quota pause state cannot be erased';
        END $$
    """)
    op.execute("""
        CREATE TRIGGER no_history_delete BEFORE DELETE ON orchestration.quota_states
        FOR EACH ROW EXECUTE FUNCTION orchestration.reject_quota_state_erasure()
    """)
    op.execute("""
        CREATE TRIGGER no_quota_truncate BEFORE TRUNCATE ON orchestration.quota_states
        FOR EACH STATEMENT EXECUTE FUNCTION orchestration.reject_quota_state_erasure()
    """)
    op.execute("""
        CREATE FUNCTION orchestration.guard_quota_stop() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            IF (OLD.decision->>'reconciliation_required')::boolean IS TRUE AND
               OLD.attempt_id IS NOT NULL AND EXISTS (
                   SELECT 1 FROM orchestration.execution_slot
                   WHERE active_attempt_id = OLD.attempt_id
                     AND fencing_token = OLD.fencing_token
               ) AND (
                   NEW.attempt_id IS DISTINCT FROM OLD.attempt_id OR
                   NEW.fencing_token IS DISTINCT FROM OLD.fencing_token OR
                   (NEW.decision->>'reconciliation_required')::boolean IS DISTINCT FROM TRUE
               ) THEN
                RAISE EXCEPTION 'quota stop requires exact-attempt reconciliation';
            END IF;
            IF NEW.job_id IS DISTINCT FROM OLD.job_id OR NEW.version != OLD.version + 1 THEN
                RAISE EXCEPTION 'quota state version must advance exactly once';
            END IF;
            RETURN NEW;
        END $$
    """)
    op.execute("""
        CREATE TRIGGER quota_stop_latch BEFORE UPDATE ON orchestration.quota_states
        FOR EACH ROW EXECUTE FUNCTION orchestration.guard_quota_stop()
    """)


def downgrade() -> None:
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM orchestration.quota_states) THEN
                RAISE EXCEPTION 'quota downgrade requires empty pause history';
            END IF;
        END $$
    """)
    op.drop_table("quota_states", schema="orchestration")
    op.execute("DROP FUNCTION IF EXISTS orchestration.reject_quota_state_erasure()")
    op.execute("DROP FUNCTION IF EXISTS orchestration.guard_quota_stop()")
