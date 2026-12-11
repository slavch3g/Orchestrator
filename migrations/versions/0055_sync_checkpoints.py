"""Persist trusted Linear synchronization intents, independently of scheduler state."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0055_sync_checkpoints"
down_revision: str | None = "0001"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "linear_sync_checkpoints",
        sa.Column("issue_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("identifier", sa.Text(), nullable=False),
        sa.Column("project_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("generation", sa.BigInteger(), nullable=False),
        sa.Column("state", postgresql.JSONB(), nullable=False),
        sa.UniqueConstraint("identifier", name="uq_linear_sync_checkpoints_identifier"),
        sa.CheckConstraint(
            "generation > 0", name=op.f("ck_linear_sync_checkpoints_positive_generation")
        ),
        sa.CheckConstraint(
            "project_id = '3d39f6ee-a82d-45c8-bbab-541b3bbc93b6'::uuid",
            name=op.f("ck_linear_sync_checkpoints_orchestrator_only"),
        ),
        schema="audit",
    )
    op.execute("""CREATE FUNCTION audit.protect_linear_sync_history() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN
      RAISE EXCEPTION 'Linear synchronization checkpoints cannot be deleted or truncated';
    END $$""")
    op.execute("""CREATE TRIGGER preserve_linear_sync_history BEFORE DELETE OR TRUNCATE
    ON audit.linear_sync_checkpoints FOR EACH STATEMENT
    EXECUTE FUNCTION audit.protect_linear_sync_history()""")


def downgrade() -> None:
    op.execute("""DO $$ BEGIN
      IF EXISTS (SELECT 1 FROM audit.linear_sync_checkpoints) THEN
        RAISE EXCEPTION 'Refuse to erase persisted Linear synchronization history';
      END IF;
    END $$""")
    op.drop_table("linear_sync_checkpoints", schema="audit")
    op.execute("DROP FUNCTION audit.protect_linear_sync_history()")
