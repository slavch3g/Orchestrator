"""Minimum append-only authenticated control events; no scheduler queue/ledger."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0059_control_events"
down_revision: str | None = "0055_sync_checkpoints"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "control_events",
        sa.Column("request_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("version", sa.BigInteger(), nullable=False),
        sa.Column("sequence", sa.BigInteger(), nullable=False),
        sa.Column("project_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event", postgresql.JSONB(), nullable=False),
        sa.UniqueConstraint("batch_id", "sequence", name="uq_control_events_batch_id_sequence"),
        sa.CheckConstraint("version > 0", name=op.f("ck_control_events_positive_version")),
        sa.CheckConstraint("sequence > 0", name=op.f("ck_control_events_positive_sequence")),
        sa.CheckConstraint(
            "project_id = '3d39f6ee-a82d-45c8-bbab-541b3bbc93b6'::uuid",
            name=op.f("ck_control_events_orchestrator_only"),
        ),
        schema="audit",
    )
    op.execute("""CREATE FUNCTION audit.protect_control_events() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'Control evidence is immutable'; END $$""")
    op.execute("""CREATE TRIGGER preserve_control_events BEFORE UPDATE OR DELETE OR TRUNCATE
    ON audit.control_events FOR EACH STATEMENT EXECUTE FUNCTION audit.protect_control_events()""")


def downgrade() -> None:
    op.execute("""DO $$ BEGIN IF EXISTS (SELECT 1 FROM audit.control_events) THEN
    RAISE EXCEPTION 'Refuse to erase control evidence'; END IF; END $$""")
    op.drop_table("control_events", schema="audit")
    op.execute("DROP FUNCTION audit.protect_control_events()")
