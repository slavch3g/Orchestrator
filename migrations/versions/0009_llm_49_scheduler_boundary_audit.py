"""LLM-49 immutable scheduler boundary audit and dispatch replay barrier."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "scheduler_events",
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column(
            "attempt_id",
            sa.Uuid(),
            sa.ForeignKey("orchestration.attempts.attempt_id"),
            nullable=False,
        ),
        sa.Column("operation", sa.String(16), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        schema="orchestration",
    )
    op.create_index(
        "uq_scheduler_dispatch_attempt",
        "scheduler_events",
        ["attempt_id"],
        unique=True,
        schema="orchestration",
        postgresql_where=sa.text("operation = 'dispatch'"),
    )
    for event, name, level in (
        ("DELETE", "no_history_delete", "ROW"),
        ("UPDATE", "no_history_update", "ROW"),
        ("TRUNCATE", "no_history_truncate", "STATEMENT"),
    ):
        op.execute(f"""CREATE TRIGGER {name} BEFORE {event} ON orchestration.scheduler_events
            FOR EACH {level} EXECUTE FUNCTION
            orchestration.reject_authorization_history_change()""")


def downgrade() -> None:
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT 1 FROM orchestration.scheduler_events) THEN
            RAISE EXCEPTION 'scheduler audit history must be preserved';
        END IF;
    END $$""")
    op.drop_table("scheduler_events", schema="orchestration")
