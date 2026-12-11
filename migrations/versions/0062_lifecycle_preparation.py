"""LLM-61 durable single-use preparation and dispatch ownership."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0062"
down_revision = "0061"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "lifecycle_preparations",
        sa.Column(
            "attempt_id",
            sa.Uuid(),
            sa.ForeignKey("orchestration.attempts.attempt_id"),
            primary_key=True,
        ),
        sa.Column("lifecycle_id", sa.Uuid(), nullable=False),
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("issue_id", sa.String(32), nullable=False),
        sa.Column("lifecycle_version", sa.Integer(), nullable=False),
        sa.Column("phase", sa.String(16), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.UniqueConstraint("batch_id", "issue_id", "lifecycle_version"),
        sa.CheckConstraint(
            "phase IN ('prepared','dispatching','registered','reconciling','resolved')",
            name=op.f("ck_lifecycle_preparations_phase"),
        ),
        schema="orchestration",
    )
    op.create_index(
        "uq_lifecycle_preparation_active",
        "lifecycle_preparations",
        ["batch_id", "issue_id"],
        unique=True,
        schema="orchestration",
        postgresql_where=sa.text("phase <> 'resolved'"),
    )
    op.create_table(
        "lifecycle_preparation_events",
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column(
            "attempt_id",
            sa.Uuid(),
            sa.ForeignKey("orchestration.lifecycle_preparations.attempt_id"),
            nullable=False,
        ),
        sa.Column("phase", sa.String(16), nullable=False),
        schema="orchestration",
    )
    for table in ("lifecycle_preparations", "lifecycle_preparation_events"):
        for event, name, level in (
            ("DELETE", "no_history_delete", "ROW"),
            ("TRUNCATE", "no_history_truncate", "STATEMENT"),
        ):
            op.execute(
                f"CREATE TRIGGER {name} BEFORE {event} ON orchestration.{table} "
                f"FOR EACH {level} EXECUTE FUNCTION "
                "orchestration.reject_authorization_history_change()"
            )
    op.execute(
        "CREATE TRIGGER no_history_update BEFORE UPDATE ON "
        "orchestration.lifecycle_preparation_events FOR EACH ROW EXECUTE FUNCTION "
        "orchestration.reject_authorization_history_change()"
    )
    op.execute("""CREATE FUNCTION orchestration.guard_lifecycle_preparation() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
        IF (to_jsonb(NEW) - 'phase') <> (to_jsonb(OLD) - 'phase')
          OR NOT ((OLD.phase='prepared' AND NEW.phase IN ('dispatching','reconciling'))
            OR (OLD.phase='dispatching' AND NEW.phase IN ('registered','reconciling'))
            OR (OLD.phase='registered' AND NEW.phase='reconciling')
            OR (OLD.phase='reconciling' AND NEW.phase='resolved'))
        THEN RAISE EXCEPTION 'immutable preparation or illegal transition'; END IF;
        RETURN NEW; END $$""")
    op.execute(
        "CREATE TRIGGER preparation_guard BEFORE UPDATE ON "
        "orchestration.lifecycle_preparations FOR EACH ROW EXECUTE FUNCTION "
        "orchestration.guard_lifecycle_preparation()"
    )


def downgrade() -> None:
    op.execute("""DO $$ BEGIN IF EXISTS (SELECT 1 FROM orchestration.lifecycle_preparations)
        THEN RAISE EXCEPTION 'preparation history must be preserved'; END IF; END $$""")
    op.drop_table("lifecycle_preparation_events", schema="orchestration")
    op.drop_table("lifecycle_preparations", schema="orchestration")
    op.execute("DROP FUNCTION orchestration.guard_lifecycle_preparation()")
