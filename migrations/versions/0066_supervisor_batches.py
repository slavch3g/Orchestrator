"""LLM-66 persistent flat batch selection, bounded intents and history."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0066_supervisor_batches"
down_revision = "0065_parent_integration"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "supervisor_batches",
        sa.Column(
            "batch_id",
            sa.Uuid(),
            sa.ForeignKey("orchestration.authorization_batches.batch_id"),
            primary_key=True,
        ),
        sa.Column("branch", sa.String(100), nullable=False, unique=True),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.CheckConstraint("version > 0", name=op.f("ck_supervisor_batches_version")),
        schema="orchestration",
    )
    op.create_table(
        "supervisor_batch_events",
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column(
            "batch_id",
            sa.Uuid(),
            sa.ForeignKey("orchestration.supervisor_batches.batch_id"),
            nullable=False,
        ),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.UniqueConstraint("batch_id", "version"),
        schema="orchestration",
    )
    op.create_table(
        "supervisor_batch_attempts",
        sa.Column(
            "attempt_id",
            sa.Uuid(),
            sa.ForeignKey("orchestration.attempts.attempt_id"),
            primary_key=True,
        ),
        sa.Column(
            "batch_id",
            sa.Uuid(),
            sa.ForeignKey("orchestration.supervisor_batches.batch_id"),
            nullable=False,
        ),
        sa.Column("seconds", sa.Float(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.CheckConstraint(
            "seconds > 0 AND seconds <= 1800",
            name=op.f("ck_supervisor_batch_attempts_bounded_seconds"),
        ),
        schema="orchestration",
    )
    for table in ("supervisor_batches", "supervisor_batch_events", "supervisor_batch_attempts"):
        for event, name, level in (
            ("DELETE", "no_history_delete", "ROW"),
            ("TRUNCATE", "no_history_truncate", "STATEMENT"),
        ):
            op.execute(
                f"CREATE TRIGGER {name} BEFORE {event} ON orchestration.{table} "
                f"FOR EACH {level} EXECUTE FUNCTION "
                "orchestration.reject_authorization_history_change()"
            )
        if table != "supervisor_batches":
            op.execute(
                f"CREATE TRIGGER no_history_update BEFORE UPDATE ON orchestration.{table} "
                "FOR EACH ROW EXECUTE FUNCTION orchestration.reject_authorization_history_change()"
            )
    op.execute("""CREATE FUNCTION orchestration.guard_supervisor_batch()
    RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
      IF NEW.batch_id <> OLD.batch_id OR NEW.branch <> OLD.branch OR NEW.version <> OLD.version+1
      OR (NEW.payload->'reference') IS DISTINCT FROM (OLD.payload->'reference')
      OR (NEW.payload->'anchor_sha') IS DISTINCT FROM (OLD.payload->'anchor_sha')
      OR (NEW.payload->'total_seconds') IS DISTINCT FROM (OLD.payload->'total_seconds')
      OR (NEW.payload->>'version')::integer <> NEW.version
      OR (NEW.payload->>'reserved_seconds')::double precision
         < (OLD.payload->>'reserved_seconds')::double precision
      OR (NEW.payload->>'reserved_seconds')::double precision
         > (NEW.payload->>'total_seconds')::double precision
      OR NOT ((NEW.payload->'completed') @> (OLD.payload->'completed'))
      OR NOT ((NEW.payload->'operations') @> (OLD.payload->'operations'))
      THEN RAISE EXCEPTION 'batch identity/version/budget/history invariant'; END IF;
      RETURN NEW; END $$""")
    op.execute(
        "CREATE TRIGGER supervisor_batch_guard BEFORE UPDATE ON orchestration.supervisor_batches "
        "FOR EACH ROW EXECUTE FUNCTION orchestration.guard_supervisor_batch()"
    )


def downgrade() -> None:
    op.execute("""DO $$ BEGIN IF EXISTS(SELECT 1 FROM orchestration.supervisor_batches)
    OR EXISTS(SELECT 1 FROM orchestration.supervisor_batch_events)
    OR EXISTS(SELECT 1 FROM orchestration.supervisor_batch_attempts)
    THEN RAISE EXCEPTION 'batch history must be preserved'; END IF; END $$""")
    for table in ("supervisor_batch_attempts", "supervisor_batch_events", "supervisor_batches"):
        op.drop_table(table, schema="orchestration")
    op.execute("DROP FUNCTION orchestration.guard_supervisor_batch()")
