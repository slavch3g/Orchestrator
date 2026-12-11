"""LLM-61 bounded issue lifecycle and immutable transition history."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0061"
down_revision = "0009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "issue_lifecycles",
        sa.Column("lifecycle_id", sa.Uuid(), primary_key=True),
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("issue_id", sa.String(32), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("corrections", sa.Integer(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.UniqueConstraint("batch_id", "issue_id"),
        sa.CheckConstraint("version > 0", name=op.f("ck_issue_lifecycles_version")),
        sa.CheckConstraint(
            "corrections BETWEEN 0 AND 3", name=op.f("ck_issue_lifecycles_correction_limit")
        ),
        schema="orchestration",
    )
    op.create_table(
        "lifecycle_events",
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column(
            "lifecycle_id",
            sa.Uuid(),
            sa.ForeignKey("orchestration.issue_lifecycles.lifecycle_id"),
            nullable=False,
        ),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("command_hash", sa.String(64), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.UniqueConstraint("lifecycle_id", "version"),
        schema="orchestration",
    )
    for table in ("issue_lifecycles", "lifecycle_events"):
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
        "CREATE TRIGGER no_history_update BEFORE UPDATE ON orchestration.lifecycle_events "
        "FOR EACH ROW EXECUTE FUNCTION orchestration.reject_authorization_history_change()"
    )
    op.execute("""CREATE FUNCTION orchestration.guard_lifecycle_projection()
        RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NEW.lifecycle_id <> OLD.lifecycle_id OR NEW.batch_id <> OLD.batch_id
           OR NEW.issue_id <> OLD.issue_id
           OR NEW.version <> OLD.version + 1 OR NEW.corrections < OLD.corrections
           OR NEW.corrections > OLD.corrections + 1
        THEN RAISE EXCEPTION 'lifecycle identity/version/correction invariant'; END IF;
        RETURN NEW; END $$""")
    op.execute(
        "CREATE TRIGGER lifecycle_projection_guard BEFORE UPDATE ON orchestration.issue_lifecycles "
        "FOR EACH ROW EXECUTE FUNCTION orchestration.guard_lifecycle_projection()"
    )


def downgrade() -> None:
    op.execute(
        """DO $$ BEGIN IF EXISTS (SELECT 1 FROM orchestration.issue_lifecycles)
        OR EXISTS (SELECT 1 FROM orchestration.lifecycle_events)
        THEN RAISE EXCEPTION 'lifecycle history must be preserved'; END IF; END $$"""
    )
    op.drop_table("lifecycle_events", schema="orchestration")
    op.drop_table("issue_lifecycles", schema="orchestration")
    op.execute("DROP FUNCTION orchestration.guard_lifecycle_projection()")
