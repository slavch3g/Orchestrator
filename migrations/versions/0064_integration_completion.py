"""LLM-64 exact merge intent and separate verified cleanup outcomes."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0064"
down_revision = "0062"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "source_integrations",
        sa.Column("operation_id", sa.Uuid(), primary_key=True),
        sa.Column("lifecycle_id", sa.Uuid(), nullable=False),
        sa.Column("lifecycle_version", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(160), nullable=False),
        sa.Column("target", sa.String(160), nullable=False),
        sa.Column("phase", sa.String(16), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.UniqueConstraint("lifecycle_id", "lifecycle_version"),
        schema="orchestration",
    )
    for column in ("source", "target"):
        op.create_index(
            "uq_source_integration_active_" + column,
            "source_integrations",
            [column],
            unique=True,
            schema="orchestration",
            postgresql_where=sa.text("phase <> 'done'"),
        )
    op.create_table(
        "source_integration_events",
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column(
            "operation_id",
            sa.Uuid(),
            sa.ForeignKey("orchestration.source_integrations.operation_id"),
            nullable=False,
        ),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.UniqueConstraint("operation_id", "version"),
        schema="orchestration",
    )
    for table in ("source_integrations", "source_integration_events"):
        for action, name, level in (
            ("DELETE", "no_history_delete", "ROW"),
            ("TRUNCATE", "no_history_truncate", "STATEMENT"),
        ):
            op.execute(
                f"CREATE TRIGGER {name} BEFORE {action} ON orchestration.{table} "
                f"FOR EACH {level} EXECUTE FUNCTION "
                "orchestration.reject_authorization_history_change()"
            )
    op.execute(
        "CREATE TRIGGER no_history_update BEFORE UPDATE ON orchestration.source_integration_events "
        "FOR EACH ROW EXECUTE FUNCTION orchestration.reject_authorization_history_change()"
    )
    op.execute("""CREATE FUNCTION orchestration.guard_source_integration()
        RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NEW.operation_id<>OLD.operation_id OR NEW.lifecycle_id<>OLD.lifecycle_id
          OR NEW.lifecycle_version<>OLD.lifecycle_version
          OR NEW.source<>OLD.source OR NEW.target<>OLD.target
          OR NEW.version<>OLD.version+1 OR OLD.phase='done'
          OR NEW.payload->'plan' IS DISTINCT FROM OLD.payload->'plan'
          OR (OLD.payload->'source_generation' <> 'null'::jsonb AND
              NEW.payload->'source_generation' IS DISTINCT FROM OLD.payload->'source_generation')
          OR (OLD.payload->'merge' <> 'null'::jsonb AND
              NEW.payload->'merge' IS DISTINCT FROM OLD.payload->'merge')
          OR ((OLD.payload->>'merge_requested')::boolean AND
              (NEW.payload->>'merge_requested')::boolean IS NOT TRUE)
        THEN RAISE EXCEPTION 'immutable integration identity/version';
        END IF; RETURN NEW; END $$""")
    op.execute(
        "CREATE TRIGGER integration_guard BEFORE UPDATE ON orchestration.source_integrations "
        "FOR EACH ROW EXECUTE FUNCTION orchestration.guard_source_integration()"
    )


def downgrade() -> None:
    op.execute("""DO $$ BEGIN IF EXISTS (SELECT 1 FROM orchestration.source_integrations)
        THEN RAISE EXCEPTION 'integration history must be preserved'; END IF; END $$""")
    op.drop_table("source_integration_events", schema="orchestration")
    op.drop_table("source_integrations", schema="orchestration")
    op.execute("DROP FUNCTION orchestration.guard_source_integration()")
