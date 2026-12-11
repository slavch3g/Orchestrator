"""LLM-45 versioned authorization and exceptional approvals

Revision ID: 0004
Revises: 0003
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "authorization_batches",
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("current_revision", sa.Integer(), nullable=False),
        sa.CheckConstraint("current_revision >= 0", name=op.f("ck_authorization_batches_revision")),
        sa.PrimaryKeyConstraint("batch_id", name=op.f("pk_authorization_batches")),
        schema="orchestration",
    )
    op.create_table(
        "approved_manifests",
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("manifest_hash", sa.String(length=64), nullable=False),
        sa.Column("approval_id", sa.Uuid(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "manifest_hash ~ '^[0-9a-f]{64}$'", name=op.f("ck_approved_manifests_digest")
        ),
        sa.CheckConstraint("revision > 0", name=op.f("ck_approved_manifests_revision")),
        sa.ForeignKeyConstraint(
            ["batch_id"],
            ["orchestration.authorization_batches.batch_id"],
            name=op.f("fk_approved_manifests_batch_id_authorization_batches"),
        ),
        sa.PrimaryKeyConstraint("batch_id", "revision", name=op.f("pk_approved_manifests")),
        sa.UniqueConstraint("approval_id", name=op.f("uq_approved_manifests_approval_id")),
        schema="orchestration",
    )
    op.create_table(
        "exceptional_approvals",
        sa.Column("approval_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_id", sa.Uuid(), nullable=False),
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["batch_id", "revision"],
            [
                "orchestration.approved_manifests.batch_id",
                "orchestration.approved_manifests.revision",
            ],
            name=op.f("fk_exceptional_approvals_batch_id_approved_manifests"),
        ),
        sa.PrimaryKeyConstraint("approval_id", name=op.f("pk_exceptional_approvals")),
        sa.UniqueConstraint("attempt_id", name=op.f("uq_exceptional_approvals_attempt_id")),
        schema="orchestration",
    )

    op.create_table(
        "authorized_attempts",
        sa.Column("attempt_id", sa.Uuid(), primary_key=True),
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("issue_id", sa.String(32), nullable=False),
        sa.Column("role", sa.String(3), nullable=False),
        sa.Column("authorized_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["attempt_id"], ["orchestration.attempts.attempt_id"]),
        sa.ForeignKeyConstraint(
            ["batch_id", "revision"],
            [
                "orchestration.approved_manifests.batch_id",
                "orchestration.approved_manifests.revision",
            ],
        ),
        schema="orchestration",
    )
    # Approval content and revocation are monotonic even for accidental direct
    # SQL writers. Database administrators still remain a trusted boundary.
    op.execute("""
        CREATE FUNCTION orchestration.guard_approval_update() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            IF (to_jsonb(NEW) - 'revoked_at') IS DISTINCT FROM
               (to_jsonb(OLD) - 'revoked_at') OR
               (OLD.revoked_at IS NOT NULL AND
                NEW.revoked_at IS DISTINCT FROM OLD.revoked_at) THEN
                RAISE EXCEPTION 'approved content is immutable; revocation cannot be undone';
            END IF;
            RETURN NEW;
        END $$
    """)
    for table in ("approved_manifests", "exceptional_approvals"):
        op.execute(f"""
            CREATE TRIGGER immutable_approval BEFORE UPDATE ON orchestration.{table}
            FOR EACH ROW EXECUTE FUNCTION orchestration.guard_approval_update()
        """)
    op.execute("""
        CREATE FUNCTION orchestration.guard_batch_revision() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            IF NEW.batch_id IS DISTINCT FROM OLD.batch_id OR
               NEW.current_revision != OLD.current_revision + 1 THEN
                RAISE EXCEPTION 'batch revision must advance exactly once';
            END IF;
            RETURN NEW;
        END $$
    """)
    op.execute("""
        CREATE TRIGGER monotonic_revision BEFORE UPDATE ON orchestration.authorization_batches
        FOR EACH ROW EXECUTE FUNCTION orchestration.guard_batch_revision()
    """)


def downgrade() -> None:
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM orchestration.approved_manifests) THEN
                RAISE EXCEPTION 'authorization downgrade requires empty approval history';
            END IF;
        END $$
    """)
    op.drop_table("authorized_attempts", schema="orchestration")
    op.drop_table("exceptional_approvals", schema="orchestration")
    op.drop_table("approved_manifests", schema="orchestration")
    op.drop_table("authorization_batches", schema="orchestration")
    op.execute("DROP FUNCTION IF EXISTS orchestration.guard_approval_update()")
    op.execute("DROP FUNCTION IF EXISTS orchestration.guard_batch_revision()")
