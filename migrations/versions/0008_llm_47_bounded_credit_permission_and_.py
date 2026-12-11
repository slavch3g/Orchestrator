"""LLM-47 bounded credit permission and immutable usage ledger

Revision ID: 0008
Revises: 0007
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0008"
down_revision: str | None = "0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "credit_accounts",
        sa.Column("account_ref", sa.String(length=80), nullable=False),
        sa.Column("provider", sa.String(length=16), nullable=False),
        sa.Column("unit", sa.String(length=32), nullable=False),
        sa.Column("version", sa.BigInteger(), server_default="0", nullable=False),
        sa.Column("blocked", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("latest_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("refresh_after", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "provider = 'codex' AND version >= 0", name=op.f("ck_credit_accounts_provider_version")
        ),
        sa.PrimaryKeyConstraint("account_ref", name=op.f("pk_credit_accounts")),
        schema="orchestration",
    )
    op.create_table(
        "credit_batches",
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("account_ref", sa.String(length=80), nullable=False),
        sa.Column("current_revision", sa.Integer(), nullable=False),
        sa.CheckConstraint("current_revision >= 0", name=op.f("ck_credit_batches_revision")),
        sa.ForeignKeyConstraint(
            ["account_ref"],
            ["orchestration.credit_accounts.account_ref"],
            name=op.f("fk_credit_batches_account_ref_credit_accounts"),
        ),
        sa.ForeignKeyConstraint(
            ["batch_id"],
            ["orchestration.authorization_batches.batch_id"],
            name=op.f("fk_credit_batches_batch_id_authorization_batches"),
        ),
        sa.PrimaryKeyConstraint("batch_id", name=op.f("pk_credit_batches")),
        schema="orchestration",
    )
    op.create_table(
        "credit_observations",
        sa.Column("observation_id", sa.Uuid(), nullable=False),
        sa.Column("account_ref", sa.String(length=80), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.ForeignKeyConstraint(
            ["account_ref"],
            ["orchestration.credit_accounts.account_ref"],
            name=op.f("fk_credit_observations_account_ref_credit_accounts"),
        ),
        sa.PrimaryKeyConstraint("observation_id", name=op.f("pk_credit_observations")),
        sa.UniqueConstraint(
            "account_ref", "observed_at", name=op.f("uq_credit_observations_account_ref")
        ),
        schema="orchestration",
    )
    op.create_table(
        "credit_permissions",
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("authorization_id", sa.Uuid(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("revision > 0", name=op.f("ck_credit_permissions_revision")),
        sa.ForeignKeyConstraint(
            ["batch_id"],
            ["orchestration.credit_batches.batch_id"],
            name=op.f("fk_credit_permissions_batch_id_credit_batches"),
        ),
        sa.PrimaryKeyConstraint("batch_id", "revision", name=op.f("pk_credit_permissions")),
        sa.UniqueConstraint(
            "authorization_id", name=op.f("uq_credit_permissions_authorization_id")
        ),
        schema="orchestration",
    )
    op.create_table(
        "credit_reservations",
        sa.Column("reservation_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_id", sa.Uuid(), nullable=False),
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("authorization_revision", sa.Integer(), nullable=False),
        sa.Column("account_ref", sa.String(length=80), nullable=False),
        sa.Column("upper_bound_units", sa.BigInteger(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "upper_bound_units > 0", name=op.f("ck_credit_reservations_positive_bound")
        ),
        sa.ForeignKeyConstraint(
            ["account_ref"],
            ["orchestration.credit_accounts.account_ref"],
            name=op.f("fk_credit_reservations_account_ref_credit_accounts"),
        ),
        sa.ForeignKeyConstraint(
            ["batch_id", "authorization_revision"],
            [
                "orchestration.credit_permissions.batch_id",
                "orchestration.credit_permissions.revision",
            ],
            name=op.f("fk_credit_reservations_batch_id_credit_permissions"),
        ),
        sa.PrimaryKeyConstraint("reservation_id", name=op.f("pk_credit_reservations")),
        sa.UniqueConstraint("attempt_id", name=op.f("uq_credit_reservations_attempt_id")),
        schema="orchestration",
    )
    op.create_table(
        "credit_settlements",
        sa.Column("settlement_id", sa.Uuid(), nullable=False),
        sa.Column("reservation_id", sa.Uuid(), nullable=False),
        sa.Column("actual_units", sa.BigInteger(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("state", sa.String(length=12), nullable=False),
        sa.CheckConstraint(
            "state IN ('settled','overrun')", name=op.f("ck_credit_settlements_state")
        ),
        sa.CheckConstraint(
            "actual_units >= 0", name=op.f("ck_credit_settlements_nonnegative_usage")
        ),
        sa.ForeignKeyConstraint(
            ["reservation_id"],
            ["orchestration.credit_reservations.reservation_id"],
            name=op.f("fk_credit_settlements_reservation_id_credit_reservations"),
        ),
        sa.PrimaryKeyConstraint("settlement_id", name=op.f("pk_credit_settlements")),
        sa.UniqueConstraint("reservation_id", name=op.f("uq_credit_settlements_reservation_id")),
        schema="orchestration",
    )

    # Normal runtime DML cannot erase or rewrite financial history.
    op.execute("""
        CREATE FUNCTION orchestration.reject_credit_history_change() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            RAISE EXCEPTION 'credit history is append-only';
        END $$
    """)
    for table in (
        "credit_accounts",
        "credit_batches",
        "credit_permissions",
        "credit_observations",
        "credit_reservations",
        "credit_settlements",
    ):
        for event, name, level in (
            ("DELETE", "no_history_delete", "ROW"),
            ("TRUNCATE", "no_credit_truncate", "STATEMENT"),
        ):
            op.execute(f"""CREATE TRIGGER {name} BEFORE {event} ON orchestration.{table}
                FOR EACH {level} EXECUTE FUNCTION orchestration.reject_credit_history_change()""")
    for table in ("credit_observations", "credit_reservations", "credit_settlements"):
        op.execute(f"""CREATE TRIGGER immutable_credit_history BEFORE UPDATE
            ON orchestration.{table} FOR EACH ROW
            EXECUTE FUNCTION orchestration.reject_credit_history_change()""")
    op.execute("""CREATE TRIGGER immutable_credit_permission BEFORE UPDATE
        ON orchestration.credit_permissions FOR EACH ROW
        EXECUTE FUNCTION orchestration.guard_approval_update()""")
    op.execute("""
        CREATE FUNCTION orchestration.guard_credit_roots() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            IF TG_TABLE_NAME = 'credit_accounts' THEN
                IF NEW.account_ref IS DISTINCT FROM OLD.account_ref OR
                   NEW.provider IS DISTINCT FROM OLD.provider OR
                   NEW.unit IS DISTINCT FROM OLD.unit OR
                   NEW.version != OLD.version + 1 OR (OLD.blocked AND NOT NEW.blocked) OR
                   (OLD.latest_payload IS NOT NULL AND NEW.latest_payload IS NULL) OR
                   (NEW.latest_payload->>'observed_at')::timestamptz <
                       (OLD.latest_payload->>'observed_at')::timestamptz THEN
                    RAISE EXCEPTION 'credit account state cannot regress';
                END IF;
            ELSE
                IF NEW.batch_id IS DISTINCT FROM OLD.batch_id OR
                   NEW.account_ref IS DISTINCT FROM OLD.account_ref OR
                   NEW.current_revision != OLD.current_revision + 1 THEN
                    RAISE EXCEPTION 'credit revision/account cannot reset';
                END IF;
            END IF;
            RETURN NEW;
        END $$
    """)
    for table in ("credit_accounts", "credit_batches"):
        op.execute(f"""CREATE TRIGGER monotonic_credit_root BEFORE UPDATE ON orchestration.{table}
            FOR EACH ROW EXECUTE FUNCTION orchestration.guard_credit_roots()""")


def downgrade() -> None:
    op.execute("""DO $$ BEGIN
        IF EXISTS(SELECT 1 FROM orchestration.credit_accounts) OR
           EXISTS(SELECT 1 FROM orchestration.credit_batches) THEN
            RAISE EXCEPTION 'credit downgrade requires empty financial history';
        END IF;
    END $$""")
    op.drop_table("credit_settlements", schema="orchestration")
    op.drop_table("credit_reservations", schema="orchestration")
    op.drop_table("credit_permissions", schema="orchestration")
    op.drop_table("credit_observations", schema="orchestration")
    op.drop_table("credit_batches", schema="orchestration")
    op.drop_table("credit_accounts", schema="orchestration")
    op.execute("DROP FUNCTION orchestration.guard_credit_roots()")
    op.execute("DROP FUNCTION orchestration.reject_credit_history_change()")
