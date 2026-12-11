"""LLM-45 correction: append-only authorization history and attempt ledger.

Revision ID: 0005
Revises: 0004
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

HISTORY_TABLES = (
    "authorization_batches",
    "approved_manifests",
    "exceptional_approvals",
    "authorized_attempts",
)


def upgrade() -> None:
    op.execute("""
        CREATE FUNCTION orchestration.reject_authorization_history_change() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            RAISE EXCEPTION 'authorization history is append-only';
        END $$
    """)
    for table in HISTORY_TABLES:
        op.execute(f"""
            CREATE TRIGGER no_history_delete BEFORE DELETE ON orchestration.{table}
            FOR EACH ROW EXECUTE FUNCTION orchestration.reject_authorization_history_change()
        """)
        op.execute(f"""
            CREATE TRIGGER no_history_truncate BEFORE TRUNCATE ON orchestration.{table}
            FOR EACH STATEMENT EXECUTE FUNCTION orchestration.reject_authorization_history_change()
        """)
    op.execute("""
        CREATE TRIGGER no_ledger_update BEFORE UPDATE ON orchestration.authorized_attempts
        FOR EACH ROW EXECUTE FUNCTION orchestration.reject_authorization_history_change()
    """)


def downgrade() -> None:
    # Never remove protections from populated history as a rollback shortcut.
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM orchestration.authorization_batches) OR
               EXISTS (SELECT 1 FROM orchestration.approved_manifests) OR
               EXISTS (SELECT 1 FROM orchestration.exceptional_approvals) OR
               EXISTS (SELECT 1 FROM orchestration.authorized_attempts) THEN
                RAISE EXCEPTION 'authorization downgrade requires empty approval history';
            END IF;
        END $$
    """)
    op.execute("DROP TRIGGER no_ledger_update ON orchestration.authorized_attempts")
    for table in HISTORY_TABLES:
        op.execute(f"DROP TRIGGER no_history_delete ON orchestration.{table}")
        op.execute(f"DROP TRIGGER no_history_truncate ON orchestration.{table}")
    op.execute("DROP FUNCTION orchestration.reject_authorization_history_change()")
