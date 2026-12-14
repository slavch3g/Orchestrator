"""Preserve resolved quota-paused preparations across a same-version retry."""

from alembic import op

revision = "0068_verified_quota_retry"
down_revision = "0066_supervisor_batches"
branch_labels = None
depends_on = None

TABLE = "lifecycle_preparations"
SCHEMA = "orchestration"
COLUMNS = ["batch_id", "issue_id", "lifecycle_version"]
CONSTRAINT = "uq_lifecycle_preparations_batch_id"
INDEX = "ix_lifecycle_preparation_version"


def upgrade() -> None:
    # The existing partial unique index still permits only one active intent per issue.
    op.drop_constraint(CONSTRAINT, TABLE, schema=SCHEMA, type_="unique")
    op.create_index(INDEX, TABLE, COLUMNS, schema=SCHEMA)


def downgrade() -> None:
    # Restoring the old constraint refuses downgrade if retry history exists.
    op.create_unique_constraint(CONSTRAINT, TABLE, COLUMNS, schema=SCHEMA)
    op.drop_index(INDEX, table_name=TABLE, schema=SCHEMA)
