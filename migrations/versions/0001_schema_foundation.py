"""Create logical schemas only; runtime tables and guards belong to later issues."""

from alembic import op
from sqlalchemy.schema import CreateSchema, DropSchema

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | None = None
depends_on: str | None = None

SCHEMAS = ("orchestration", "memory", "telemetry", "audit")


def upgrade() -> None:
    for schema in SCHEMAS:
        op.execute(CreateSchema(schema))


def downgrade() -> None:
    for schema in reversed(SCHEMAS):
        # No CASCADE: refuse to erase any future runtime data.
        op.execute(DropSchema(schema))
