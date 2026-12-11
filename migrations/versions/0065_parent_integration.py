"""Join accepted orchestration and integration heads without rewriting history."""

revision: str = "0065_parent_integration"
down_revision: tuple[str, str] = ("0064_fence", "0015_scheduler_integrations")
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    # Both immutable parent histories must already be applied.
    pass


def downgrade() -> None:
    # Removing this marker retains both accepted parent histories and data.
    pass
