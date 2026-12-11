"""Join validated scheduler and scoped integration histories without rewriting either."""

revision: str = "0015_scheduler_integrations"
down_revision: tuple[str, str] = ("0009", "0059_control_events")
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    # Both parent branches must be fully applied before the single merged head.
    pass


def downgrade() -> None:
    # Removing the merge marker preserves both parent histories and their guards.
    pass
