"""Run migrations explicitly using settings, without logging connection URLs."""

from alembic import context

from orchestrator.persistence.control_events import control_events
from orchestrator.persistence.database import create_database_engine
from orchestrator.persistence.sync_checkpoints import sync_checkpoints
from orchestrator.settings import DatabaseSettings

assert control_events.metadata is sync_checkpoints.metadata
target_metadata = sync_checkpoints.metadata


def run_migrations() -> None:
    settings = DatabaseSettings()
    if context.is_offline_mode():
        context.configure(
            url=settings.database_url.get_secret_value(),
            target_metadata=target_metadata,
            literal_binds=True,
            include_schemas=True,
        )
        with context.begin_transaction():
            context.run_migrations()
        return

    engine = create_database_engine(settings)
    try:
        with engine.connect() as connection:
            context.configure(
                connection=connection, target_metadata=target_metadata, include_schemas=True
            )
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


run_migrations()
