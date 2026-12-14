"""Run migrations explicitly using settings, without logging connection URLs."""

from alembic import context

from orchestrator.persistence import (  # noqa: F401
    authorization_tables,
    batch_tables,
    completion_tables,  # noqa: F401
    control_events,
    credit_tables,
    lifecycle_tables,
    queue_tables,
    scheduler_tables,
    sync_checkpoints,
)
from orchestrator.persistence.database import create_database_engine
from orchestrator.persistence.quota_tables import metadata
from orchestrator.settings import DatabaseSettings

target_metadata = metadata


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
