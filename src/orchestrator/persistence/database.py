"""Create engines explicitly; never migrate or connect on import."""

from sqlalchemy import Engine, create_engine

from orchestrator.settings import DatabaseSettings


def create_database_engine(settings: DatabaseSettings) -> Engine:
    return create_engine(
        settings.database_url.get_secret_value(), pool_pre_ping=True, hide_parameters=True
    )
