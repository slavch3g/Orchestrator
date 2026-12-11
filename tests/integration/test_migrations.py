from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import inspect, text

from orchestrator.persistence.database import create_database_engine
from orchestrator.settings import DatabaseSettings
from tests.db_safety import require_test_database


class IntegrationSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ORCHESTRATOR_", env_file=".env", extra="ignore", hide_input_in_errors=True
    )
    test_database_url: SecretStr


def test_postgresql_migration_round_trip(monkeypatch: pytest.MonkeyPatch) -> None:
    # Missing configuration is an error; no silent skip or development fallback.
    url = require_test_database(IntegrationSettings().test_database_url.get_secret_value())
    settings = DatabaseSettings(database_url=SecretStr(url), _env_file=None)
    engine = create_database_engine(settings)
    root = Path(__file__).parents[2]
    config = Config(str(root / "alembic.ini"))
    schemas = {"orchestration", "memory", "telemetry", "audit"}
    try:
        with engine.connect() as connection:
            assert connection.scalar(text("SELECT current_database()")) == "orchestrator_test"
            inspector = inspect(connection)
            assert set(inspector.get_table_names(schema="public")) <= {"alembic_version"}
            for schema in schemas & set(inspector.get_schema_names()):
                allowed = (
                    {"linear_sync_checkpoints", "control_events"} if schema == "audit" else set()
                )
                assert set(inspector.get_table_names(schema=schema)) <= allowed
            if (
                "audit" in inspector.get_schema_names()
                and "linear_sync_checkpoints" in inspector.get_table_names(schema="audit")
            ):
                assert (
                    connection.scalar(text("SELECT count(*) FROM audit.linear_sync_checkpoints"))
                    == 0
                )
        # Alembic env reads the explicit URL, not a development URL from .env.
        monkeypatch.setenv("ORCHESTRATOR_DATABASE_URL", url)
        command.upgrade(config, "head")
        command.upgrade(config, "head")
        command.check(config)
        with engine.connect() as connection:
            assert schemas <= set(inspect(connection).get_schema_names())
            assert (
                connection.scalar(text("SELECT version_num FROM alembic_version"))
                == "0059_control_events"
            )
            assert set(inspect(connection).get_table_names(schema="audit")) == {
                "control_events",
                "linear_sync_checkpoints",
            }
        command.downgrade(config, "base")
        with engine.connect() as connection:
            assert not schemas & set(inspect(connection).get_schema_names())
        command.upgrade(config, "head")
        command.check(config)
    finally:
        engine.dispose()
