from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import inspect, text

from orchestrator.persistence.database import create_database_engine
from orchestrator.settings import DatabaseSettings
from tests.db_safety import IntegrationSettings, require_test_database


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
                    {
                        "supervisor_batches",
                        "supervisor_batch_events",
                        "supervisor_batch_attempts",
                        "scheduler_events",
                        "source_integrations",
                        "source_integration_events",
                        "issue_lifecycles",
                        "lifecycle_events",
                        "lifecycle_preparations",
                        "lifecycle_preparation_events",
                        "jobs",
                        "attempts",
                        "execution_slot",
                        "attempt_checkpoints",
                        "authorization_batches",
                        "quota_states",
                        "credit_accounts",
                        "credit_batches",
                        "credit_permissions",
                        "credit_observations",
                        "credit_reservations",
                        "credit_settlements",
                        "subscription_quota_state",
                        "authorized_attempts",
                        "approved_manifests",
                        "exceptional_approvals",
                    }
                    if schema == "orchestration"
                    else (
                        {"linear_sync_checkpoints", "control_events"}
                        if schema == "audit"
                        else set()
                    )
                )
                assert set(inspector.get_table_names(schema=schema)) <= allowed
        # Alembic env reads the explicit URL, not a development URL from .env.
        monkeypatch.setenv("ORCHESTRATOR_DATABASE_URL", url)
        command.upgrade(config, "head")
        command.upgrade(config, "head")
        command.check(config)
        with engine.connect() as connection:
            assert schemas <= set(inspect(connection).get_schema_names())
            assert (
                connection.scalar(text("SELECT version_num FROM alembic_version"))
                == "0068_verified_quota_retry"
            )
            assert set(inspect(connection).get_table_names(schema="audit")) == {
                "linear_sync_checkpoints",
                "control_events",
            }
            assert connection.execute(
                text("SELECT slot_id, active_attempt_id FROM orchestration.execution_slot")
            ).one() == (1, None)
        command.downgrade(config, "base")
        with engine.connect() as connection:
            assert not schemas & set(inspect(connection).get_schema_names())
        command.upgrade(config, "head")
        command.check(config)
    finally:
        engine.dispose()
