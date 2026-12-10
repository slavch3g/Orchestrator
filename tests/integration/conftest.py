from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import Engine, delete, update
from sqlalchemy.dialects.postgresql import insert

from orchestrator.persistence.authorization_tables import (
    authorized_attempts,
    batches,
    exceptional_approvals,
    manifests,
)
from orchestrator.persistence.database import create_database_engine
from orchestrator.persistence.queue_tables import attempts, checkpoints, execution_slot, jobs
from orchestrator.settings import DatabaseSettings
from tests.db_safety import IntegrationSettings, require_test_database


@pytest.fixture
def queue_engine(monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    url = require_test_database(IntegrationSettings().test_database_url.get_secret_value())
    monkeypatch.setenv("ORCHESTRATOR_DATABASE_URL", url)
    command.upgrade(Config(str(Path(__file__).parents[2] / "alembic.ini")), "head")
    engine = create_database_engine(DatabaseSettings(database_url=SecretStr(url), _env_file=None))

    def clear() -> None:
        with engine.begin() as connection:
            connection.execute(update(execution_slot).values(active_attempt_id=None))
            connection.execute(delete(authorized_attempts))
            connection.execute(delete(checkpoints))
            connection.execute(delete(attempts))
            connection.execute(delete(jobs))
            connection.execute(delete(exceptional_approvals))
            connection.execute(delete(manifests))
            connection.execute(delete(batches))
            connection.execute(insert(execution_slot).values(slot_id=1).on_conflict_do_nothing())

    try:
        clear()
        yield engine
    finally:
        clear()
        engine.dispose()
