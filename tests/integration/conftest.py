from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import Engine, delete, text, update
from sqlalchemy.dialects.postgresql import insert

from orchestrator.persistence.authorization_tables import (
    authorized_attempts,
    batches,
    exceptional_approvals,
    manifests,
)
from orchestrator.persistence.batch_tables import batch_attempts, batch_events, batch_runs
from orchestrator.persistence.completion_tables import integration_events, integrations
from orchestrator.persistence.credit_tables import (
    credit_accounts,
    credit_batches,
    credit_observations,
    credit_permissions,
    credit_reservations,
    credit_settlements,
)
from orchestrator.persistence.database import create_database_engine
from orchestrator.persistence.lifecycle_tables import (
    lifecycle_events,
    lifecycles,
    preparation_events,
    preparation_intents,
)
from orchestrator.persistence.queue_tables import attempts, checkpoints, execution_slot, jobs
from orchestrator.persistence.quota_tables import quota_states, subscription_quota_state
from orchestrator.persistence.scheduler_tables import scheduler_events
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
            # Trusted disposable-test owner only. DDL bypass is deliberately
            # absent from runtime code/GUCs; actual DB identity is checked again.
            assert connection.scalar(text("SELECT current_database()")) == "orchestrator_test"
            credit_history = (
                integration_events,
                integrations,
                credit_settlements,
                credit_reservations,
                credit_observations,
                credit_permissions,
                credit_batches,
                credit_accounts,
            )
            history = (
                batch_attempts,
                batch_events,
                batch_runs,
                integration_events,
                integrations,
                preparation_events,
                preparation_intents,
                lifecycle_events,
                lifecycles,
                scheduler_events,
                *credit_history,
                subscription_quota_state,
                quota_states,
                authorized_attempts,
                exceptional_approvals,
                manifests,
                batches,
            )
            for table in history:
                connection.execute(
                    text(
                        f"ALTER TABLE orchestration.{table.name} DISABLE TRIGGER no_history_delete"
                    )
                )
            # PostgreSQL DDL is transactional: any failure rolls back the trigger
            # changes too, so no disabled protection can leak from failed cleanup.
            connection.execute(update(execution_slot).values(active_attempt_id=None))
            connection.execute(delete(batch_attempts))
            connection.execute(delete(batch_events))
            connection.execute(delete(batch_runs))
            connection.execute(delete(integration_events))
            connection.execute(delete(integrations))
            connection.execute(delete(preparation_events))
            connection.execute(delete(preparation_intents))
            connection.execute(delete(lifecycle_events))
            connection.execute(delete(lifecycles))
            connection.execute(delete(scheduler_events))
            for table in credit_history:
                connection.execute(delete(table))
            connection.execute(delete(subscription_quota_state))
            connection.execute(
                insert(subscription_quota_state).values(subscription_id=1, version=0)
            )
            connection.execute(delete(quota_states))
            connection.execute(delete(authorized_attempts))
            connection.execute(delete(checkpoints))
            connection.execute(delete(attempts))
            connection.execute(delete(jobs))
            connection.execute(delete(exceptional_approvals))
            connection.execute(delete(manifests))
            connection.execute(delete(batches))
            connection.execute(insert(execution_slot).values(slot_id=1).on_conflict_do_nothing())
            for table in history:
                connection.execute(
                    text(f"ALTER TABLE orchestration.{table.name} ENABLE TRIGGER no_history_delete")
                )

    try:
        clear()
        yield engine
    finally:
        clear()
        engine.dispose()
