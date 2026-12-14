"""Both approved migration histories converge without rewriting or erasing data."""

from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import delete, inspect, text

from orchestrator.application.control import ControlService
from orchestrator.domain.control import ControlCommand
from orchestrator.persistence.control_events import PostgresControlStore
from orchestrator.persistence.database import create_database_engine
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.queue_tables import jobs
from orchestrator.settings import DatabaseSettings
from tests.db_safety import IntegrationSettings, require_test_database
from tests.integration.test_job_queue import spec
from tests.unit.test_control_plane import BATCH, NOW, Context, draft


@pytest.mark.parametrize(
    "starting_revision",
    [
        "0009",
        "0059_control_events",
        "0064_fence",
        "0015_scheduler_integrations",
    ],
)
def test_upgrade_from_each_branch_preserves_existing_data_and_merges_heads(
    monkeypatch: pytest.MonkeyPatch,
    starting_revision: str,
) -> None:
    url = require_test_database(IntegrationSettings().test_database_url.get_secret_value())
    monkeypatch.setenv("ORCHESTRATOR_DATABASE_URL", url)
    config = Config(str(Path(__file__).parents[2] / "alembic.ini"))
    engine = create_database_engine(DatabaseSettings(database_url=SecretStr(url), _env_file=None))
    job_id = None
    try:
        command.downgrade(config, "base")  # Existing history guards refuse nonempty audit data.
        command.upgrade(config, starting_revision)
        context = Context()
        original = None
        if starting_revision != "0059_control_events":
            record = PostgresJobQueue(engine).enqueue(spec())
            job_id = record.job_id
        else:
            service = ControlService(
                PostgresControlStore(engine), context.auth, context.safety, lambda: NOW
            )
            original = service.execute(
                context.owner,
                ControlCommand(
                    request_id=uuid4(),
                    action="plan",
                    expected_version=0,
                    draft=draft(),
                ),
            ).snapshot
        command.upgrade(config, "head")
        command.check(config)
        with engine.connect() as connection:
            assert (
                connection.scalar(text("SELECT version_num FROM alembic_version"))
                == "0068_verified_quota_retry"
            )
            assert (
                connection.scalar(
                    text("SELECT active_attempt_id FROM orchestration.execution_slot")
                )
                is None
            )
        if job_id is not None:
            assert PostgresJobQueue(engine).get_job(job_id) == record
        if original is not None:
            assert PostgresControlStore(engine).read(BATCH) == original
        # An explicit parent target removes only the merge marker. Both original
        # branch heads and their data remain; relative -1 is ambiguous here.
        command.downgrade(config, starting_revision)
        with engine.connect() as connection:
            expected = {
                "0009": {"0009", "0059_control_events"},
                "0059_control_events": {"0064_fence", "0059_control_events"},
                "0064_fence": {"0064_fence", "0015_scheduler_integrations"},
                "0015_scheduler_integrations": {"0064_fence", "0015_scheduler_integrations"},
            }[starting_revision]
            assert (
                set(connection.scalars(text("SELECT version_num FROM alembic_version"))) == expected
            )
        if job_id is not None:
            assert PostgresJobQueue(engine).get_job(job_id) == record
        if original is not None:
            assert PostgresControlStore(engine).read(BATCH) == original
        command.upgrade(config, "head")
        command.check(config)
    finally:
        with engine.begin() as connection:
            assert connection.scalar(text("SELECT current_database()")) == "orchestrator_test"
            if "control_events" in inspect(connection).get_table_names(schema="audit"):
                connection.execute(
                    text("ALTER TABLE audit.control_events DISABLE TRIGGER preserve_control_events")
                )
                connection.execute(text("TRUNCATE audit.control_events"))
                connection.execute(
                    text("ALTER TABLE audit.control_events ENABLE TRIGGER preserve_control_events")
                )
            if job_id is not None:
                connection.execute(delete(jobs).where(jobs.c.job_id == job_id))
        engine.dispose()
