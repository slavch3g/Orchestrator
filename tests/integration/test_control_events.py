from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import delete, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.sql import Executable

from orchestrator.application.control import ControlDenied, ControlService, ReplayDenied
from orchestrator.domain.control import ControlCommand
from orchestrator.persistence.control_events import PostgresControlStore, control_events
from orchestrator.persistence.database import create_database_engine
from orchestrator.settings import DatabaseSettings
from tests.db_safety import require_test_database
from tests.integration.test_migrations import IntegrationSettings
from tests.unit.test_control_plane import BATCH, NOW, Context, draft


def test_durable_control_audit_replay_restart_concurrency_and_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = require_test_database(IntegrationSettings().test_database_url.get_secret_value())
    monkeypatch.setenv("ORCHESTRATOR_DATABASE_URL", url)
    config = Config(str(Path(__file__).parents[2] / "alembic.ini"))
    command.upgrade(config, "head")
    engine = create_database_engine(DatabaseSettings(database_url=SecretStr(url), _env_file=None))
    c = Context()
    store = PostgresControlStore(engine)
    service = ControlService(store, c.auth, c.safety, lambda: NOW)
    plan = ControlCommand(request_id=uuid4(), action="plan", expected_version=0, draft=draft())
    try:
        first = service.execute(c.owner, plan)
        assert first.snapshot.state == "planned"
        restart = ControlService(PostgresControlStore(engine), c.auth, c.safety, lambda: NOW)
        with pytest.raises(ReplayDenied):
            restart.execute(c.owner, plan)
        # Same request ID cannot mutate even a different aggregate.
        elsewhere = plan.model_copy(
            update={"draft": draft().model_copy(update={"batch_id": uuid4()})}
        )
        with pytest.raises(ReplayDenied):
            restart.execute(c.owner, elsewhere)
        assert store.read(elsewhere.batch_id()) is None

        def authorize(_: int) -> str:
            request = ControlCommand(
                request_id=uuid4(),
                action="authorize",
                expected_version=1,
                manifest=draft().reference(),
            )
            try:
                return restart.execute(c.owner, request).snapshot.state
            except ControlDenied:
                return "denied"

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(authorize, [1, 2]))
        assert sorted(results) == ["authorized", "denied"]
        assert len(store.evidence(BATCH)) == 2
        cancel = ControlCommand(
            request_id=uuid4(), action="cancel", expected_version=2, manifest=draft().reference()
        )
        # A worker observation must not invalidate an already-read cancel version.
        observed = ControlCommand(
            request_id=uuid4(),
            action="worker_connect",
            expected_version=1,
            manifest=draft().reference(),
            worker_id=c.worker.worker_id,
        )
        restart.execute(c.worker, observed)
        assert store.read(BATCH) is not None and store.read(BATCH).version == 2  # type: ignore[union-attr]
        restart.execute(c.owner, cancel)
        poll = ControlCommand(
            request_id=uuid4(),
            action="worker_connect",
            expected_version=1,
            manifest=draft().reference(),
            worker_id=c.worker.worker_id,
        )
        result = restart.execute(c.worker, poll)
        assert result.stop_required and result.snapshot.state == "cancelled"
        assert len(store.evidence(BATCH)) == 5 and not result.execution_allowed
        assert PostgresControlStore(engine).read(BATCH) == result.snapshot
        statements: list[Executable] = [
            delete(control_events),
            update(control_events).values(version=99),
            text("TRUNCATE audit.control_events"),
        ]
        for statement in statements:
            with pytest.raises(DBAPIError):
                with engine.begin() as connection:
                    connection.execute(statement)
        with pytest.raises(DBAPIError):
            command.downgrade(config, "0055_sync_checkpoints")
        assert len(store.evidence(BATCH)) == 5
    finally:
        with engine.begin() as connection:
            assert connection.scalar(text("SELECT current_database()")) == "orchestrator_test"
            connection.execute(
                text("ALTER TABLE audit.control_events DISABLE TRIGGER preserve_control_events")
            )
            connection.execute(text("TRUNCATE audit.control_events"))
            connection.execute(
                text("ALTER TABLE audit.control_events ENABLE TRIGGER preserve_control_events")
            )
        engine.dispose()
