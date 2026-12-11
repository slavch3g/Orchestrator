from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import delete, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.sql import Executable

from orchestrator.application.linear_sync import SyncConflict
from orchestrator.domain.intake import IssueIdentity
from orchestrator.domain.linear_sync import (
    IssueProjection,
    LinearSyncPatch,
    LinearSyncView,
    SyncGrant,
)
from orchestrator.integrations.linear_sync import LinearSyncAdapter
from orchestrator.persistence.database import create_database_engine
from orchestrator.persistence.sync_checkpoints import PostgresSyncCheckpointStore, sync_checkpoints
from orchestrator.settings import DatabaseSettings
from tests.db_safety import require_test_database
from tests.integration.test_migrations import IntegrationSettings
from tests.unit.test_linear_sync import (
    IDENTITY,
    MANIFEST,
    NOW,
    ORIGINAL,
    Client,
    Source,
    estimate,
    record,
)


def test_persisted_sync_intents_cas_restart_and_deletion_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = require_test_database(IntegrationSettings().test_database_url.get_secret_value())
    monkeypatch.setenv("ORCHESTRATOR_DATABASE_URL", url)
    config = Config(str(Path(__file__).parents[2] / "alembic.ini"))
    command.upgrade(config, "head")
    engine = create_database_engine(DatabaseSettings(database_url=SecretStr(url), _env_file=None))
    identity = IssueIdentity(id=uuid4(), identifier="LLM-550055")
    store = PostgresSyncCheckpointStore(engine)
    initial = IssueProjection(
        revision=1, stage="paused", attempts=(record(),), estimates=(estimate(),)
    )
    try:
        assert store.read(identity) is None
        pending = store.prepare(identity, initial, "a" * 64, None)
        assert not pending.confirmed
        restarted = PostgresSyncCheckpointStore(engine)
        assert restarted.read(identity) == pending
        assert restarted.prepare(identity, initial, "a" * 64, pending) == pending
        with pytest.raises(SyncConflict):
            restarted.prepare(identity, initial, "a" * 64, None)
        corrupt = initial.model_copy(
            update={"revision": 2, "estimates": (estimate(dev_minutes="999"),)}
        )
        with pytest.raises(SyncConflict):
            restarted.prepare(identity, corrupt, "a" * 64, pending)
        confirmed = restarted.confirm(pending)
        assert PostgresSyncCheckpointStore(engine).read(identity) == confirmed
        next_projection = initial.model_copy(update={"revision": 2, "stage": "dev"})
        next_pending = store.prepare(identity, next_projection, "b" * 64, confirmed)
        assert next_pending.previous_projection == initial and not next_pending.confirmed
        with pytest.raises(SyncConflict):
            store.confirm(pending)
        advanced = next_projection.model_copy(update={"revision": 3, "stage": "paused"})
        with pytest.raises(SyncConflict, match="requires recovery"):
            store.prepare(identity, advanced, "b" * 64, next_pending)
        recovered = restarted.prepare(identity, advanced, "b" * 64, next_pending, recovery=True)
        assert recovered.previous_projection == initial
        assert recovered.generation > next_pending.generation
        with pytest.raises(SyncConflict):
            store.confirm(next_pending)
        with pytest.raises(SyncConflict):
            store.prepare(identity, corrupt, "a" * 64, recovered, recovery=True)
        final = store.confirm(recovered)
        assert store.read(identity) == final
        statements: list[Executable] = [
            delete(sync_checkpoints),
            text("TRUNCATE audit.linear_sync_checkpoints"),
        ]
        for statement in statements:
            with pytest.raises(DBAPIError):
                with engine.begin() as connection:
                    connection.execute(statement)
        with pytest.raises(DBAPIError):
            command.downgrade(config, "0001")
        assert store.read(identity) == final
        # Exercise the actual adapter with durable state across a lost write
        # acknowledgement and a new store/adapter instance, not only unit mocks.
        source, client = Source(), Client()
        client.source = source
        original_apply = client.apply_if_unchanged

        def apply(expected: LinearSyncView, patch: LinearSyncPatch, grant: SyncGrant) -> bool:
            client.checkpoints.state = store.read(IDENTITY)
            return original_apply(expected, patch, grant)

        monkeypatch.setattr(client, "apply_if_unchanged", apply)
        adapter = LinearSyncAdapter(source, client, lambda: NOW, store)
        client.crash_after_write = True
        with pytest.raises(ConnectionError):
            adapter.reconcile(IDENTITY, MANIFEST)
        checkpoint = store.read(IDENTITY)
        assert checkpoint is not None and not checkpoint.confirmed
        restarted_adapter = LinearSyncAdapter(
            source, client, lambda: NOW, PostgresSyncCheckpointStore(engine)
        )
        assert not restarted_adapter.reconcile(IDENTITY, MANIFEST).changed
        checkpoint = store.read(IDENTITY)
        assert checkpoint is not None and checkpoint.confirmed and len(client.writes) == 1
        client.view = client.view.model_copy(update={"description": ORIGINAL})
        source.advance(estimates=(estimate(dev_minutes="999"),))
        with pytest.raises(SyncConflict):
            restarted_adapter.reconcile(IDENTITY, MANIFEST)
        assert store.read(IDENTITY) == checkpoint and len(client.writes) == 1
    finally:
        # Exact guarded disposable table only; transactional DDL restores guards
        # on any failure. No runtime deletion path exists.
        with engine.begin() as connection:
            assert connection.scalar(text("SELECT current_database()")) == "orchestrator_test"
            connection.execute(
                text(
                    "ALTER TABLE audit.linear_sync_checkpoints "
                    "DISABLE TRIGGER preserve_linear_sync_history"
                )
            )
            connection.execute(text("TRUNCATE audit.linear_sync_checkpoints"))
            connection.execute(
                text(
                    "ALTER TABLE audit.linear_sync_checkpoints "
                    "ENABLE TRIGGER preserve_linear_sync_history"
                )
            )
        engine.dispose()
