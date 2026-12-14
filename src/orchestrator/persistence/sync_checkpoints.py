"""Internal durable sync intents; never an agent tool or authorization store."""

from sqlalchemy import BigInteger, CheckConstraint, Column, Engine, Table, Text, select, update
from sqlalchemy.dialects.postgresql import JSONB, UUID, insert

from orchestrator.application.linear_sync import (
    SyncConflict,
    canonical_projection,
    validate_history,
)
from orchestrator.domain.intake import ORCHESTRATOR_PROJECT, IssueIdentity
from orchestrator.domain.linear_sync import IssueProjection, SyncCheckpoint
from orchestrator.persistence.base import Base

sync_checkpoints = Table(
    "linear_sync_checkpoints",
    Base.metadata,
    Column("issue_id", UUID(as_uuid=True), primary_key=True),
    Column("identifier", Text, nullable=False, unique=True),
    Column("project_id", UUID(as_uuid=True), nullable=False),
    Column("generation", BigInteger, nullable=False),
    Column("state", JSONB, nullable=False),
    CheckConstraint("generation > 0", name="positive_generation"),
    CheckConstraint(f"project_id = '{ORCHESTRATOR_PROJECT}'::uuid", name="orchestrator_only"),
    schema="audit",
)


def prepare_checkpoint(
    identity: IssueIdentity,
    projection: IssueProjection,
    initial_digest: str,
    old: SyncCheckpoint | None,
    *,
    recovery: bool = False,
    expected_issue_version: str | None = None,
) -> SyncCheckpoint:
    projection = canonical_projection(projection)
    if old is not None:
        if old.identity != identity:
            raise SyncConflict("checkpoint identity mismatch")
        validate_history(old.projection, projection)
        if old.projection == projection:
            return old
        if not old.confirmed and not recovery:
            raise SyncConflict("pending sync intent requires recovery before advancing")
    return SyncCheckpoint(
        identity=identity,
        generation=old.generation + 1 if old else 1,
        projection=projection,
        previous_projection=(old.projection if old.confirmed else old.previous_projection)
        if old
        else None,
        initial_description_sha256=old.initial_description_sha256 if old else initial_digest,
        expected_issue_version=expected_issue_version,
        confirmed=False,
    )


class PostgresSyncCheckpointStore:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def read(self, identity: IssueIdentity) -> SyncCheckpoint | None:
        with self._engine.connect() as connection:
            state = connection.scalar(
                select(sync_checkpoints.c.state).where(
                    sync_checkpoints.c.issue_id == identity.id,
                    sync_checkpoints.c.identifier == identity.identifier,
                    sync_checkpoints.c.project_id == ORCHESTRATOR_PROJECT,
                )
            )
        result = SyncCheckpoint.model_validate(state) if state is not None else None
        if result is not None and result.identity != identity:
            raise SyncConflict("persisted checkpoint identity mismatch")
        return result

    def prepare(
        self,
        identity: IssueIdentity,
        projection: IssueProjection,
        initial_digest: str,
        expected: SyncCheckpoint | None,
        *,
        recovery: bool = False,
        expected_issue_version: str | None = None,
    ) -> SyncCheckpoint:
        with self._engine.begin() as connection:
            state = connection.scalar(
                select(sync_checkpoints.c.state)
                .where(
                    sync_checkpoints.c.issue_id == identity.id,
                )
                .with_for_update()
            )
            old = SyncCheckpoint.model_validate(state) if state is not None else None
            if old != expected:
                raise SyncConflict("concurrent checkpoint change")
            result = prepare_checkpoint(
                identity,
                projection,
                initial_digest,
                old,
                recovery=recovery,
                expected_issue_version=expected_issue_version,
            )
            if old is None:
                inserted = connection.execute(
                    insert(sync_checkpoints)
                    .values(
                        issue_id=identity.id,
                        identifier=identity.identifier,
                        project_id=ORCHESTRATOR_PROJECT,
                        generation=result.generation,
                        state=result.model_dump(mode="json"),
                    )
                    .on_conflict_do_nothing()
                    .returning(sync_checkpoints.c.issue_id)
                )
                if inserted.scalar_one_or_none() != identity.id:
                    raise SyncConflict("concurrent checkpoint initialization")
            elif result != old:
                connection.execute(
                    update(sync_checkpoints)
                    .where(
                        sync_checkpoints.c.issue_id == identity.id,
                    )
                    .values(generation=result.generation, state=result.model_dump(mode="json"))
                )
            return result

    def confirm(self, expected: SyncCheckpoint) -> SyncCheckpoint:
        if expected.confirmed:
            return expected
        confirmed = expected.model_copy(
            update={"generation": expected.generation + 1, "confirmed": True}
        )
        with self._engine.begin() as connection:
            changed = connection.execute(
                update(sync_checkpoints)
                .where(
                    sync_checkpoints.c.issue_id == expected.identity.id,
                    sync_checkpoints.c.generation == expected.generation,
                    sync_checkpoints.c.state == expected.model_dump(mode="json"),
                )
                .values(generation=confirmed.generation, state=confirmed.model_dump(mode="json"))
                .returning(sync_checkpoints.c.generation)
            )
            if changed.scalar_one_or_none() != confirmed.generation:
                raise SyncConflict("concurrent checkpoint confirmation")
        return confirmed
