"""Append-only control metadata and replay guard, separate from scheduler/lease state."""

from collections.abc import Callable
from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    Engine,
    Table,
    UniqueConstraint,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.exc import IntegrityError

from orchestrator.application.control import ReplayDenied
from orchestrator.domain.control import ControlCommand, ControlEvent, ControlSnapshot, Principal
from orchestrator.domain.intake import ORCHESTRATOR_PROJECT
from orchestrator.persistence.base import Base

control_events = Table(
    "control_events",
    Base.metadata,
    Column("request_id", PGUUID(as_uuid=True), primary_key=True),
    Column("batch_id", PGUUID(as_uuid=True), nullable=False),
    Column("version", BigInteger, nullable=False),
    Column("sequence", BigInteger, nullable=False),
    Column("project_id", PGUUID(as_uuid=True), nullable=False),
    Column("event", JSONB, nullable=False),
    UniqueConstraint("batch_id", "sequence", name="uq_control_events_batch_id_sequence"),
    CheckConstraint("sequence > 0", name="positive_sequence"),
    CheckConstraint("version > 0", name="positive_version"),
    CheckConstraint(f"project_id = '{ORCHESTRATOR_PROJECT}'::uuid", name="orchestrator_only"),
    schema="audit",
)


class PostgresControlStore:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def read(self, batch_id: UUID) -> ControlSnapshot | None:
        with self._engine.connect() as connection:
            value = connection.scalar(
                select(control_events.c.event)
                .where(control_events.c.batch_id == batch_id)
                .order_by(control_events.c.sequence.desc())
                .limit(1)
            )
        return ControlEvent.model_validate(value).snapshot if value is not None else None

    def evidence(self, batch_id: UUID) -> tuple[ControlEvent, ...]:
        with self._engine.connect() as connection:
            values = connection.scalars(
                select(control_events.c.event)
                .where(control_events.c.batch_id == batch_id)
                .order_by(control_events.c.sequence.desc())
                .limit(100)
            ).all()
        return tuple(ControlEvent.model_validate(v) for v in values)

    def transact(
        self,
        command: ControlCommand,
        principal: Principal,
        now: datetime,
        transition: Callable[[ControlSnapshot | None], ControlSnapshot],
    ) -> ControlSnapshot:
        try:
            with self._engine.begin() as connection:
                # Serializes missing aggregates too; collisions merely serialize
                # unrelated batches. No execution lease or scheduler slot is created.
                connection.execute(
                    text("SELECT pg_advisory_xact_lock(:key)"),
                    {"key": command.batch_id().int % (2**63)},
                )
                if (
                    connection.scalar(
                        select(control_events.c.request_id).where(
                            control_events.c.request_id == command.request_id
                        )
                    )
                    is not None
                ):
                    raise ReplayDenied("request already consumed")
                latest = connection.scalar(
                    select(control_events.c.event)
                    .where(control_events.c.batch_id == command.batch_id())
                    .order_by(control_events.c.sequence.desc())
                    .limit(1)
                )
                current = (
                    ControlEvent.model_validate(latest).snapshot if latest is not None else None
                )
                result = transition(current)
                event = ControlEvent(
                    request_id=command.request_id,
                    sequence=ControlEvent.model_validate(latest).sequence + 1
                    if latest is not None
                    else 1,
                    actor_kind=principal.kind,
                    action=command.action,
                    credential_id=principal.credential_id,
                    actor=principal.subject,
                    occurred_at=now,
                    snapshot=result,
                    worker_id=command.worker_id,
                )
                connection.execute(
                    control_events.insert().values(
                        request_id=command.request_id,
                        batch_id=command.batch_id(),
                        version=result.version,
                        sequence=event.sequence,
                        project_id=ORCHESTRATOR_PROJECT,
                        event=event.model_dump(mode="json"),
                    )
                )
                return result
        except IntegrityError:
            raise ReplayDenied("concurrent/replayed command rejected") from None
