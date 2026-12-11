"""Durable intent/replay barrier. Stored observations never authorize a turn."""

from uuid import UUID

from sqlalchemy import Engine, select
from sqlalchemy.dialects.postgresql import insert

from orchestrator.domain.jobs import AttemptRecord, IdempotencyConflict, LeaseRejected
from orchestrator.domain.scheduler import SchedulerEvent
from orchestrator.persistence.queue_tables import attempts, execution_slot
from orchestrator.persistence.scheduler_tables import scheduler_events
from orchestrator.persistence.transactions import queue_transaction


class PostgresSchedulerJournal:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def dispatch_event(self, attempt_id: UUID) -> SchedulerEvent | None:
        with queue_transaction(self._engine) as c:
            data = c.scalar(
                select(scheduler_events.c.payload).where(
                    scheduler_events.c.attempt_id == attempt_id,
                    scheduler_events.c.operation == "dispatch",
                )
            )
            return SchedulerEvent.model_validate(data) if data is not None else None

    def record(self, event: SchedulerEvent) -> tuple[SchedulerEvent, bool]:
        event = SchedulerEvent.model_validate(event)
        with queue_transaction(self._engine) as c:
            # Same first lock as every scheduler child; serialize competing
            # dispatch intents across processes, not merely an asyncio lock.
            c.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            ).one()
            row = (
                c.execute(
                    select(attempts).where(attempts.c.attempt_id == event.identity.attempt_id)
                )
                .mappings()
                .one()
            )
            attempt = AttemptRecord.model_validate(row)
            if attempt.identity != event.identity or attempt.job_id != event.job_id:
                raise LeaseRejected("journal_identity_mismatch")
            existing = c.scalar(
                select(scheduler_events.c.payload).where(
                    (scheduler_events.c.attempt_id == attempt.attempt_id)
                    & (scheduler_events.c.operation == "dispatch")
                    if event.operation == "dispatch"
                    else scheduler_events.c.event_id == event.event_id
                )
            )
            if existing is not None:
                old = SchedulerEvent.model_validate(existing)
                if old.request_hash != event.request_hash or old.identity != event.identity:
                    raise IdempotencyConflict("scheduler_event_conflict")
                return old, False
            c.execute(
                insert(scheduler_events).values(
                    event_id=event.event_id,
                    attempt_id=attempt.attempt_id,
                    operation=event.operation,
                    payload=event.model_dump(mode="json"),
                )
            )
            return event, True

    def checkpoint_event(self, attempt_id: UUID) -> SchedulerEvent | None:
        with queue_transaction(self._engine) as c:
            data = c.scalar(
                select(scheduler_events.c.payload)
                .where(
                    scheduler_events.c.attempt_id == attempt_id,
                    scheduler_events.c.payload["checkpoint"].astext.is_not(None),
                )
                .order_by(scheduler_events.c.payload["evaluated_at"].astext.desc())
                .limit(1)
            )
            return SchedulerEvent.model_validate(data) if data is not None else None
