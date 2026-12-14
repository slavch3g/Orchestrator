"""Transactional PostgreSQL queue. Claiming reserves, it never calls a provider."""

from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import Connection, Engine, func, select, update
from sqlalchemy.dialects.postgresql import insert

from orchestrator.domain.jobs import (
    AttemptRecord,
    IdempotencyConflict,
    JobClaim,
    JobRecord,
    JobSpec,
)
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.transactions import queue_transaction


class PostgresJobQueue:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def enqueue(self, spec: JobSpec) -> JobRecord:
        with self._engine.begin() as connection:
            return self.enqueue_in_transaction(connection, spec)

    @staticmethod
    def enqueue_in_transaction(
        connection: Connection, spec: JobSpec, *, reuse_available_at: bool = False
    ) -> JobRecord:
        connection.execute(
            insert(jobs)
            .values(job_id=uuid4(), state="queued", **spec.model_dump())
            .on_conflict_do_nothing(index_elements=[jobs.c.idempotency_key])
        )
        row = (
            connection.execute(select(jobs).where(jobs.c.idempotency_key == spec.idempotency_key))
            .mappings()
            .one()
        )
        record = JobRecord.model_validate(row)
        original = JobSpec.model_validate(record.model_dump(include=set(JobSpec.model_fields)))
        if reuse_available_at:
            # Immediate requests sample the clock once, on insertion. The winner's
            # scheduling is authoritative on replay. All other fields must match.
            spec = spec.model_copy(update={"available_at": original.available_at})
        if original != spec:
            raise IdempotencyConflict("enqueue_key_conflict")
        return record

    def get_job(self, job_id: UUID) -> JobRecord | None:
        with self._engine.connect() as connection:
            row = (
                connection.execute(select(jobs).where(jobs.c.job_id == job_id))
                .mappings()
                .one_or_none()
            )
            return JobRecord.model_validate(row) if row is not None else None

    def get_attempt(self, attempt_id: UUID) -> AttemptRecord | None:
        with self._engine.connect() as connection:
            return self._get_attempt(connection, attempt_id)

    @staticmethod
    def _get_attempt(connection: Connection, attempt_id: UUID) -> AttemptRecord | None:
        row = (
            connection.execute(select(attempts).where(attempts.c.attempt_id == attempt_id))
            .mappings()
            .one_or_none()
        )
        return AttemptRecord.model_validate(row) if row is not None else None

    def claim(self, worker_id: str, attempt_id: UUID) -> JobClaim | None:
        if not worker_id or len(worker_id) > 100:
            raise ValueError("worker_id must contain 1..100 characters")
        with queue_transaction(self._engine) as connection:
            slot = (
                connection.execute(
                    select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
                )
                .mappings()
                .one()
            )  # Missing singleton is an error, never implicit availability.
            previous = self._get_attempt(connection, attempt_id)
            if previous is not None:
                if previous.worker_id != worker_id:
                    raise IdempotencyConflict("attempt_id_conflict")
                previous_job = (
                    connection.execute(select(jobs).where(jobs.c.job_id == previous.job_id))
                    .mappings()
                    .one()
                )
                return JobClaim(job=JobRecord.model_validate(previous_job), attempt=previous)
            if slot["active_attempt_id"] is not None:
                return None  # No automatic release on elapsed time or restart.
            now = connection.execute(select(func.clock_timestamp())).scalar_one()
            connection.execute(
                update(jobs)
                .where(jobs.c.state == "queued", jobs.c.expires_at <= now)
                .values(state="expired")
            )
            row = (
                connection.execute(
                    select(jobs)
                    .where(
                        jobs.c.state == "queued",
                        jobs.c.available_at <= now,
                        jobs.c.expires_at > now,
                    )
                    .order_by(jobs.c.available_at, jobs.c.created_at, jobs.c.job_id)
                    .with_for_update(skip_locked=True)
                    .limit(1)
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                return None
            job = JobRecord.model_validate(row)
            # The expiry sweep or a concurrent writer may have delayed us.
            # Re-read DB time after acquiring the job lock, before reserving.
            now = connection.execute(select(func.clock_timestamp())).scalar_one()
            if job.expires_at <= now:
                connection.execute(
                    update(jobs).where(jobs.c.job_id == job.job_id).values(state="expired")
                )
                return None
            number = (
                connection.scalar(
                    select(func.max(attempts.c.attempt_number)).where(
                        attempts.c.job_id == job.job_id
                    )
                )
                or 0
            )
            if number >= job.max_attempts:
                connection.execute(
                    update(jobs).where(jobs.c.job_id == job.job_id).values(state="failed")
                )
                return None
            fence = slot["fencing_token"] + 1
            deadline = min(job.expires_at, now + timedelta(seconds=job.time_budget_seconds))
            attempt = AttemptRecord(
                attempt_id=attempt_id,
                job_id=job.job_id,
                attempt_number=number + 1,
                worker_id=worker_id,
                state="leased",
                role=job.role,
                provider=job.provider,
                model=job.model,
                reasoning=job.reasoning,
                claimed_at=now,
                deadline=deadline,
                lease_id=uuid4(),
                fencing_token=fence,
                state_version=1,
                heartbeat_at=now,
                lease_expires_at=min(deadline, now + timedelta(seconds=30)),
            )
            connection.execute(insert(attempts).values(**attempt.model_dump(mode="python")))
            connection.execute(
                update(jobs).where(jobs.c.job_id == job.job_id).values(state="leased")
            )
            connection.execute(
                update(execution_slot)
                .where(execution_slot.c.slot_id == 1)
                .values(active_attempt_id=attempt_id, fencing_token=fence)
            )
            return JobClaim(job=job.model_copy(update={"state": "leased"}), attempt=attempt)
