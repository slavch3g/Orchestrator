"""Fenced lifecycle with durable reservation until exact trusted stop verification."""

import math
from datetime import timedelta
from typing import get_args
from uuid import UUID

from sqlalchemy import Connection, Engine, func, select, update
from sqlalchemy.dialects.postgresql import insert

from orchestrator.application.leases import ReconciliationReason, StopVerifier, TerminalOutcome
from orchestrator.domain.jobs import (
    AttemptRecord,
    CheckpointRecord,
    CheckpointSpec,
    IdempotencyConflict,
    JobRecord,
    LeaseIdentity,
    LeaseRejected,
    ReconciliationTarget,
    StopVerification,
)
from orchestrator.persistence.queue_tables import attempts, checkpoints, execution_slot, jobs
from orchestrator.persistence.transactions import database_now, queue_transaction

ACTIVE = {"leased", "running", "reconciling"}
TERMINAL_OUTCOMES = frozenset(get_args(TerminalOutcome))


def _require_terminal_outcome(outcome: object) -> None:
    # Literal annotations do not validate Python/JSON inputs at runtime. Reject
    # before opening a transaction, including before historical replay handling.
    if not isinstance(outcome, str) or outcome not in TERMINAL_OUTCOMES:
        raise LeaseRejected("invalid_terminal_outcome")


class PostgresLeaseStore:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    @staticmethod
    def _read(connection: Connection, attempt_id: UUID) -> AttemptRecord:
        row = (
            connection.execute(
                select(attempts).where(attempts.c.attempt_id == attempt_id).with_for_update()
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise LeaseRejected("unknown_attempt")
        return AttemptRecord.model_validate(row)

    @staticmethod
    def _slot(connection: Connection) -> dict[str, object]:
        return dict(
            connection.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            )
            .mappings()
            .one()
        )

    @staticmethod
    def _guard(
        connection: Connection,
        slot: dict[str, object],
        attempt: AttemptRecord,
        identity: LeaseIdentity,
        *,
        live: bool = True,
    ) -> None:
        if (
            attempt.identity != identity
            or slot["active_attempt_id"] != identity.attempt_id
            or slot["fencing_token"] != identity.fencing_token
            or attempt.state not in ACTIVE
        ):
            raise LeaseRejected("stale_lease_or_slot")
        if live:
            now = database_now(connection)
            if attempt.state not in {"leased", "running"} or now >= min(
                attempt.lease_expires_at, attempt.deadline
            ):
                raise LeaseRejected("lease_expired_or_reconciliation_required")

    @staticmethod
    def _write(
        connection: Connection,
        attempt: AttemptRecord,
        *,
        require_live: bool = False,
        **values: object,
    ) -> AttemptRecord:
        row = (
            connection.execute(
                update(attempts)
                .where(
                    attempts.c.attempt_id == attempt.attempt_id,
                    attempts.c.lease_id == attempt.lease_id,
                    attempts.c.fencing_token == attempt.fencing_token,
                    attempts.c.state_version == attempt.state_version,
                    *(
                        [
                            attempts.c.lease_expires_at > func.clock_timestamp(),
                            attempts.c.deadline > func.clock_timestamp(),
                            attempts.c.state.in_({"leased", "running"}),
                        ]
                        if require_live
                        else []
                    ),
                )
                .values(state_version=attempt.state_version + 1, **values)
                .returning(attempts)
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise LeaseRejected("state_or_lease_changed")
        return AttemptRecord.model_validate(row)

    @staticmethod
    def _job_state(connection: Connection, attempt: AttemptRecord, state: str) -> None:
        result = connection.execute(
            update(jobs)
            .where(jobs.c.job_id == attempt.job_id, jobs.c.state.in_(ACTIVE))
            .values(state=state)
        )
        if result.rowcount != 1:
            raise LeaseRejected("job_state_mismatch")

    def start(self, identity: LeaseIdentity, execution_ref: str) -> AttemptRecord:
        if not execution_ref or len(execution_ref) > 200:
            raise ValueError("execution_ref requires 1..200 non-secret characters")
        with queue_transaction(self._engine) as connection:
            slot = self._slot(connection)
            attempt = self._read(connection, identity.attempt_id)
            self._guard(connection, slot, attempt, identity)
            if attempt.state == "running":
                if attempt.execution_ref != execution_ref:
                    raise LeaseRejected("execution_identity_conflict")
                return attempt
            self._job_state(connection, attempt, "running")
            return self._write(
                connection, attempt, require_live=True, state="running", execution_ref=execution_ref
            )

    def heartbeat(self, identity: LeaseIdentity, lease_seconds: float = 30) -> AttemptRecord:
        if not math.isfinite(lease_seconds) or not 0 < lease_seconds <= 300:
            raise ValueError("lease renewal must be finite and within 300 seconds")
        with queue_transaction(self._engine) as connection:
            slot = self._slot(connection)
            attempt = self._read(connection, identity.attempt_id)
            self._guard(connection, slot, attempt, identity)
            now = database_now(connection)
            return self._write(
                connection,
                attempt,
                require_live=True,
                heartbeat_at=now,
                lease_expires_at=max(
                    attempt.lease_expires_at,
                    min(attempt.deadline, now + timedelta(seconds=lease_seconds)),
                ),
            )

    @staticmethod
    def _checkpoint(connection: Connection, attempt_id: UUID) -> CheckpointRecord | None:
        row = (
            connection.execute(
                select(checkpoints)
                .where(checkpoints.c.attempt_id == attempt_id)
                .order_by(checkpoints.c.sequence.desc())
                .limit(1)
            )
            .mappings()
            .one_or_none()
        )
        return CheckpointRecord.model_validate(row) if row is not None else None

    def get_checkpoint(self, attempt_id: UUID) -> CheckpointRecord | None:
        with queue_transaction(self._engine) as connection:
            return self._checkpoint(connection, attempt_id)

    def checkpoint(self, identity: LeaseIdentity, spec: CheckpointSpec) -> CheckpointRecord:
        with queue_transaction(self._engine) as connection:
            slot = self._slot(connection)
            attempt = self._read(connection, identity.attempt_id)
            self._guard(connection, slot, attempt, identity)
            previous = (
                connection.execute(
                    select(checkpoints).where(checkpoints.c.checkpoint_id == spec.checkpoint_id)
                )
                .mappings()
                .one_or_none()
            )
            if previous is not None:
                saved = CheckpointRecord.model_validate(previous)
                if (
                    saved.attempt_id != identity.attempt_id
                    or saved.lease_id != identity.lease_id
                    or saved.fencing_token != identity.fencing_token
                    or saved.artifact_ref != spec.artifact_ref
                    or saved.content_hash != spec.content_hash
                ):
                    raise IdempotencyConflict("checkpoint_id_conflict")
                return saved
            sequence = (
                connection.scalar(
                    select(func.max(checkpoints.c.sequence)).where(
                        checkpoints.c.attempt_id == identity.attempt_id
                    )
                )
                or 0
            )
            saved = CheckpointRecord(
                **spec.model_dump(),
                attempt_id=identity.attempt_id,
                lease_id=identity.lease_id,
                fencing_token=identity.fencing_token,
                sequence=sequence + 1,
                created_at=database_now(connection),
            )
            connection.execute(insert(checkpoints).values(**saved.model_dump()))
            self._write(connection, attempt, require_live=True)
            return saved

    def report_outcome(self, identity: LeaseIdentity, outcome: TerminalOutcome) -> AttemptRecord:
        _require_terminal_outcome(outcome)
        with queue_transaction(self._engine) as connection:
            slot = self._slot(connection)
            attempt = self._read(connection, identity.attempt_id)
            self._guard(connection, slot, attempt, identity)
            if outcome == "succeeded" and (
                attempt.state != "running" or attempt.execution_ref is None
            ):
                raise LeaseRejected("success_requires_started_execution")
            self._job_state(connection, attempt, "reconciling")
            return self._write(
                connection,
                attempt,
                state="reconciling",
                require_live=True,
                reported_outcome=outcome,
                reconciliation_reason="reported_terminal",
            )

    def require_reconciliation(
        self, identity: LeaseIdentity, reason: ReconciliationReason
    ) -> AttemptRecord:
        with queue_transaction(self._engine) as connection:
            slot = self._slot(connection)
            attempt = self._read(connection, identity.attempt_id)
            self._guard(connection, slot, attempt, identity, live=False)
            if attempt.state == "reconciling":
                return attempt
            self._job_state(connection, attempt, "reconciling")
            return self._write(
                connection, attempt, state="reconciling", reconciliation_reason=reason
            )

    def expire_active(self) -> AttemptRecord | None:
        with queue_transaction(self._engine) as connection:
            slot = self._slot(connection)
            if slot["active_attempt_id"] is None:
                return None
            assert isinstance(slot["active_attempt_id"], UUID)
            attempt = self._read(connection, slot["active_attempt_id"])
            self._guard(connection, slot, attempt, attempt.identity, live=False)
            if attempt.state != "reconciling" and database_now(connection) >= min(
                attempt.lease_expires_at, attempt.deadline
            ):
                self._job_state(connection, attempt, "reconciling")
                return self._write(
                    connection, attempt, state="reconciling", reconciliation_reason="lease_expired"
                )
            return attempt

    def reconcile(
        self,
        identity: LeaseIdentity,
        verification_id: UUID,
        outcome: TerminalOutcome,
        *,
        verifier: StopVerifier | None = None,
        retry: bool = False,
    ) -> AttemptRecord:
        _require_terminal_outcome(outcome)
        with queue_transaction(self._engine) as connection:
            slot = self._slot(connection)
            attempt = self._read(connection, identity.attempt_id)
            # A replay returns history only, without modifying a newer active slot.
            if (
                attempt.identity == identity
                and attempt.verification_id == verification_id
                and attempt.state == outcome
                and attempt.reconciled_retry == retry
            ):
                return attempt
            self._guard(connection, slot, attempt, identity, live=False)
            if attempt.state != "reconciling" or verifier is None:
                raise LeaseRejected("trusted_reconciliation_required")
            checkpoint = self._checkpoint(connection, attempt.attempt_id)
            job = JobRecord.model_validate(
                connection.execute(select(jobs).where(jobs.c.job_id == attempt.job_id))
                .mappings()
                .one()
            )
            target = ReconciliationTarget(job=job, attempt=attempt, checkpoint=checkpoint)
            try:
                evidence = verifier.verify(target)
            except Exception:
                raise LeaseRejected("stop_verification_unavailable") from None
            now = database_now(connection)
            if (
                not isinstance(evidence, StopVerification)
                or evidence.verification_id != verification_id
                or evidence.identity != identity
                or evidence.state_version != attempt.state_version
                or evidence.execution_ref != attempt.execution_ref
                or evidence.checkpoint_id != (checkpoint.checkpoint_id if checkpoint else None)
                or evidence.checkpoint_hash != (checkpoint.content_hash if checkpoint else None)
                or evidence.process_stopped is not True
                or evidence.worktree_reconciled is not True
                or evidence.observed_at
                < max(
                    attempt.heartbeat_at,
                    checkpoint.created_at if checkpoint else attempt.claimed_at,
                )
                or not 0 <= (now - evidence.observed_at).total_seconds() <= 60
            ):
                raise LeaseRejected("stop_verification_mismatch")
            if (attempt.reported_outcome is not None and attempt.reported_outcome != outcome) or (
                outcome == "succeeded" and attempt.reported_outcome != "succeeded"
            ):
                raise LeaseRejected("outcome_mismatch")
            if retry and (
                outcome not in {"failed", "timed_out", "interrupted"}
                or attempt.attempt_number >= job.max_attempts
                or now >= job.expires_at
                or (attempt.execution_ref is not None and checkpoint is None)
            ):
                raise LeaseRejected("retry_not_permitted")
            saved = self._write(
                connection,
                attempt,
                state=outcome,
                ended_at=now,
                verification_id=verification_id,
                stop_verification=evidence.model_dump(mode="json"),
                reconciled_retry=retry,
            )
            job_state = (
                "queued"
                if retry
                else (
                    "succeeded"
                    if outcome == "succeeded"
                    else "cancelled"
                    if outcome == "cancelled"
                    else "failed"
                )
            )
            self._job_state(connection, attempt, job_state)
            connection.execute(
                update(execution_slot)
                .where(
                    execution_slot.c.slot_id == 1,
                    execution_slot.c.active_attempt_id == identity.attempt_id,
                    execution_slot.c.fencing_token == identity.fencing_token,
                )
                .values(active_attempt_id=None)
            )
            return saved
