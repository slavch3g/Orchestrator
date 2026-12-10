"""Serialized quota assessments. No claim, dispatch, stop proof or lease release."""

from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Engine, select, update
from sqlalchemy.dialects.postgresql import insert

from orchestrator.application.quota import decide_quota
from orchestrator.domain.jobs import AttemptRecord, JobRecord, LeaseIdentity, QueueUnavailable
from orchestrator.domain.quota import (
    QuotaContext,
    QuotaRejected,
    QuotaState,
    QuotaUnavailable,
    WindowConsumption,
)
from orchestrator.domain.runner import QuotaSnapshot
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.quota_tables import quota_states
from orchestrator.persistence.transactions import database_now, queue_transaction


class PostgresQuotaStore:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def get_state(self, job_id: UUID) -> QuotaState | None:
        if not isinstance(job_id, UUID):
            raise QuotaRejected("invalid_job_id")
        try:
            with queue_transaction(self._engine) as c:
                row = (
                    c.execute(select(quota_states).where(quota_states.c.job_id == job_id))
                    .mappings()
                    .one_or_none()
                )
                return QuotaState.model_validate(row) if row is not None else None
        except QueueUnavailable:
            raise QuotaUnavailable("quota_state_unavailable") from None
        except ValidationError:
            raise QuotaRejected("invalid_quota_state") from None

    def check_job(
        self,
        job_id: UUID,
        snapshot: QuotaSnapshot | None,
        consumption: tuple[WindowConsumption, ...] | None,
        *,
        identity: LeaseIdentity | None = None,
    ) -> QuotaState:
        if not isinstance(job_id, UUID):
            raise QuotaRejected("invalid_job_id")
        try:
            if identity is not None:
                identity = LeaseIdentity.model_validate(identity.model_dump())
            with queue_transaction(self._engine) as c:
                slot = (
                    c.execute(
                        select(execution_slot)
                        .where(execution_slot.c.slot_id == 1)
                        .with_for_update()
                    )
                    .mappings()
                    .one()
                )
                row = (
                    c.execute(select(jobs).where(jobs.c.job_id == job_id).with_for_update())
                    .mappings()
                    .one_or_none()
                )
                if row is None:
                    raise QuotaRejected("unknown_job")
                job = JobRecord.model_validate(row)
                prior_row = (
                    c.execute(
                        select(quota_states)
                        .where(quota_states.c.job_id == job_id)
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                prior = QuotaState.model_validate(prior_row) if prior_row else None
                operation = "dispatch"
                reservation = "free" if slot["active_attempt_id"] is None else "other"
                deadline = job.expires_at
                if identity is not None:
                    a = (
                        c.execute(
                            select(attempts).where(attempts.c.attempt_id == identity.attempt_id)
                        )
                        .mappings()
                        .one_or_none()
                    )
                    attempt = AttemptRecord.model_validate(a) if a is not None else None
                    if (
                        attempt is None
                        or attempt.job_id != job_id
                        or attempt.identity != identity
                        or slot["active_attempt_id"] != identity.attempt_id
                        or slot["fencing_token"] != identity.fencing_token
                    ):
                        raise QuotaRejected("stale_owner")
                    operation = "continue"
                    reservation = (
                        "self" if attempt.state in {"leased", "running"} else "reconciling"
                    )
                    deadline = min(deadline, attempt.deadline, attempt.lease_expires_at)
                elif job.state != "queued":
                    reservation = "reconciling" if job.state == "reconciling" else "other"
                # A stop decision is sticky for the exact unresolved attempt.
                # A job-only check must not erase that latch or resume the same
                # process after restart. Only verified lease reconciliation and
                # release/new attempt can retire it.
                latched = (
                    prior is not None
                    and prior.decision.reconciliation_required
                    and prior.attempt_id is not None
                    and slot["active_attempt_id"] == prior.attempt_id
                    and slot["fencing_token"] == prior.fencing_token
                )
                if latched:
                    operation, reservation = "continue", "reconciling"
                record_attempt = (
                    identity.attempt_id
                    if identity
                    else prior.attempt_id
                    if latched and prior
                    else None
                )
                record_fence = (
                    identity.fencing_token
                    if identity
                    else prior.fencing_token
                    if latched and prior
                    else None
                )
                context = QuotaContext(
                    operation=operation,
                    reservation=reservation,
                    available_at=job.available_at,
                    deadline=deadline,
                    prior=prior.decision if prior else None,
                )
                decision = decide_quota(context, snapshot, consumption, database_now(c))
                if not latched and identity is None and job.state not in {"queued", "reconciling"}:
                    decision = decision.model_copy(
                        update={
                            "action": "defer",
                            "reason": "job_not_eligible",
                            "valid_until": None,
                            "reconciliation_required": False,
                        }
                    )
                version = prior.version + 1 if prior else 1
                values = dict(
                    job_id=job_id,
                    version=version,
                    attempt_id=record_attempt,
                    fencing_token=record_fence,
                    decision=decision.model_dump(mode="json"),
                )
                c.execute(
                    insert(quota_states)
                    .values(**values)
                    .on_conflict_do_update(
                        index_elements=[quota_states.c.job_id],
                        set_={k: v for k, v in values.items() if k != "job_id"},
                    )
                )
                now = database_now(c)
                if decision.action == "dispatch" and (
                    decision.valid_until is None or now >= decision.valid_until
                ):
                    decision = decide_quota(context, snapshot, consumption, now)
                    version += 1
                    c.execute(
                        update(quota_states)
                        .where(quota_states.c.job_id == job_id)
                        .values(version=version, decision=decision.model_dump(mode="json"))
                    )
                state = QuotaState(
                    job_id=job_id,
                    version=version,
                    attempt_id=record_attempt,
                    fencing_token=record_fence,
                    decision=decision,
                )
            return state  # Commit ACK loss raises, never returns authority.
        except QueueUnavailable:
            raise QuotaUnavailable("quota_control_unavailable_stop_and_reconcile") from None
        except (ValidationError, ValueError, TypeError, AttributeError):
            raise QuotaRejected("invalid_quota_input_or_state") from None
