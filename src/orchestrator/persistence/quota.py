"""Serialized quota assessments. No claim, dispatch, stop proof or lease release."""

from datetime import datetime
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Engine, select, update
from sqlalchemy.dialects.postgresql import insert

from orchestrator.application.quota import decide_quota
from orchestrator.application.subscription_quota import assess_subscription, combined_prior
from orchestrator.domain.jobs import AttemptRecord, JobRecord, LeaseIdentity, QueueUnavailable
from orchestrator.domain.quota import (
    QuotaContext,
    QuotaDecision,
    QuotaRejected,
    QuotaState,
    QuotaUnavailable,
    SubscriptionQuotaState,
    WindowConsumption,
)
from orchestrator.domain.runner import QuotaSnapshot
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.quota_tables import quota_states, subscription_quota_state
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

    def get_subscription_state(self) -> SubscriptionQuotaState:
        try:
            with queue_transaction(self._engine) as c:
                row = (
                    c.execute(
                        select(subscription_quota_state).where(
                            subscription_quota_state.c.subscription_id == 1
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                if row is None:
                    raise QuotaRejected("subscription_state_missing")
                return SubscriptionQuotaState.model_validate(row)
        except QueueUnavailable:
            raise QuotaUnavailable("subscription_quota_unavailable") from None
        except ValidationError:
            raise QuotaRejected("invalid_subscription_quota_state") from None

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
                subscription_row = (
                    c.execute(
                        select(subscription_quota_state)
                        .where(subscription_quota_state.c.subscription_id == 1)
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                if subscription_row is None:
                    raise QuotaRejected("subscription_state_missing")
                shared = SubscriptionQuotaState.model_validate(subscription_row)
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

                def assess_job(subscription: SubscriptionQuotaState, at: datetime) -> QuotaDecision:
                    assert subscription.decision is not None
                    evidence = combined_prior(
                        subscription.decision, prior.decision if prior else None
                    )
                    local_context = context.model_copy(update={"prior": evidence})
                    if subscription.decision.action != "dispatch":
                        local = evidence.model_copy(
                            update={
                                "action": "stop" if operation == "continue" else "pause",
                                "operation": operation,
                                "evaluated_at": at,
                                "valid_until": None,
                                "reconciliation_required": operation == "continue",
                            }
                        )
                    else:
                        local = decide_quota(local_context, snapshot, consumption, at)
                    if (
                        not latched
                        and identity is None
                        and job.state not in {"queued", "reconciling"}
                    ):
                        local = local.model_copy(
                            update={
                                "action": "defer",
                                "reason": "job_not_eligible",
                                "valid_until": None,
                                "reconciliation_required": False,
                            }
                        )
                    return local

                def persist_subscription(subscription: SubscriptionQuotaState) -> None:
                    c.execute(
                        update(subscription_quota_state)
                        .where(subscription_quota_state.c.subscription_id == 1)
                        .values(
                            version=subscription.version,
                            decision=subscription.decision.model_dump(mode="json")
                            if subscription.decision
                            else None,
                            observation_hash=subscription.observation_hash,
                        )
                    )

                now = database_now(c)
                shared = assess_subscription(shared, snapshot, consumption, now)
                decision = assess_job(shared, now)
                persist_subscription(shared)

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
                checked_at = database_now(c)
                assert shared.decision is not None
                shared_expired = shared.decision.action == "dispatch" and (
                    shared.decision.valid_until is None or checked_at >= shared.decision.valid_until
                )
                local_expired = decision.action == "dispatch" and (
                    decision.valid_until is None or checked_at >= decision.valid_until
                )
                if shared_expired:
                    shared = assess_subscription(shared, snapshot, consumption, checked_at)
                    assert shared.decision is not None
                    if shared.decision.action == "dispatch":
                        raise QuotaRejected("expired_subscription_dispatch")
                    persist_subscription(shared)
                if shared_expired or local_expired:
                    decision = assess_job(shared, checked_at)
                    if decision.action == "dispatch":
                        raise QuotaRejected("expired_job_dispatch")
                    version += 1
                    c.execute(
                        update(quota_states)
                        .where(quota_states.c.job_id == job_id)
                        .values(version=version, decision=decision.model_dump(mode="json"))
                    )
                # No positive correction write is allowed after this final clock
                # check. Consumers must still honor valid_until at use time.
                if decision.action == "dispatch" and (
                    decision.valid_until is None or decision.valid_until <= checked_at
                ):
                    raise QuotaRejected("dispatch_has_no_remaining_validity")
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
