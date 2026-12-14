"""Scheduler audit contracts; neither evidence nor replay grants permission."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, StrictBool

from orchestrator.domain.authorization import AuthorizationContract
from orchestrator.domain.funding import FundingAssessment
from orchestrator.domain.jobs import LeaseIdentity
from orchestrator.domain.quota import QuotaDecision
from orchestrator.domain.runner import ExecutionCheckpoint, Outcome, QuotaSnapshot


class QualityEvidence(AuthorizationContract):
    """Trusted control input, not an agent's self-assessment or approval tool."""

    attempt_id: UUID
    scope_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    model: str
    reasoning: str
    accepted: StrictBool = False
    observed_at: AwareDatetime
    valid_until: AwareDatetime


class BoundaryEvidence(AuthorizationContract):
    quality: QualityEvidence | None = None
    quota: QuotaSnapshot | None = None
    credit_reservation_id: UUID | None = None


class SchedulerEvent(AuthorizationContract):
    event_id: UUID
    identity: LeaseIdentity
    job_id: UUID
    issue_id: str
    operation: Literal["dispatch", "continue", "stop", "recovery"]
    request_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    evaluated_at: AwareDatetime
    deadline: AwareDatetime
    elapsed_seconds: float = Field(ge=0, allow_inf_nan=False)
    action: Literal["blocked", "stop", "reconciled", "completed"]
    reasons: tuple[str, ...]
    role: Literal["DEV", "REV", "SUP"]
    requested_model: str
    requested_reasoning: str
    reported_model: str | None = None
    reported_reasoning: str | None = None
    funding_mode: Literal["subscription", "credits"]
    actual_funding_mode: None = None
    funding: FundingAssessment | None = None
    quota: QuotaDecision | None = None
    checkpoint: ExecutionCheckpoint | None = None
    estimated_consumption: None = None
    actual_consumption: None = None
    quota_delta: None = None
    credit_delta: None = None
    process_stopped: StrictBool | None = None
    reported_runner_outcome: Outcome | None = None
    runner_elapsed_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    # This implementation has no established funding path. Even an optimistic
    # mock cannot deserialize an enabled dispatch audit record.
    live_dispatch_enabled: Literal[False] = False


def is_quota_pause(event: SchedulerEvent) -> bool:
    return (
        event.operation == "dispatch"
        and event.action == "blocked"
        and event.quota is not None
        and event.quota.action in {"pause", "stop"}
        and bool(event.reasons)
        and all(reason.startswith("quota_") for reason in event.reasons)
    )


class SchedulerUnavailable(Exception):
    """Unknown control/commit state: preserve slot and reconcile exact attempt."""
