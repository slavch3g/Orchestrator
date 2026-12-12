"""Bounded routing evidence; selection is never a lease or execution grant."""

import hashlib
import json
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from orchestrator.domain.authorization import AuthorizationContract, DispatchBaseProof
from orchestrator.domain.funding import FundingAssessment, FundingMode
from orchestrator.domain.intake import Digest, IssueIdentity
from orchestrator.domain.model_capabilities import (
    CapabilityCatalog,
    FounderPreferences,
    ModelCapability,
    RecommendationPolicy,
    RecommendationRole,
    RecommendationTask,
)
from orchestrator.domain.policy import BatchPolicyPin
from orchestrator.domain.quota import QuotaDecision, SubscriptionQuotaState, WindowConsumption
from orchestrator.domain.runner import CapabilityReport, QuotaSnapshot


class RoutingConfiguration(AuthorizationContract):
    """Trusted policy contents, bound by ApprovedManifest.routing_configuration_hash.

    Changing classification, quality floors, capabilities, preferences or priority
    requires an explicitly approved manifest refresh, not an agent's new digest.
    """

    catalog: CapabilityCatalog
    policy: RecommendationPolicy
    preferences: FounderPreferences
    tasks: tuple[RecommendationTask, ...] = Field(min_length=1, max_length=100)
    optimization: Literal["sustainable", "faster"] = "sustainable"

    @model_validator(mode="after")
    def unique_tasks(self) -> "RoutingConfiguration":
        if len({t.task.identity.id for t in self.tasks}) != len(self.tasks) or len(
            {t.task.identity.identifier for t in self.tasks}
        ) != len(self.tasks):
            raise ValueError("duplicate routing task identity")
        return self

    @property
    def digest(self) -> str:
        # Preserve preference order; canonicalize only semantically unordered
        # catalog/task sets. No application/infrastructure dependency in domain.
        payload = self.model_dump(mode="json")
        payload["catalog"]["models"].sort(key=lambda m: m["id"])
        for model in payload["catalog"]["models"]:
            model["features"].sort()
            model["roles"].sort(key=lambda r: r["role"])
        payload["tasks"].sort(key=lambda t: t["task"]["identity"]["id"])
        for task in payload["tasks"]:
            task["required_features"].sort()
            task["task"]["dependencies"].sort(key=lambda d: d["id"])
        return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


class RoutingRequest(AuthorizationContract):
    attempt_id: UUID
    batch_id: UUID
    manifest_revision: int = Field(strict=True, gt=0)
    manifest_hash: Digest
    engineering_policy_reference: str
    configuration_hash: Digest
    identity: IssueIdentity
    role: RecommendationRole
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    scope_hash: Digest
    deadline: AwareDatetime
    time_budget_seconds: float = Field(strict=True, gt=0, le=1800, allow_inf_nan=False)
    funding_mode: FundingMode = "subscription"
    integration_base: DispatchBaseProof | None = Field(default=None, exclude_if=lambda v: v is None)


class RoutingObservation(AuthorizationContract):
    """Only a trusted runtime port supplies these; never agent/API request fields.

    Bound claims/estimates alone cannot establish trust. Current production
    funding assessments remain literal-false even with optimistic quota fixtures.
    """

    attempt_id: UUID
    profile_id: str
    observed_at: AwareDatetime
    valid_until: AwareDatetime
    capability: CapabilityReport | None = None
    quota: QuotaSnapshot | None = None
    quota_state: SubscriptionQuotaState | None = None
    consumption: tuple[WindowConsumption, ...] | None = None
    reservation: Literal["free", "self", "other", "reconciling"] = "other"
    funding: FundingAssessment | None = None
    credit_reservation_id: UUID | None = None


class CandidateRoutingEvidence(AuthorizationContract):
    profile: ModelCapability
    envelope_eligible: bool
    quota: QuotaDecision | None
    reasons: tuple[str, ...]


class RoutingDecision(AuthorizationContract):
    policy_pin: BatchPolicyPin
    request: RoutingRequest
    evaluated_at: AwareDatetime
    planned_profile: ModelCapability | None
    # Diagnostic choice within quality/envelope/quota/time constraints. Funding
    # gaps still defer execution; this field cannot be submitted as permission.
    constrained_candidate: ModelCapability | None
    selected_profile: None = None
    candidates: tuple[CandidateRoutingEvidence, ...]
    reasons: tuple[str, ...]
    rationale: tuple[str, ...]
    action: Literal["defer"] = "defer"
    live_dispatch_enabled: Literal[False] = False
    authorizes_execution: Literal[False] = False
    reported_model: None = None
    reported_reasoning: None = None
    actual_consumption: None = None


class RoutingExecutionEvidence(AuthorizationContract):
    """Job selection and runner reports are not proof a model actually executed."""

    policy_pin: BatchPolicyPin
    scheduler_event_id: UUID
    attempt_id: UUID
    planned_model: str | None
    planned_reasoning: str | None
    job_selected_model: str
    job_selected_reasoning: str
    reported_model: str | None
    reported_reasoning: str | None
    execution_status: Literal["blocked", "unverified"]
    # Current funding is disabled and the journal cannot verify executed model.
    # Neither a completed status nor runner-reported metadata fills these fields.
    executed_model: None = None
    executed_reasoning: None = None
    reasons: tuple[str, ...]
    # Current scheduler/provider contracts cannot verify final charged usage.
    actual_consumption: None = None
    actual_funding_mode: None = None
    authorizes_execution: Literal[False] = False
