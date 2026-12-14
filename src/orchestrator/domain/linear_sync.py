"""Authoritative issue projections, not agent-supplied approval or timing."""

from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from orchestrator.domain.intake import (
    Digest,
    IntakeContract,
    IssueContentRule,
    IssueIdentity,
    ManifestReference,
)

Seconds = Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]
Minutes = Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]
GENERAL_TEAM = UUID("b13b78c1-5081-4e92-823a-809335fd8061")


class AgentPhase(StrEnum):
    INVESTIGATING = "Investigating"
    IMPLEMENTING = "Implementing"
    DEBUGGING = "Debugging"
    VERIFYING = "Verifying"
    IDLE = "Idle"
    SUCCEEDED = "Succeeded"
    REVIEWING = "Reviewing"
    APPROVAL = "For approval"
    CLEANUP = "Clean-up"


class PhaseLabel(IntakeContract):
    id: UUID
    name: AgentPhase


class PhaseCatalog(IntakeContract):
    team_id: UUID
    group: Literal["Agent phase"]
    group_type: Literal["singleSelect"]
    labels: tuple[PhaseLabel, ...]
    retired_phase_ids: tuple[UUID, ...] = ()

    @model_validator(mode="after")
    def scoped_catalog(self) -> "PhaseCatalog":
        if self.team_id != GENERAL_TEAM or {label.name for label in self.labels} != set(AgentPhase):
            raise ValueError("complete General Agent phase catalog required")
        ids = [label.id for label in self.labels]
        if len(ids) != len(AgentPhase) or len(set(ids)) != len(ids):
            raise ValueError("ambiguous phase catalog")
        if set(ids) & set(self.retired_phase_ids):
            raise ValueError("retired active phase identity")
        return self


class AttemptRecord(IntakeContract):
    attempt_id: str = Field(pattern=r"^[A-Za-z0-9._:-]{1,120}$")
    revision: int = Field(gt=0)
    role: Literal["DEV", "REV", "SUP"]
    operation: Literal["attempt", "preparation", "cleanup"] = "attempt"
    correction: int = Field(ge=0, le=3)
    provider: str | None = Field(default=None, max_length=100)
    model: str | None = Field(default=None, max_length=100)
    reasoning: str | None = Field(default=None, max_length=100)
    candidate_sha: str | None = Field(default=None, pattern=r"^[0-9a-f]{40}$")
    base_sha: str | None = Field(default=None, pattern=r"^[0-9a-f]{40}$")
    merge_sha: str | None = Field(default=None, pattern=r"^[0-9a-f]{40}$")
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    elapsed_seconds: Seconds | None = None
    duration_complete: bool = False
    timing_source: Literal["runner", "unknown"] = "unknown"
    outcome: (
        Literal["passed", "changes_required", "failed", "timed_out", "interrupted", "cancelled"]
        | None
    ) = None
    evidence: tuple[Annotated[str, Field(max_length=1000)], ...] = Field(default=(), max_length=20)

    @model_validator(mode="after")
    def honest_measurement(self) -> "AttemptRecord":
        if self.elapsed_seconds is not None and self.timing_source != "runner":
            raise ValueError("measured duration requires authoritative runner source")
        if self.duration_complete and (self.elapsed_seconds is None or self.outcome is None):
            raise ValueError("complete duration requires measurement and terminal outcome")
        if self.started_at and self.ended_at and self.ended_at < self.started_at:
            raise ValueError("negative attempt interval")
        return self


class EstimateRevision(IntakeContract):
    revision: int = Field(gt=0)
    estimated_at: AwareDatetime
    dev_minutes: Minutes | None
    rev_minutes: Minutes | None
    dev_correction_minutes: Minutes | None
    rev_correction_minutes: Minutes | None
    dev_model: str | None = Field(default=None, max_length=100)
    rev_model: str | None = Field(default=None, max_length=100)
    dev_reasoning: str | None = Field(default=None, max_length=100)
    rev_reasoning: str | None = Field(default=None, max_length=100)
    assumptions: str = Field(max_length=2000)


class IntegrationEvidence(IntakeContract):
    head_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    merge_sha: str | None = Field(default=None, pattern=r"^[0-9a-f]{40}$")
    acceptance_passed: bool = False
    ci_passed: bool = False
    independent_rev_passed: bool = False
    merge_authorized: bool = False
    remote_cleanup_verified: bool = False
    local_cleanup_verified: bool = False
    cleanup_logged: bool = False
    cleanup_attempt_id: str | None = Field(default=None, max_length=120)
    dev_attempt_id: str | None = Field(default=None, max_length=120)
    rev_attempt_id: str | None = Field(default=None, max_length=120)

    def merged(self) -> bool:
        return bool(self.merge_sha) and all(
            (
                self.acceptance_passed,
                self.ci_passed,
                self.independent_rev_passed,
                self.merge_authorized,
            )
        )

    def complete(self) -> bool:
        return self.merged() and all(
            (self.remote_cleanup_verified, self.local_cleanup_verified, self.cleanup_logged)
        )


class IssueProjection(IntakeContract):
    """Complete current history supplied by trusted control, ordered by revision."""

    revision: int = Field(gt=0)
    current_attempt_id: str | None = Field(default=None, max_length=120)
    history_complete: bool = False
    stage: Literal[
        "backlog",
        "dev",
        "dev_handoff",
        "review",
        "changes_required",
        "review_passed",
        "approval",
        "paused",
        "merged",
    ]
    dev_phase: AgentPhase = AgentPhase.IMPLEMENTING
    pending_decision: str | None = Field(default=None, min_length=1, max_length=2000)
    pending_decision_id: UUID | None = None
    resolved_decision_ids: tuple[UUID, ...] = ()
    cleanup_activity: Literal["pending", "active", "blocked", "approval"] = "pending"
    integration: IntegrationEvidence | None = None
    attempts: tuple[AttemptRecord, ...] = Field(default=(), max_length=100)
    estimates: tuple[EstimateRevision, ...] = Field(default=(), max_length=20)
    ci_seconds: Seconds | None = None
    idle_seconds: Seconds | None = None
    issue_elapsed_seconds: Seconds | None = None


class SyncGrant(IntakeContract):
    """Current explicit evidence-write permission; never execution permission."""

    manifest: ManifestReference
    identity: IssueIdentity
    project_id: UUID
    repository: str
    valid_from: AwareDatetime
    expires_at: AwareDatetime
    allow_sync: bool
    allow_recovery: bool = False
    approved_content_sha256: Digest
    issue_content_rule: IssueContentRule | None = Field(
        default=None, exclude_if=lambda v: v is None
    )


class SyncCheckpoint(IntakeContract):
    """Trusted persisted intent/high-water state, independent of remote markers."""

    identity: IssueIdentity
    generation: int = Field(gt=0)
    projection: IssueProjection
    previous_projection: IssueProjection | None
    initial_description_sha256: Digest
    expected_issue_version: str | None = Field(
        default=None, min_length=1, max_length=100, exclude_if=lambda v: v is None
    )
    confirmed: bool


class AuthorizedIssueProjection(IntakeContract):
    grant: SyncGrant
    projection: IssueProjection


class LinearSyncView(IntakeContract):
    identity: IssueIdentity
    project_id: UUID
    team_id: UUID
    title: str = Field(min_length=1, max_length=1000)
    description: str = Field(max_length=100_000, repr=False)
    status: str
    label_ids: tuple[UUID, ...]
    version: str = Field(min_length=1, max_length=100)
    archived: bool


class LinearSyncPatch(IntakeContract):
    checkpoint_generation: int = Field(gt=0)
    projection_revision: int = Field(gt=0)
    projection_sha256: Digest
    status: str
    label_ids: tuple[UUID, ...]
    description: str = Field(max_length=100_000, repr=False)
    operation_id: Digest
    manifest: ManifestReference


class SyncResult(IntakeContract):
    changed: bool
    status: str
    phase: AgentPhase | None
    observed_content_sha256: Digest
    manifest_refresh_required: bool
