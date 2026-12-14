"""Strict authorization data. Approval provenance is supplied by trusted control code."""

import hashlib
import json
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, ConfigDict, Field, model_validator

from orchestrator.domain.intake import Digest, IssueContentRule
from orchestrator.domain.runner import Contract

Role = Literal["DEV", "REV", "SUP"]
Effort = Literal["minimal", "low", "medium", "high", "xhigh", "max", "ultra"]
# Deliberately narrow reviewed catalog. Unknown models/tiers fail closed until
# explicitly classified in code; arbitrary manifest strings cannot define tiers.
Model = Literal["gpt-6.1-sol"]


class AuthorizationContract(Contract):
    model_config = ConfigDict(extra="forbid", frozen=True, revalidate_instances="always")


class ModelEnvelope(AuthorizationContract):
    model: Model
    efforts: tuple[Effort, ...] = Field(min_length=1)


class TaskPermission(AuthorizationContract):
    issue_id: str = Field(pattern=r"^LLM-\d+$", max_length=32)
    role: Role
    scope: str = Field(min_length=1, max_length=4000)
    scope_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    models: tuple[ModelEnvelope, ...] = Field(min_length=1)
    deadline: AwareDatetime
    max_attempts: int = Field(strict=True, ge=1, le=4)
    time_budget_seconds: float = Field(strict=True, gt=0, le=1800, allow_inf_nan=False)

    @model_validator(mode="after")
    def unique_models(self) -> "TaskPermission":
        if len({x.model for x in self.models}) != len(self.models):
            raise ValueError("duplicate model envelope")
        return self


class ApprovedManifest(AuthorizationContract):
    batch_id: UUID
    revision: int = Field(strict=True, gt=0)
    project_id: Literal["3d39f6ee-a82d-45c8-bbab-541b3bbc93b6"] = (
        "3d39f6ee-a82d-45c8-bbab-541b3bbc93b6"
    )
    repository: Literal["slavch3g/Orchestrator"] = "slavch3g/Orchestrator"
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    policy_revision: str = Field(min_length=1, max_length=100)
    routing_configuration_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    planning_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    pilot_attempt_limit: Literal[2] | None = Field(default=None, exclude_if=lambda v: v is None)
    issue_content_rule: IssueContentRule | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    issue_content_snapshot_sha256: Digest | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    total_time_budget_seconds: float | None = Field(
        default=None, strict=True, gt=0, allow_inf_nan=False
    )
    not_before: AwareDatetime
    expires_at: AwareDatetime
    approval_id: UUID
    approved_by: Literal["Georgi"]
    approved_at: AwareDatetime
    tasks: tuple[TaskPermission, ...] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def valid_manifest(self) -> "ApprovedManifest":
        if (self.issue_content_rule is None) != (self.issue_content_snapshot_sha256 is None):
            raise ValueError("the issue content rule and snapshot must be bound together")
        if self.not_before >= self.expires_at or self.approved_at >= self.expires_at:
            raise ValueError("invalid approval window")
        if any(not self.not_before < t.deadline <= self.expires_at for t in self.tasks):
            raise ValueError("task deadline outside batch")
        if len({(t.issue_id, t.role) for t in self.tasks}) != len(self.tasks):
            raise ValueError("duplicate task/role")
        return self

    @property
    def digest(self) -> str:
        # Legacy payloads remain readable with their original canonical hash.
        # They cannot execute until a separately approved composed revision exists.
        exclude = {
            field
            for field in (
                "routing_configuration_hash",
                "planning_hash",
                "total_time_budget_seconds",
            )
            if getattr(self, field) is None
        }
        canonical = json.dumps(
            self.model_dump(mode="json", exclude=exclude), sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(canonical.encode()).hexdigest()


class ExceptionalApproval(AuthorizationContract):
    approval_id: UUID
    approved_by: Literal["Georgi"]
    approved_at: AwareDatetime
    batch_id: UUID
    manifest_revision: int = Field(strict=True, gt=0)
    manifest_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    attempt_id: UUID
    attempt_number: int = Field(strict=True, ge=1, le=4)
    issue_id: str = Field(pattern=r"^LLM-\d+$", max_length=32)
    role: Role
    scope_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    model: Model
    reasoning: Literal["max", "ultra"]
    not_before: AwareDatetime
    expires_at: AwareDatetime
    deadline: AwareDatetime
    time_budget_seconds: float = Field(strict=True, gt=0, le=1800, allow_inf_nan=False)

    @model_validator(mode="after")
    def valid_window(self) -> "ExceptionalApproval":
        if not self.not_before < self.deadline <= self.expires_at:
            raise ValueError("invalid exceptional allowance window")
        if self.approved_at >= self.expires_at:
            raise ValueError("expired exceptional approval")
        return self


class DispatchBaseProof(AuthorizationContract):
    """Derived from trusted batch/integration records, never an agent grant."""

    batch_id: UUID
    manifest_revision: int = Field(strict=True, gt=0)
    manifest_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    issue_id: str = Field(pattern=r"^LLM-\d+$")
    branch: str
    anchor_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    head_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    operations: tuple[UUID, ...] = Field(min_length=1)


class AuthorizationDecision(AuthorizationContract):
    attempt_id: UUID
    batch_id: UUID
    manifest_revision: int
    manifest_hash: str
    approval_id: UUID
    exceptional_approval_id: UUID | None
    evaluated_at: AwareDatetime
    valid_until: AwareDatetime
    integration_base: DispatchBaseProof | None = Field(default=None, exclude_if=lambda v: v is None)
    batch_reserved: bool | None = Field(default=None, exclude_if=lambda v: v is None)
    batch_time_allowance: float | None = Field(default=None, exclude_if=lambda v: v is None)


class AuthorizationDenied(Exception):
    """Explicit denial. Reservation stays intact; never interpret as stop evidence."""


class AuthorizationUnavailable(Exception):
    """No authoritative permission can be established. Never dispatch or release."""
