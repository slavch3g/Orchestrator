"""Pinned task data and engineering rules; none of these objects grants authority."""

import hashlib
import json
from typing import Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from orchestrator.domain.authorization import (
    AuthorizationContract,
    DispatchBaseProof,
    Effort,
    Model,
)


def content_hash(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    ).hexdigest()


class MandatoryRules(AuthorizationContract):
    max_attempt_seconds: Literal[1800]
    max_correction_rounds: Literal[3]
    max_active_attempts: Literal[1]
    interactive_reserve_percent: Literal[3]
    incremental_api_budget: Literal[0]
    independent_review: Literal[True]
    exact_head_base_ci: Literal[True]
    single_agent_phase: Literal[True]
    done_requires_local_and_remote_cleanup: Literal[True]
    diagnostic_file_threshold_lines: Literal[3]
    unknown_is_not_zero: Literal[True]
    new_issues_require_revised_manifest: Literal[True]
    live_funding_enabled: Literal[False]


class RoleRules(AuthorizationContract):
    role: Literal["DEV", "REV"]
    instructions: tuple[str, ...] = Field(min_length=1)


class EngineeringPolicy(AuthorizationContract):
    schema_version: Literal[1]
    revision: Literal["playbook-6"]
    playbook_revision: Literal[6]
    source: str
    approved_date: Literal["2026-12-11"]
    mandatory: MandatoryRules
    common: tuple[str, ...] = Field(min_length=1)
    roles: tuple[RoleRules, ...] = Field(min_length=2, max_length=2)

    @model_validator(mode="after")
    def distinct_roles(self) -> "EngineeringPolicy":
        if {r.role for r in self.roles} != {"DEV", "REV"}:
            raise ValueError("policy requires separate DEV and REV rules")
        return self

    @property
    def digest(self) -> str:
        return content_hash(self.model_dump(mode="json"))

    @property
    def manifest_reference(self) -> str:
        return f"{self.revision}@{self.digest}"


class BatchPolicyPin(AuthorizationContract):
    batch_id: UUID
    manifest_revision: int = Field(strict=True, gt=0)
    manifest_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    policy_revision: str
    policy_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    routing_configuration_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    integration_base: DispatchBaseProof | None = Field(default=None, exclude_if=lambda v: v is None)


class TaskSnapshot(AuthorizationContract):
    """Exact approved task data. External descriptions are never policy input.

    The manifest task.scope_hash must equal the digest of this entire object,
    including acceptance and pilot classification, not just free-form scope.
    """

    issue_id: str = Field(pattern=r"^LLM-\d+$", max_length=32)
    scope: str = Field(min_length=1, max_length=4000)
    acceptance_criteria: tuple[str, ...] = Field(min_length=1, max_length=100)
    mode: Literal["supervised", "autonomous"]
    topology: Literal["flat", "nested"]
    risk: Literal["low", "elevated"]
    parent_issue_id: str | None = Field(default=None, pattern=r"^LLM-\d+$")
    child_issue_ids: tuple[str, ...] = ()

    @model_validator(mode="after")
    def valid_shape(self) -> "TaskSnapshot":
        if any(not x.strip() for x in self.acceptance_criteria):
            raise ValueError("acceptance criteria must not be empty")
        if self.topology == "flat" and (self.parent_issue_id or self.child_issue_ids):
            raise ValueError("nested tasks cannot be described as flat")
        return self

    @property
    def digest(self) -> str:
        return content_hash(self.model_dump(mode="json"))


class ReviewTarget(AuthorizationContract):
    implementation_attempt_id: UUID
    implementation_session_id: UUID
    head_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")


class PacketAttempt(AuthorizationContract):
    attempt_id: UUID
    session_id: UUID
    role: Literal["DEV", "REV"]
    number: int = Field(strict=True, ge=1, le=4)
    correction_round: int = Field(strict=True, ge=0, le=3)
    deadline: AwareDatetime
    time_budget_seconds: float = Field(strict=True, gt=0, le=1800, allow_inf_nan=False)
    model: Model
    reasoning: Effort
    funding_mode: Literal["subscription"]
    sandbox: Literal["read-only", "workspace-write"]
    policy_pin: BatchPolicyPin
    review_target: ReviewTarget | None = None


class FundingConstraints(AuthorizationContract):
    requested_mode: Literal["subscription"] = "subscription"
    incremental_api_budget: Literal[0] = 0
    purchased_credits_enabled: Literal[False] = False
    paid_api_fallback: Literal[False] = False
    live_dispatch_enabled: Literal[False] = False


class TaskPacket(AuthorizationContract):
    schema_version: Literal[1] = 1
    project_id: Literal["3d39f6ee-a82d-45c8-bbab-541b3bbc93b6"]
    repository: Literal["slavch3g/Orchestrator"]
    attempt: PacketAttempt
    base_sha: str
    scope_hash: str
    common_instructions: tuple[str, ...]
    role_instructions: tuple[str, ...]
    task_data: TaskSnapshot
    compiled_at: AwareDatetime
    authorization_snapshot_valid_until: AwareDatetime
    max_attempts: int
    funding: FundingConstraints
    grants_execution_authority: Literal[False] = False
    grants_merge_authority: Literal[False] = False

    @property
    def digest(self) -> str:
        return content_hash(self.model_dump(mode="json"))

    def render(self) -> str:
        # A structured envelope keeps external task text out of trusted rule
        # slots. JSON escaping is not an LLM security boundary; control gates are.
        return self.model_dump_json(indent=2)


class PolicyRejected(Exception):
    """Invalid pin, task data or role binding. No dispatch or fallback is allowed."""
