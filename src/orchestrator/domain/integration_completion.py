"""Exact integration intent and separate merge/cleanup facts; no agent authority."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from orchestrator.domain.authorization import AuthorizationContract
from orchestrator.domain.lifecycle import CIEvidence
from orchestrator.domain.policy import BatchPolicyPin, content_hash


class IntegrationPlan(AuthorizationContract):
    operation_id: UUID
    lifecycle_id: UUID
    lifecycle_version: int = Field(strict=True, gt=0)
    policy_pin: BatchPolicyPin
    issue_id: str = Field(pattern=r"^LLM-\d+$")
    kind: Literal["issue", "batch", "child"]
    source: str = Field(pattern=r"^(?:llm-[0-9]+-[a-zA-Z0-9-]+|batch/[a-zA-Z0-9_-]+)$")
    target: str = Field(pattern=r"^(?:develop|llm-[0-9]+-[a-zA-Z0-9-]+|batch/[a-zA-Z0-9_-]+)$")
    head: str = Field(pattern=r"^[0-9a-f]{40}$")
    base: str = Field(pattern=r"^[0-9a-f]{40}$")
    pr_number: int = Field(strict=True, gt=0)
    route_revision: str = Field(min_length=1, max_length=200)
    required_operations: tuple[UUID, ...] = ()

    @model_validator(mode="after")
    def route_shape(self) -> "IntegrationPlan":
        if (
            self.source == self.target
            or self.source in {"main", "develop"}
            or self.target == "main"
        ):
            raise ValueError("permanent source/release/self routes forbidden")
        if self.kind == "batch" and (
            not self.source.startswith("batch/")
            or self.target != "develop"
            or not self.required_operations
        ):
            raise ValueError("batch requires completed issue set and develop target")
        if self.kind == "issue" and not (
            self.target == "develop" or self.target.startswith("batch/")
        ):
            raise ValueError("flat issue target must be authorized batch/develop")
        if self.kind != "batch" and not self.source.startswith(self.issue_id.lower() + "-"):
            raise ValueError("issue source must bind issue identity")
        if len(set(self.required_operations)) != len(self.required_operations):
            raise ValueError("duplicate integration dependencies")
        return self

    @property
    def digest(self) -> str:
        return content_hash(self.model_dump(mode="json"))


class IntegrationPermit(AuthorizationContract):
    operation_id: UUID
    plan_hash: str
    actor_role: Literal["DEV", "REV", "CONTROL"]
    action: Literal["merge", "cleanup", "recover"]
    observed_at: AwareDatetime
    expires_at: AwareDatetime


class MergeProof(AuthorizationContract):
    operation_id: UUID
    pr_number: int
    source: str
    target: str
    head: str
    base: str
    merge_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    head_tree: str = Field(pattern=r"^[0-9a-f]{40}$")
    merge_tree: str = Field(pattern=r"^[0-9a-f]{40}$")
    merge_parent: str = Field(pattern=r"^[0-9a-f]{40}$")
    target_contains_merge: bool
    observed_at: AwareDatetime


class RemoteIntegrationState(AuthorizationContract):
    repository: Literal["slavch3g/Orchestrator"] = "slavch3g/Orchestrator"
    pr_number: int
    source: str
    target: str
    head: str
    base: str
    route_revision: str
    source_sha: str | None
    source_generation: str = Field(min_length=1)
    route_changed_at: AwareDatetime
    dependencies: tuple[int, ...] = ()
    merged: bool = False
    merge: MergeProof | None = None
    observed_at: AwareDatetime


class IntegrationChecks(AuthorizationContract):
    route_revision: str
    runs: dict[Literal["push", "pull_request"], CIEvidence]


class CleanupProof(AuthorizationContract):
    remote_absent: bool
    local_absent: bool
    tracking_absent: bool
    target_preserved: bool
    observed_at: AwareDatetime


class CleanupStopProof(AuthorizationContract):
    operation_id: UUID
    owner_id: UUID
    fencing_token: int = Field(strict=True, gt=0)
    record_version: int = Field(strict=True, gt=0)
    remote_stopped: bool
    local_stopped: bool
    observed_at: AwareDatetime


class IntegrationRecord(AuthorizationContract):
    plan: IntegrationPlan
    version: int = Field(strict=True, gt=0)
    phase: Literal["ready", "merging", "merged", "cleanup", "blocked", "done"]
    merge_requested: bool = False
    source_generation: str | None = None
    merge: MergeProof | None = None
    cleanup: CleanupProof | None = None
    cleanup_owner: UUID | None = None
    cleanup_fence: int = Field(default=0, strict=True, ge=0)
    cleanup_state: Literal["idle", "active", "reconciling"] = "idle"
    cleanup_stop_proof: CleanupStopProof | None = None
    error: str | None = None
    founder_decision: bool = False

    @model_validator(mode="after")
    def consistent_outcomes(self) -> "IntegrationRecord":
        if (self.cleanup_state == "idle") != (self.cleanup_owner is None):
            raise ValueError("exact cleanup owner required while reserved")
        if self.cleanup_owner is not None and (self.cleanup_fence < 1 or self.merge is None):
            raise ValueError("cleanup execution requires confirmed merge and fence")
        if self.phase == "done" and self.cleanup_state != "idle":
            raise ValueError("completed cleanup must release ownership")
        if self.phase == "merging" and (not self.merge_requested or not self.source_generation):
            raise ValueError("durable merge intent required")
        if self.phase in {"merged", "cleanup", "done"} and self.merge is None:
            raise ValueError("confirmed merge required")
        if self.merge is not None:
            p, m = self.plan, self.merge
            if (m.operation_id, m.pr_number, m.source, m.target, m.head, m.base) != (
                p.operation_id,
                p.pr_number,
                p.source,
                p.target,
                p.head,
                p.base,
            ) or not self.merge_requested:
                raise ValueError("merge proof must bind durable exact intent")
        if self.phase == "done" and (
            self.cleanup is None
            or not all(
                (
                    self.cleanup.remote_absent,
                    self.cleanup.local_absent,
                    self.cleanup.tracking_absent,
                    self.cleanup.target_preserved,
                )
            )
        ):
            raise ValueError("all cleanup outcomes must be verified")
        if self.cleanup is not None and self.merge is None:
            raise ValueError("cleanup cannot precede merge")
        return self

    @property
    def status(self) -> str:
        return "Done" if self.phase == "done" else "In Progress"

    @property
    def agent_phase(self) -> str | None:
        if self.phase == "done":
            return None
        if self.error:
            return "For approval" if self.founder_decision else "Idle"
        return "Clean-up" if self.merge is not None else "Verifying"


class IntegrationRejected(Exception):
    """Preserve evidence/refs; no integration or deletion permission."""


class FounderDecisionRequired(IntegrationRejected):
    """Trusted control identified a specific required decision; never inferred from labels."""
