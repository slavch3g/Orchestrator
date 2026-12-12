"""Minimum control contracts; authentication is independent of model output."""

import hashlib
import json
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    Digest,
    IntakeContract,
    IntakeTask,
    IssueContentRule,
    ManifestReference,
    require_unique,
)
from orchestrator.domain.supervisor import SupervisorPlan

Capability = Literal["read", "plan", "authorize", "pause", "cancel", "worker_connect"]
Action = Literal["plan", "authorize", "pause", "cancel", "worker_connect"]


class Principal(IntakeContract):
    # Request-local binding, excluded from every wire/audit representation.
    credential_fingerprint: Digest | None = Field(default=None, exclude=True, repr=False)
    credential_id: UUID
    subject: str = Field(min_length=1, max_length=100)
    kind: Literal["owner", "operator", "reader", "worker"]
    capabilities: frozenset[Capability]
    project_id: UUID = ORCHESTRATOR_PROJECT
    repository: str = ORCHESTRATOR_REPOSITORY
    valid_from: AwareDatetime
    expires_at: AwareDatetime
    worker_id: UUID | None = None


class ManifestDraft(IntakeContract):
    schema_version: Literal[1] = 1
    batch_id: UUID
    revision: int = Field(gt=0)
    project_id: UUID
    repository: str
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    policy_sha256: Digest
    tasks: tuple[IntakeTask, ...] = Field(min_length=1, max_length=100)
    provider: Literal["codex-subscription"] = "codex-subscription"
    allowed_models: tuple[str, ...] = Field(min_length=1, max_length=10)
    valid_from: AwareDatetime
    expires_at: AwareDatetime
    max_attempt_seconds: int = Field(gt=0, le=1800)
    max_corrections: int = Field(ge=0, le=3)
    incremental_api_budget: Literal[0] = 0
    quota_reserve_percent: Literal[3] = 3
    supervisor_plan: SupervisorPlan | None = None
    issue_content_rule: IssueContentRule | None = Field(
        default=None, exclude_if=lambda v: v is None
    )

    @model_validator(mode="after")
    def unique_tasks(self) -> "ManifestDraft":
        require_unique(tuple(t.identity for t in self.tasks))
        if self.valid_from >= self.expires_at or len(set(self.allowed_models)) != len(
            self.allowed_models
        ):
            raise ValueError("invalid manifest window/models")
        return self

    def reference(self) -> ManifestReference:
        canonical = json.dumps(
            self.model_dump(
                mode="json", exclude={"supervisor_plan"} if self.supervisor_plan is None else None
            ),
            sort_keys=True,
            separators=(",", ":"),
        )
        return ManifestReference(
            batch_id=self.batch_id,
            revision=self.revision,
            sha256=hashlib.sha256(canonical.encode()).hexdigest(),
        )


class ControlCommand(IntakeContract):
    schema_version: Literal[1] = 1
    request_id: UUID
    action: Action
    project_id: UUID = ORCHESTRATOR_PROJECT
    repository: str = ORCHESTRATOR_REPOSITORY
    expected_version: int = Field(ge=0)
    draft: ManifestDraft | None = None
    manifest: ManifestReference | None = None
    worker_id: UUID | None = None

    @model_validator(mode="after")
    def narrow_payload(self) -> "ControlCommand":
        if (self.action == "plan") != (self.draft is not None) or (self.action == "plan") == (
            self.manifest is not None
        ):
            raise ValueError("exact action payload required")
        if (self.action == "worker_connect") != (self.worker_id is not None):
            raise ValueError("worker identity only on worker connection")
        return self

    def batch_id(self) -> UUID:
        if self.draft is not None:
            return self.draft.batch_id
        assert self.manifest is not None
        return self.manifest.batch_id


class ControlSnapshot(IntakeContract):
    schema_version: Literal[1] = 1
    manifest: ManifestDraft
    version: int = Field(gt=0)
    state: Literal["planned", "authorized", "paused", "cancelled"]
    approved_by: str | None = None
    approved_at: AwareDatetime | None = None
    approved_manifest: ManifestReference | None = None
    approval_id: UUID | None = None


class ControlEvent(IntakeContract):
    schema_version: Literal[1] = 1
    request_id: UUID
    sequence: int = Field(gt=0)
    actor_kind: Literal["owner", "operator", "reader", "worker"]
    action: Action
    credential_id: UUID
    actor: str
    occurred_at: AwareDatetime
    snapshot: ControlSnapshot
    worker_id: UUID | None = None


class ControlReply(IntakeContract):
    schema_version: Literal[1] = 1
    request_id: UUID
    reference: ManifestReference
    snapshot: ControlSnapshot
    worker_id: UUID | None = None
    stop_required: bool
    execution_allowed: Literal[False] = False
