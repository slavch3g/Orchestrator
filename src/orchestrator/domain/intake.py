"""Read-side intake contracts, independent of scheduler and persistence models."""

import hashlib
import json
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

ORCHESTRATOR_PROJECT = UUID("3d39f6ee-a82d-45c8-bbab-541b3bbc93b6")
ORCHESTRATOR_REPOSITORY = "slavch3g/Orchestrator"
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
IssueContentRule = Literal["requirements-v1"]
REQUIREMENTS_V1: IssueContentRule = "requirements-v1"
Identifier = Annotated[str, Field(pattern=r"^LLM-[1-9][0-9]*$")]


class IntakeContract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)


class IssueIdentity(IntakeContract):
    id: UUID
    identifier: Identifier


class LinearIssue(IntakeContract):
    """Normalized read response; missing relationship data must not default empty."""

    identity: IssueIdentity
    project_id: UUID
    title: str = Field(min_length=1, max_length=1000)
    description: str = Field(max_length=100_000, repr=False)
    created_at: AwareDatetime
    state: str
    state_type: str
    archived: bool
    parent_id: UUID | None
    child_ids: tuple[UUID, ...]
    dependencies: tuple[IssueIdentity, ...]

    @model_validator(mode="after")
    def unique_relationships(self) -> "LinearIssue":
        require_unique(self.dependencies)
        if len(set(self.child_ids)) != len(self.child_ids):
            raise ValueError("duplicate child identities")
        return self


def require_unique(identities: tuple[IssueIdentity, ...]) -> None:
    if len({item.id for item in identities}) != len(identities) or len(
        {item.identifier for item in identities}
    ) != len(identities):
        raise ValueError("duplicate or conflicting issue identities")


def issue_content_digest(issue: LinearIssue) -> str:
    """Freeze exact title/description; unrelated metadata does not change scope."""
    return acceptance_content_digest(issue.title, issue.description)


def acceptance_content_digest(
    title: str, description: str, *, rule: IssueContentRule | None = None
) -> str:
    """Shared exact-content algorithm; managed synchronization text is included."""
    content = {"title": title, "description": description}
    if rule == REQUIREMENTS_V1:
        content["rule"] = rule
    elif rule is not None:
        raise ValueError("unrecognized issue content rule")
    value = json.dumps(
        content,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(value.encode()).hexdigest()


class ManifestReference(IntakeContract):
    batch_id: UUID
    revision: int = Field(gt=0)
    sha256: Digest


class IntakeTask(IntakeContract):
    """Approved task projection; nested intake is unsupported in both modes."""

    identity: IssueIdentity
    content_sha256: Digest
    dependencies: tuple[IssueIdentity, ...]
    risk: Literal["low", "medium", "high"]
    kind: Literal["ordinary", "nested", "exceptional"]

    @model_validator(mode="after")
    def unique_dependencies(self) -> "IntakeTask":
        require_unique(self.dependencies)
        if self.identity.id in {item.id for item in self.dependencies}:
            raise ValueError("self dependency")
        return self


class IntakeManifest(IntakeContract):
    """Projection of CURRENT trusted authority, never an agent approval command.

    Full manifest hashing, authentication and transactional dispatch belong to
    the control/authorization boundary. This projection does not replace them.
    """

    reference: ManifestReference
    project_id: UUID
    repository: str
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    approved_at: AwareDatetime
    valid_from: AwareDatetime
    expires_at: AwareDatetime
    mode: Literal["supervised", "autonomous"]
    tasks: tuple[IntakeTask, ...] = Field(min_length=1, max_length=100)
    backlog_discovery: bool = False
    issue_content_rule: IssueContentRule | None = None

    @model_validator(mode="after")
    def consistent_snapshot(self) -> "IntakeManifest":
        require_unique(tuple(task.identity for task in self.tasks))
        require_unique(
            tuple(set(task.identity for task in self.tasks))
            + tuple(
                set(dep for task in self.tasks for dep in task.dependencies)
                - {task.identity for task in self.tasks}
            )
        )
        if not self.approved_at <= self.valid_from < self.expires_at:
            raise ValueError("invalid authorization window")
        return self


class IntakeMapping(IntakeContract):
    """Fresh flat-task read result; never retry/resume or dispatch authority."""

    manifest: ManifestReference
    identity: IssueIdentity
    content_sha256: Digest
    base_sha: str
    mapping_key: Digest


class BacklogPage(IntakeContract):
    issues: tuple[LinearIssue, ...]
    next_cursor: str | None


class BacklogCandidate(IntakeContract):
    identity: IssueIdentity
    title: str
    requires_manifest_revision: Literal[True] = True


class SupDiscoveryHandoff(IntakeContract):
    manifest: ManifestReference
    candidates: tuple[BacklogCandidate, ...]
    next_cursor: str | None
