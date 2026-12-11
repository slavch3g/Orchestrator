"""Scoped GitHub facts and grants; no credential values or agent approvals."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, Field

from orchestrator.domain.intake import IntakeContract, IssueIdentity, ManifestReference
from orchestrator.domain.linear_sync import AttemptRecord, SyncResult

Sha = Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
Branch = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9/_-]{0,150}$")]


class RoutePlan(IntakeContract):
    head_branch: Branch
    base_branch: Branch
    mode: Literal["supervised", "autonomous"]
    kind: Literal["flat", "child", "parent", "batch", "release"]
    risk: Literal["low", "medium", "high"]
    task_kind: Literal["ordinary", "nested", "exceptional"]
    parent_branch: Branch | None = None
    upstream_branch: Branch | None = None
    parent_issue: IssueIdentity | None = None
    all_children_integrated: bool = False
    full_regression_passed: bool = False
    final_independent_review: bool = False


class GitHubGrant(IntakeContract):
    operation_id: UUID
    identity: IssueIdentity
    manifest: ManifestReference
    project_id: UUID
    repository: str
    actor_role: Literal["DEV", "REV", "CONTROL"]
    credential_subject: str = Field(min_length=1, max_length=100)
    actions: frozenset[Literal["open_pr", "inspect", "squash", "cleanup", "recover"]]
    route: RoutePlan
    head_sha: Sha
    base_sha: Sha
    pr_number: int | None = Field(default=None, gt=0)
    route_revision: str | None = Field(default=None, min_length=1, max_length=200)
    valid_from: AwareDatetime
    expires_at: AwareDatetime
    worktree: str = Field(min_length=1, max_length=1000)
    cleanup_attempt_id: str = Field(pattern=r"^[A-Za-z0-9._:-]{1,120}$")
    cleanup_role: Literal["DEV", "REV"]
    correction: int = Field(default=0, ge=0, le=3)
    content_authorization_current: bool = False


class CredentialScope(IntakeContract):
    repository: str
    subject: str
    permissions: frozenset[
        Literal[
            "metadata:read",
            "contents:read",
            "contents:write",
            "pull_requests:read",
            "pull_requests:write",
        ]
    ]
    repository_only: bool
    observed_at: AwareDatetime
    expires_at: AwareDatetime


class PullRequest(IntakeContract):
    repository: str
    head_repository: str
    number: int = Field(gt=0)
    head_branch: Branch
    base_branch: Branch
    head_sha: Sha
    base_sha: Sha
    route_revision: str = Field(min_length=1, max_length=200)
    route_changed_at: AwareDatetime
    observed_at: AwareDatetime
    state: Literal["open", "closed", "merged"]
    draft: bool
    merge_sha: Sha | None = None


class CheckJob(IntakeContract):
    name: str = Field(min_length=1, max_length=100)
    status: Literal["queued", "in_progress", "completed"]
    conclusion: str | None


class CIRun(IntakeContract):
    run_id: int = Field(gt=0)
    event: Literal["push", "pull_request"]
    repository: str
    pr_number: int
    head_sha: Sha
    base_sha: Sha
    head_branch: Branch
    base_branch: Branch
    route_revision: str
    completed_at: AwareDatetime
    observed_at: AwareDatetime
    jobs: tuple[CheckJob, ...] = Field(min_length=1, max_length=30)
    route_guard_passed: bool


class ReviewEvidence(IntakeContract):
    repository: str
    pr_number: int
    head_branch: Branch
    base_branch: Branch
    route_revision: str
    reviewed_at: AwareDatetime
    observed_at: AwareDatetime
    independent: bool
    verdict: Literal["PASS", "CHANGES_REQUIRED", "INCOMPLETE"]
    dev: AttemptRecord
    rev: AttemptRecord


class SquashEvidence(IntakeContract):
    repository: str
    pr_number: int
    source_branch: Branch
    target_branch: Branch
    head_sha: Sha
    base_sha: Sha
    merge_sha: Sha
    head_tree_sha: Sha
    merge_tree_sha: Sha
    merge_parent_sha: Sha
    target_contains_merge: bool
    observed_at: AwareDatetime


class LocalBranchState(IntakeContract):
    repository: str
    branch: Branch
    target_branch: Branch
    worktree: str
    exists: bool
    head_sha: Sha | None
    tree_sha: Sha | None
    dirty: bool
    local_only_commits: bool
    other_active_worktrees: tuple[str, ...]
    live_dependencies: tuple[str, ...]
    tracking_exists: bool
    target_preserved: bool
    target_safe: bool
    observed_at: AwareDatetime


class CleanupEvidence(IntakeContract):
    merge: SquashEvidence
    remote_verified_absent: bool
    local_verified_absent: bool
    checkpoint: str = Field(max_length=4000)
    manifest_refresh_required: bool = False
    observed_remote_absent: bool | None = None
    observed_local_absent: bool | None = None
    final_verified_at: AwareDatetime | None = None
    operation_id: UUID | None = None
    manifest: ManifestReference | None = None
    cleanup_attempt_id: str | None = None


class IntegrationResult(IntakeContract):
    merge: SquashEvidence
    synchronization: SyncResult


class RefObservation(IntakeContract):
    """Authenticated branch incarnation; absent refs retain their tombstone identity."""

    branch: Branch
    sha: Sha | None
    generation: str = Field(min_length=1, max_length=200)
    observed_at: AwareDatetime
