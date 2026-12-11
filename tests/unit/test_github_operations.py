from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from orchestrator.application.github import REQUIRED_JOBS, GitHubRejected, validate_route
from orchestrator.domain.github import (
    CheckJob,
    CIRun,
    CleanupEvidence,
    CredentialScope,
    GitHubGrant,
    LocalBranchState,
    PullRequest,
    ReviewEvidence,
    RoutePlan,
    SquashEvidence,
)
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    IssueIdentity,
    ManifestReference,
)
from orchestrator.domain.linear_sync import AttemptRecord, SyncResult
from orchestrator.integrations.github import GitHubOperationsAdapter

NOW = datetime(2026, 12, 11, 12, tzinfo=UTC)
IDENTITY = IssueIdentity(id=UUID(int=57), identifier="LLM-57")
MANIFEST = ManifestReference(batch_id=UUID(int=1), revision=1, sha256="a" * 64)
HEAD, BASE, MERGE, TREE = "b" * 40, "c" * 40, "d" * 40, "e" * 40
REPO = ORCHESTRATOR_REPOSITORY
WORKTREE = "/Users/admin/Documents/Orchestrator-worktree-2"


def grant() -> GitHubGrant:
    return GitHubGrant(
        operation_id=UUID(int=5),
        identity=IDENTITY,
        manifest=MANIFEST,
        project_id=ORCHESTRATOR_PROJECT,
        repository=REPO,
        actor_role="REV",
        credential_subject="slavch3g",
        actions=frozenset({"open_pr", "inspect", "squash", "cleanup"}),
        route=RoutePlan(
            head_branch="llm-57-github-operations",
            base_branch="llm-15-integrations",
            mode="supervised",
            kind="child",
            risk="low",
            task_kind="ordinary",
            parent_branch="llm-15-integrations",
            upstream_branch="develop",
            parent_issue=IssueIdentity(id=UUID(int=15), identifier="LLM-15"),
        ),
        head_sha=HEAD,
        base_sha=BASE,
        pr_number=12,
        route_revision="r1",
        valid_from=NOW - timedelta(seconds=30),
        expires_at=NOW + timedelta(minutes=20),
        worktree=WORKTREE,
        cleanup_attempt_id="cleanup-57-1",
        cleanup_role="REV",
        content_authorization_current=True,
    )


def review() -> ReviewEvidence:
    return ReviewEvidence(
        repository=REPO,
        pr_number=12,
        head_branch="llm-57-github-operations",
        base_branch="llm-15-integrations",
        route_revision="r1",
        reviewed_at=NOW - timedelta(seconds=5),
        observed_at=NOW,
        independent=True,
        verdict="PASS",
        dev=AttemptRecord(
            attempt_id="dev-57",
            revision=1,
            role="DEV",
            correction=0,
            outcome="passed",
            candidate_sha=HEAD,
            base_sha=BASE,
        ),
        rev=AttemptRecord(
            attempt_id="rev-57",
            revision=1,
            role="REV",
            correction=0,
            outcome="passed",
            candidate_sha=HEAD,
            base_sha=BASE,
        ),
    )


def synchronized(refresh: bool = False) -> SyncResult:
    return SyncResult(
        changed=False,
        status="In Progress",
        phase=None,
        observed_content_sha256="f" * 64,
        manifest_refresh_required=refresh,
    )


class Authority:
    def __init__(self) -> None:
        self.value: GitHubGrant | None = grant()
        self.reads = 0
        self.revoke_second = False

    def current(self, identity: IssueIdentity, operation_id: UUID) -> GitHubGrant | None:
        self.reads += 1
        if self.revoke_second and self.reads == 2:
            self.value = None
        return self.value


class GitHub:
    def __init__(self) -> None:
        self.snapshot = PullRequest(
            repository=REPO,
            head_repository=REPO,
            number=12,
            head_branch="llm-57-github-operations",
            base_branch="llm-15-integrations",
            head_sha=HEAD,
            base_sha=BASE,
            route_revision="r1",
            route_changed_at=NOW - timedelta(seconds=20),
            observed_at=NOW,
            state="open",
            draft=False,
        )
        self.scope = CredentialScope(
            repository=REPO,
            subject="slavch3g",
            repository_only=True,
            permissions=frozenset(
                {
                    "metadata:read",
                    "contents:read",
                    "contents:write",
                    "pull_requests:read",
                    "pull_requests:write",
                }
            ),
            observed_at=NOW,
            expires_at=NOW + timedelta(minutes=30),
        )
        self.runs = tuple(
            CIRun(
                run_id=i + 1,
                event=event,
                repository=REPO,
                pr_number=12,
                head_sha=HEAD,
                base_sha=BASE,
                head_branch=self.snapshot.head_branch,
                base_branch=self.snapshot.base_branch,
                route_revision="r1",
                completed_at=NOW - timedelta(seconds=10),
                observed_at=NOW,
                jobs=tuple(
                    CheckJob(name=name, status="completed", conclusion="success")
                    for name in sorted(REQUIRED_JOBS)
                ),
                route_guard_passed=True,
            )
            for i, event in enumerate(("push", "pull_request"))
        )
        self.receipt = SquashEvidence(
            repository=REPO,
            pr_number=12,
            source_branch=self.snapshot.head_branch,
            target_branch=self.snapshot.base_branch,
            head_sha=HEAD,
            base_sha=BASE,
            merge_sha=MERGE,
            head_tree_sha=TREE,
            merge_tree_sha=TREE,
            merge_parent_sha=BASE,
            target_contains_merge=True,
            observed_at=NOW,
        )
        self.refs: dict[str, str] = {
            self.snapshot.head_branch: HEAD,
            self.snapshot.base_branch: BASE,
            "main": "1" * 40,
            "develop": "2" * 40,
            "unrelated": "3" * 40,
        }
        self.exists = True
        self.opens = 0
        self.merges = 0
        self.deletes: list[str] = []
        self.dependencies: tuple[int, ...] = ()
        self.merge_crash = False
        self.remote_fail = False
        self.base_race = False

    def credential_scope(self) -> CredentialScope:
        return self.scope

    def branch_sha(self, branch: str) -> str | None:
        return self.refs.get(branch)

    def find_prs(self, head: str, base: str) -> tuple[PullRequest, ...]:
        return (self.snapshot,) if self.exists else ()

    def pr(self, number: int) -> PullRequest:
        return self.snapshot

    def checks(self, pr: PullRequest) -> tuple[CIRun, ...]:
        return self.runs

    def open_if_current(self, permission: GitHubGrant) -> PullRequest:
        self.opens += 1
        self.exists = True
        return self.snapshot

    def squash_if_current(
        self,
        expected: PullRequest,
        permission: GitHubGrant,
        checks: tuple[CIRun, ...],
        evidence: ReviewEvidence,
    ) -> PullRequest:
        if self.base_race:
            raise GitHubRejected("base changed at mutation")
        assert expected == self.snapshot and self.refs[expected.base_branch] == permission.base_sha
        self.merges += 1
        self.snapshot = self.snapshot.model_copy(update={"state": "merged", "merge_sha": MERGE})
        self.refs[expected.base_branch] = MERGE
        if self.merge_crash:
            self.merge_crash = False
            raise ConnectionError("lost acknowledgement")
        return self.snapshot

    def squash_evidence(self, pr: PullRequest) -> SquashEvidence:
        return self.receipt

    def source_dependencies(self, branch: str) -> tuple[int, ...]:
        return self.dependencies

    def delete_source_if_current(
        self, expected_sha: str, evidence: SquashEvidence, permission: GitHubGrant
    ) -> None:
        if self.remote_fail:
            raise OSError("remote unavailable")
        assert evidence.source_branch == permission.route.head_branch
        assert self.refs[evidence.source_branch] == expected_sha == permission.head_sha
        self.deletes.append(evidence.source_branch)
        del self.refs[evidence.source_branch]


class Reviews:
    def __init__(self) -> None:
        self.value = review()

    def current(self, pr: PullRequest) -> ReviewEvidence:
        return self.value


class Local:
    def __init__(self) -> None:
        self.state = LocalBranchState(
            repository=REPO,
            branch="llm-57-github-operations",
            target_branch="llm-15-integrations",
            worktree=WORKTREE,
            exists=True,
            head_sha=HEAD,
            tree_sha=TREE,
            dirty=False,
            local_only_commits=False,
            other_active_worktrees=(),
            live_dependencies=(),
            tracking_exists=True,
            target_preserved=True,
            target_safe=True,
            observed_at=NOW,
        )
        self.deleted: list[str] = []
        self.fail = False

    def inspect(self, source: str, target: str, worktree: str) -> LocalBranchState:
        return self.state

    def cleanup_if_current(
        self, expected: LocalBranchState, merge: SquashEvidence, permission: GitHubGrant
    ) -> None:
        if self.fail:
            raise OSError("local unavailable")
        assert expected == self.state and expected.branch == permission.route.head_branch
        self.deleted.append(expected.branch)
        self.state = self.state.model_copy(
            update={"exists": False, "head_sha": None, "tree_sha": None, "tracking_exists": False}
        )


class Workflow:
    def recover(self, permission: GitHubGrant, evidence: CleanupEvidence) -> SyncResult:
        return synchronized()

    def __init__(self) -> None:
        self.states: dict[str, str] = {}
        self.results: list[CleanupEvidence] = []
        self.refresh = False

    def preflight(self, permission: GitHubGrant, evidence: ReviewEvidence) -> None:
        pass

    def merged(
        self, permission: GitHubGrant, evidence: SquashEvidence, review: ReviewEvidence
    ) -> SyncResult:
        return synchronized(self.refresh)

    def cleanup_started(
        self, permission: GitHubGrant, evidence: SquashEvidence
    ) -> tuple[bool, SyncResult]:
        previous = self.states.get(permission.cleanup_attempt_id)
        if previous == "failed":
            raise GitHubRejected("fresh bounded attempt required")
        if previous is None:
            self.states[permission.cleanup_attempt_id] = "active"
        return previous != "passed", synchronized(self.refresh)

    def cleanup_finished(self, permission: GitHubGrant, evidence: CleanupEvidence) -> SyncResult:
        outcome = (
            "passed"
            if evidence.remote_verified_absent and evidence.local_verified_absent
            else "failed"
        )
        if self.states.get(permission.cleanup_attempt_id) != outcome:
            self.results.append(evidence)
        self.states[permission.cleanup_attempt_id] = outcome
        return synchronized()


@pytest.fixture
def context() -> tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter]:
    authority, github, reviews, local, workflow = (
        Authority(),
        GitHub(),
        Reviews(),
        Local(),
        Workflow(),
    )
    return (
        authority,
        github,
        reviews,
        local,
        workflow,
        GitHubOperationsAdapter(authority, github, reviews, local, workflow, lambda: NOW),
    )


def test_open_and_merge_are_idempotent_after_lost_acknowledgement(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
) -> None:
    _, github, _, _, _, adapter = context
    github.exists = False
    assert adapter.open_pr(IDENTITY, MANIFEST, UUID(int=5)).number == 12
    adapter.open_pr(IDENTITY, MANIFEST, UUID(int=5))
    assert github.opens == 1
    github.merge_crash = True
    with pytest.raises(ConnectionError):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    result = adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    assert result.merge.merge_sha == MERGE and github.merges == 1


@pytest.mark.parametrize(
    "change",
    [
        {"repository": "other/repo"},
        {"project_id": uuid4()},
        {"actor_role": "DEV"},
        {"content_authorization_current": False},
        {"actions": frozenset()},
        {"expires_at": NOW},
    ],
)
def test_authority_failures_never_merge(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
    change: dict[str, object],
) -> None:
    authority, github, _, _, _, adapter = context
    assert authority.value is not None
    authority.value = authority.value.model_copy(update=change)
    with pytest.raises(GitHubRejected):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    assert github.merges == 0


@pytest.mark.parametrize(
    "change",
    [
        {"repository": "other/repo"},
        {"repository_only": False},
        {"subject": "unexpected"},
        {"permissions": frozenset({"metadata:read"})},
        {"observed_at": NOW - timedelta(minutes=2)},
    ],
)
def test_unscoped_or_stale_credentials_never_mutate(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
    change: dict[str, object],
) -> None:
    _, github, _, _, _, adapter = context
    github.scope = github.scope.model_copy(update=change)
    with pytest.raises(GitHubRejected):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    assert github.merges == 0


@pytest.mark.parametrize(
    "change",
    [
        {"head_repository": "other/repo"},
        {"head_sha": "f" * 40},
        {"base_sha": "f" * 40},
        {"base_branch": "develop"},
        {"draft": True},
    ],
)
def test_exact_pr_and_fork_checks(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
    change: dict[str, object],
) -> None:
    _, github, _, _, _, adapter = context
    github.snapshot = github.snapshot.model_copy(update=change)
    with pytest.raises(GitHubRejected):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    assert github.merges == 0


def test_base_edit_invalidates_review_and_ci_even_for_identical_commit_shas(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
) -> None:
    authority, github, reviews, _, _, adapter = context
    assert authority.value is not None
    authority.value = authority.value.model_copy(update={"route_revision": "edited"})
    github.snapshot = github.snapshot.model_copy(
        update={"route_revision": "edited", "route_changed_at": NOW - timedelta(seconds=1)}
    )
    with pytest.raises(GitHubRejected):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    reviews.value = reviews.value.model_copy(
        update={"route_revision": "edited", "reviewed_at": NOW}
    )
    with pytest.raises(GitHubRejected):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    assert github.merges == 0


@pytest.mark.parametrize("field", ["independent", "verdict", "rev", "dev"])
def test_incomplete_or_mismatched_independent_review_is_rejected(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter], field: str
) -> None:
    _, github, reviews, _, _, adapter = context
    values: dict[str, object] = {
        "independent": False,
        "verdict": "INCOMPLETE",
        "rev": review().rev.model_copy(update={"candidate_sha": "f" * 40}),
        "dev": review().dev.model_copy(update={"outcome": "failed"}),
    }
    reviews.value = reviews.value.model_copy(update={field: values[field]})
    with pytest.raises(GitHubRejected):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    assert github.merges == 0


@pytest.mark.parametrize(
    "change",
    [
        {"route_guard_passed": False},
        {"head_sha": "f" * 40},
        {"completed_at": NOW - timedelta(minutes=1)},
        {"jobs": (CheckJob(name="quality", status="completed", conclusion="success"),)},
    ],
)
def test_ci_gates_cannot_be_weakened(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
    change: dict[str, object],
) -> None:
    _, github, _, _, _, adapter = context
    github.runs = (github.runs[0], github.runs[1].model_copy(update=change))
    with pytest.raises(GitHubRejected):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    assert github.merges == 0


def test_revocation_and_base_race_at_mutation_fail_closed(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
) -> None:
    authority, github, _, _, _, adapter = context
    authority.revoke_second = True
    with pytest.raises(GitHubRejected):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    assert github.merges == 0
    authority.value = grant()
    authority.revoke_second = False
    github.base_race = True
    with pytest.raises(GitHubRejected):
        adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    assert github.merges == 0


def test_remote_and_local_cleanup_are_separate_and_retry_needs_new_attempt(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
) -> None:
    authority, github, _, local, workflow, adapter = context
    adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    local.fail = True
    result = adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5))
    assert result.remote_verified_absent and not result.local_verified_absent
    assert github.deletes == [grant().route.head_branch] and not local.deleted
    with pytest.raises(GitHubRejected):
        adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5))
    assert authority.value is not None
    authority.value = authority.value.model_copy(
        update={"cleanup_attempt_id": "cleanup-57-2", "correction": 1}
    )
    local.fail = False
    result = adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5))
    assert result.remote_verified_absent and result.local_verified_absent
    adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5))
    assert len(github.deletes) == 1 and len(local.deleted) == 1 and len(workflow.results) == 2
    assert (
        github.refs["main"] == "1" * 40
        and github.refs["develop"] == "2" * 40
        and github.refs["unrelated"] == "3" * 40
    )


@pytest.mark.parametrize(
    "change",
    [
        {"dirty": True},
        {"local_only_commits": True},
        {"other_active_worktrees": ("left",)},
        {"live_dependencies": ("active-child",)},
        {"head_sha": "f" * 40},
        {"tree_sha": "f" * 40},
        {"worktree": "/different"},
        {"repository": "other/repo"},
    ],
)
def test_unsafe_local_sources_preserve_both_branches(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
    change: dict[str, object],
) -> None:
    _, github, _, local, _, adapter = context
    adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    local.state = local.state.model_copy(update=change)
    result = adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5))
    assert not result.local_verified_absent and not github.deletes and not local.deleted


@pytest.mark.parametrize(
    "change",
    [
        {"head_tree_sha": "f" * 40},
        {"merge_parent_sha": "f" * 40},
        {"target_contains_merge": False},
        {"merge_sha": "f" * 40},
    ],
)
def test_squash_ancestry_alone_is_insufficient(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
    change: dict[str, object],
) -> None:
    _, github, _, local, _, adapter = context
    adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    github.receipt = github.receipt.model_copy(update=change)
    with pytest.raises(GitHubRejected):
        adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5))
    assert not github.deletes and not local.deleted


def test_live_dependencies_advanced_source_and_manifest_refresh_block_deletion(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
) -> None:
    authority, github, _, local, workflow, adapter = context
    adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    workflow.refresh = True
    result = adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5))
    assert result.manifest_refresh_required and not github.deletes and not local.deleted
    workflow.refresh = False
    github.dependencies = (99,)
    assert not adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5)).remote_verified_absent
    assert not github.deletes
    assert authority.value is not None
    authority.value = authority.value.model_copy(update={"cleanup_attempt_id": "cleanup-57-2"})
    github.dependencies = ()
    github.refs[grant().route.head_branch] = "f" * 40
    assert not adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5)).remote_verified_absent
    assert not github.deletes


def test_manual_nested_and_autonomous_flat_routes_remain_distinct() -> None:
    route = grant().route
    validate_route(route, "LLM-57")
    invalid_routes: list[dict[str, object]] = [
        {"mode": "autonomous"},
        {"base_branch": "main"},
        {"head_branch": "develop"},
        {"kind": "release"},
        {"parent_branch": None},
        {"upstream_branch": None},
        {"base_branch": "batch/unapproved-parent", "parent_branch": "batch/unapproved-parent"},
        {"parent_issue": IssueIdentity(id=UUID(int=99), identifier="LLM-99")},
    ]
    for changed in invalid_routes:
        with pytest.raises(GitHubRejected):
            validate_route(route.model_copy(update=changed), "LLM-57")
    flat = route.model_copy(
        update={
            "mode": "autonomous",
            "kind": "flat",
            "base_branch": "batch/approved",
            "parent_branch": None,
            "parent_issue": None,
        }
    )
    validate_route(flat, "LLM-57")
    invalid_flat_routes: list[dict[str, object]] = [
        {"risk": "high"},
        {"task_kind": "exceptional"},
        {"task_kind": "nested"},
        {"base_branch": "llm-15-integrations"},
    ]
    for changed in invalid_flat_routes:
        with pytest.raises(GitHubRejected):
            validate_route(flat.model_copy(update=changed), "LLM-57")
    parent = route.model_copy(
        update={
            "head_branch": "llm-15-integrations",
            "base_branch": "develop",
            "parent_branch": "llm-15-integrations",
            "upstream_branch": "develop",
            "kind": "parent",
        }
    )
    with pytest.raises(GitHubRejected):
        validate_route(parent, "LLM-15")
    validate_route(
        parent.model_copy(
            update={
                "all_children_integrated": True,
                "full_regression_passed": True,
                "final_independent_review": True,
            }
        ),
        "LLM-15",
    )


def test_remote_failure_and_unmerged_source_never_delete_local_work(
    context: tuple[Authority, GitHub, Reviews, Local, Workflow, GitHubOperationsAdapter],
) -> None:
    _, github, _, local, _, adapter = context
    with pytest.raises(GitHubRejected, match="unmerged"):
        adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5))
    assert not github.deletes and not local.deleted
    adapter.squash(IDENTITY, MANIFEST, UUID(int=5))
    github.remote_fail = True
    result = adapter.cleanup(IDENTITY, MANIFEST, UUID(int=5))
    assert not result.remote_verified_absent and not result.local_verified_absent
    assert not github.deletes and not local.deleted


def test_direct_push_is_not_an_authorizable_action() -> None:
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        GitHubGrant.model_validate({**grant().model_dump(), "actions": ["direct_push"]})
