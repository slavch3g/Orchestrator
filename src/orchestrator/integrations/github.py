"""Explicitly invoked GitHub operations; no live client or generic ref writer."""

from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

from orchestrator.application.github import (
    GitHubRejected,
    fresh,
    validate_checks,
    validate_credentials,
    validate_grant,
    validate_pr,
    validate_squash,
)
from orchestrator.domain.github import (
    CIRun,
    CleanupEvidence,
    CredentialScope,
    GitHubGrant,
    IntegrationResult,
    LocalBranchState,
    PullRequest,
    ReviewEvidence,
    SquashEvidence,
)
from orchestrator.domain.intake import IssueIdentity, ManifestReference
from orchestrator.domain.linear_sync import SyncResult

if TYPE_CHECKING:
    from orchestrator.domain.integration_completion import IntegrationPlan
    from orchestrator.integrations.orchestration_github import (
        FencedGitHubTransport,
        OrchestrationGitHubBinding,
    )


class CurrentGitHubAuthority(Protocol):
    def current(self, identity: IssueIdentity, operation_id: UUID) -> GitHubGrant | None: ...


class GitHubOperationsPort(Protocol):
    """Credential values stay inside an authenticated scoped transport.

    Mutations must recheck current authority, exact refs/base/route and evidence
    at the serialized control boundary. Native GitHub's head-SHA merge parameter
    alone cannot guarantee an atomic base/route check. Without this capability,
    leave writes disabled. No push/update-ref or release capability is exposed.
    """

    def credential_scope(self) -> CredentialScope: ...
    def branch_sha(self, branch: str) -> str | None: ...
    def find_prs(self, head: str, base: str) -> tuple[PullRequest, ...]: ...
    def pr(self, number: int) -> PullRequest: ...
    def checks(self, pr: PullRequest) -> tuple[CIRun, ...]: ...
    def open_if_current(self, grant: GitHubGrant) -> PullRequest: ...
    def squash_if_current(
        self,
        expected: PullRequest,
        grant: GitHubGrant,
        checks: tuple[CIRun, ...],
        review: ReviewEvidence,
    ) -> PullRequest: ...
    def squash_evidence(self, pr: PullRequest) -> SquashEvidence: ...
    def source_dependencies(self, branch: str) -> tuple[int, ...]: ...
    def delete_source_if_current(
        self, expected_sha: str, merge: SquashEvidence, grant: GitHubGrant
    ) -> None: ...


class CurrentIndependentReview(Protocol):
    """Authenticated current REV records, not PR comments/model provenance."""

    def current(self, pr: PullRequest) -> ReviewEvidence: ...


class LocalCleanupPort(Protocol):
    def inspect(self, source: str, target: str, worktree: str) -> LocalBranchState: ...
    def cleanup_if_current(
        self, expected: LocalBranchState, merge: SquashEvidence, grant: GitHubGrant
    ) -> None:
        """Exclusive worktree/fence; recheck source/content/dirty/dependencies.

        Switch only the clean approved worktree to its safe target, delete only
        exact merged source, prune only its tracking ref, preserve other work.
        """
        ...


class GitHubWorkflowPort(Protocol):
    def recover(self, grant: GitHubGrant, evidence: CleanupEvidence) -> SyncResult: ...

    def preflight(self, grant: GitHubGrant, review: ReviewEvidence) -> None: ...
    def merged(
        self, grant: GitHubGrant, merge: SquashEvidence, review: ReviewEvidence
    ) -> SyncResult: ...
    def cleanup_started(
        self, grant: GitHubGrant, merge: SquashEvidence
    ) -> tuple[bool, SyncResult]: ...
    def cleanup_finished(self, grant: GitHubGrant, evidence: CleanupEvidence) -> SyncResult: ...


class GitHubOperationsAdapter:
    def __init__(
        self,
        authority: CurrentGitHubAuthority,
        github: GitHubOperationsPort,
        reviews: CurrentIndependentReview,
        local: LocalCleanupPort,
        workflow: GitHubWorkflowPort,
        clock: Callable[[], datetime],
    ) -> None:
        self._authority, self._github, self._reviews = authority, github, reviews
        self._local, self._workflow, self._clock = local, workflow, clock

    def orchestration_port(
        self, identity: IssueIdentity, plan: "IntegrationPlan", transport: "FencedGitHubTransport"
    ) -> "OrchestrationGitHubBinding":
        """Bind the same reviewed transport/authority, never substitute cleanup authority."""
        from orchestrator.integrations.orchestration_github import OrchestrationGitHubBinding

        if transport is not self._github:
            raise GitHubRejected("orchestration must use the same scoped GitHub transport")
        return OrchestrationGitHubBinding(
            self._authority, transport, self._reviews, self._workflow, identity, plan, self._clock
        )

    def _grant(
        self, identity: IssueIdentity, manifest: ManifestReference, operation_id: UUID, action: str
    ) -> GitHubGrant:
        from orchestrator.integrations.orchestration_github import FencedGitHubTransport

        if action in {"squash", "cleanup", "recover"} and isinstance(
            self._github, FencedGitHubTransport
        ):
            raise GitHubRejected("fenced transport requires the durable coordinator binding")
        grant = self._authority.current(identity, operation_id)
        if (
            grant is None
            or grant.identity != identity
            or grant.manifest != manifest
            or grant.operation_id != operation_id
        ):
            raise GitHubRejected("missing or stale exact-operation authority")
        validate_grant(grant, action, self._clock())
        validate_credentials(self._github.credential_scope(), grant, action, self._clock())
        return grant

    def _unchanged(self, grant: GitHubGrant, action: str) -> None:
        if self._grant(grant.identity, grant.manifest, grant.operation_id, action) != grant:
            raise GitHubRejected("authority changed during GitHub reads")

    def open_pr(
        self, identity: IssueIdentity, manifest: ManifestReference, operation_id: UUID
    ) -> PullRequest:
        grant = self._grant(identity, manifest, operation_id, "open_pr")
        if (
            self._github.branch_sha(grant.route.head_branch),
            self._github.branch_sha(grant.route.base_branch),
        ) != (grant.head_sha, grant.base_sha):
            raise GitHubRejected("branch refs differ from validated parent/candidate")
        existing = self._github.find_prs(grant.route.head_branch, grant.route.base_branch)
        if len(existing) > 1:
            raise GitHubRejected("ambiguous source PRs")
        self._unchanged(grant, "open_pr")
        pr = existing[0] if existing else self._github.open_if_current(grant)
        if not existing and self._github.pr(pr.number) != pr:
            raise GitHubRejected("PR creation readback mismatch; reconcile before retry")
        validate_pr(pr, grant, self._clock())
        if pr.state != "open":
            raise GitHubRejected("source already closed/merged; new scope required")
        return pr

    def _candidate(
        self, grant: GitHubGrant
    ) -> tuple[PullRequest, tuple[CIRun, ...], ReviewEvidence]:
        if grant.pr_number is None or grant.route_revision is None:
            raise GitHubRejected("exact PR and route revision required")
        pr = self._github.pr(grant.pr_number)
        validate_pr(pr, grant, self._clock())
        if pr.draft or pr.state == "closed":
            raise GitHubRejected("draft/unmerged closed PR")
        checks = self._github.checks(pr)
        review = self._reviews.current(pr)
        validate_checks(checks, review, pr, self._clock())
        self._workflow.preflight(grant, review)
        return pr, checks, review

    def squash(
        self, identity: IssueIdentity, manifest: ManifestReference, operation_id: UUID
    ) -> IntegrationResult:
        grant = self._grant(identity, manifest, operation_id, "squash")
        pr, checks, review = self._candidate(grant)
        self._unchanged(grant, "squash")
        if pr.state != "merged":
            if self._github.branch_sha(pr.base_branch) != grant.base_sha:
                raise GitHubRejected("target advanced after exact-base review")
            pr = self._github.squash_if_current(pr, grant, checks, review)
            # A returned receipt is not enough; independently reread persistence.
            observed = self._github.pr(pr.number)
            if observed != pr:
                raise GitHubRejected("merge readback mismatch; reconcile before retry")
        validate_pr(pr, grant, self._clock())
        if pr.state != "merged" or pr.merge_sha is None:
            raise GitHubRejected("merge not verified; preserve pending checkpoint")
        evidence = self._github.squash_evidence(pr)
        validate_squash(evidence, pr, self._clock())
        synchronization = self._workflow.merged(grant, evidence, review)
        return IntegrationResult(merge=evidence, synchronization=synchronization)

    def _local_state(self, grant: GitHubGrant, merge: SquashEvidence) -> LocalBranchState:
        state = self._local.inspect(merge.source_branch, merge.target_branch, grant.worktree)
        fresh(state.observed_at, self._clock())
        if (state.repository, state.branch, state.target_branch, state.worktree) != (
            grant.repository,
            merge.source_branch,
            merge.target_branch,
            grant.worktree,
        ):
            raise GitHubRejected("local cleanup scope mismatch")
        if not state.target_preserved or not state.target_safe:
            raise GitHubRejected("local target cannot be safely preserved")
        if (
            state.dirty
            or state.local_only_commits
            or state.other_active_worktrees
            or state.live_dependencies
        ):
            raise GitHubRejected("preserve dirty/active/dependent/local-only work")
        if state.exists and (
            state.head_sha != merge.head_sha or state.tree_sha != merge.head_tree_sha
        ):
            raise GitHubRejected("local source differs from reviewed squash content")
        return state

    def _final_cleanup(
        self, grant: GitHubGrant, merge: SquashEvidence, action: str
    ) -> CleanupEvidence:
        pr = self._github.pr(merge.pr_number)
        validate_pr(pr, grant, self._clock())
        actual = self._github.squash_evidence(pr)
        validate_squash(actual, pr, self._clock())
        if (
            actual.model_dump(exclude={"observed_at"}) != merge.model_dump(exclude={"observed_at"})
            or pr.state != "merged"
        ):
            raise GitHubRejected("final merge readback changed")
        state = self._local_state(grant, merge)
        remote = self._github.branch_sha(merge.source_branch) is None
        local = not state.exists and not state.tracking_exists
        if self._github.source_dependencies(merge.source_branch):
            raise GitHubRejected("final source dependencies changed")
        self._unchanged(grant, action)
        return CleanupEvidence(
            merge=merge,
            remote_verified_absent=remote,
            local_verified_absent=local,
            observed_remote_absent=remote,
            observed_local_absent=local,
            final_verified_at=self._clock(),
            operation_id=grant.operation_id,
            manifest=grant.manifest,
            cleanup_attempt_id=grant.cleanup_attempt_id,
            checkpoint="fresh final scoped cleanup readback",
        )

    def recover_workflow(
        self, identity: IssueIdentity, manifest: ManifestReference, operation_id: UUID
    ) -> SyncResult:
        grant = self._grant(identity, manifest, operation_id, "recover")
        if grant.pr_number is None:
            raise GitHubRejected("exact recovery PR required")
        pr = self._github.pr(grant.pr_number)
        validate_pr(pr, grant, self._clock())
        merge = self._github.squash_evidence(pr)
        validate_squash(merge, pr, self._clock())
        if pr.state != "merged":
            raise GitHubRejected("recovery requires merged PR")
        # This path never invokes merge or branch deletion. Even completed facts
        # need fresh scoped absence evidence before a Done projection is replayed.
        try:
            evidence = self._final_cleanup(grant, merge, "recover")
        except (GitHubRejected, OSError, ConnectionError) as error:
            evidence = CleanupEvidence(
                merge=merge,
                remote_verified_absent=False,
                local_verified_absent=False,
                checkpoint=f"Recovery final verification failed: {error}",
            )
        self._unchanged(grant, "recover")
        return self._workflow.recover(grant, evidence)

    def cleanup(
        self, identity: IssueIdentity, manifest: ManifestReference, operation_id: UUID
    ) -> CleanupEvidence:
        grant = self._grant(identity, manifest, operation_id, "cleanup")
        pr, _, review = self._candidate(grant)
        if pr.state != "merged" or pr.merge_sha is None:
            raise GitHubRejected("unmerged source cannot be cleaned")
        merge = self._github.squash_evidence(pr)
        validate_squash(merge, pr, self._clock())
        sync = self._workflow.merged(grant, merge, review)
        if sync.manifest_refresh_required:
            return CleanupEvidence(
                merge=merge,
                remote_verified_absent=False,
                local_verified_absent=False,
                checkpoint="Explicit approved manifest refresh required before cleanup",
                manifest_refresh_required=True,
            )
        active, sync = self._workflow.cleanup_started(grant, merge)
        if sync.manifest_refresh_required:
            return CleanupEvidence(
                merge=merge,
                remote_verified_absent=False,
                local_verified_absent=False,
                checkpoint="Cleanup started; explicit approved manifest refresh required "
                "before deletion",
                manifest_refresh_required=True,
            )
        remote = False
        local = False
        messages = []
        observed_remote = None
        observed_local = None
        final = None
        try:
            remote_sha = self._github.branch_sha(merge.source_branch)
            remote = remote_sha is None
            observed_remote = remote
            state = self._local_state(grant, merge)
            local = not state.exists and not state.tracking_exists
            observed_local = local
            if self._github.source_dependencies(merge.source_branch):
                raise GitHubRejected("live source PR/dependency must be preserved")
            if remote_sha is not None and remote_sha != merge.head_sha:
                raise GitHubRejected("remote source advanced; preserve it")
            self._unchanged(grant, "cleanup")
            if not active and (remote_sha is not None or state.exists or state.tracking_exists):
                raise GitHubRejected("completed cleanup changed; fresh bounded attempt required")
            if remote_sha is not None:
                try:
                    self._github.delete_source_if_current(remote_sha, merge, grant)
                except (OSError, ConnectionError):
                    messages.append("remote deletion acknowledgement missing")
            remote = self._github.branch_sha(merge.source_branch) is None
            observed_remote = remote
            if remote:
                self._unchanged(grant, "cleanup")
                state = self._local_state(grant, merge)
                if state.exists or state.tracking_exists:
                    try:
                        self._local.cleanup_if_current(state, merge, grant)
                    except (OSError, ConnectionError):
                        messages.append("local cleanup acknowledgement missing")
                observed = self._local_state(grant, merge)
                local = not observed.exists and not observed.tracking_exists
                observed_local = local
            final = self._final_cleanup(grant, merge, "cleanup")
            remote, local = final.remote_verified_absent, final.local_verified_absent
        except (GitHubRejected, OSError, ConnectionError) as error:
            remote = local = False
            messages.append(str(error))
        result = CleanupEvidence(
            merge=merge,
            remote_verified_absent=remote,
            local_verified_absent=local,
            observed_remote_absent=observed_remote,
            observed_local_absent=observed_local,
            final_verified_at=final.final_verified_at if final else None,
            operation_id=grant.operation_id if final else None,
            manifest=grant.manifest if final else None,
            cleanup_attempt_id=grant.cleanup_attempt_id if final else None,
            checkpoint="; ".join(messages)
            or (
                "cleanup verified"
                if remote and local
                else "cleanup incomplete; retry needs fresh bounded attempt"
            ),
        )
        try:
            sync = self._workflow.cleanup_finished(grant, result)
        except GitHubRejected as error:
            if not (result.remote_verified_absent and result.local_verified_absent):
                raise
            # A final bridge/control rejection cannot leave cached success in
            # publication. Preserve only observed partial facts in the audit.
            result = result.model_copy(
                update={
                    "remote_verified_absent": False,
                    "local_verified_absent": False,
                    "final_verified_at": None,
                    "checkpoint": f"Final workflow revalidation rejected: {error}",
                }
            )
            sync = self._workflow.cleanup_finished(grant, result)
        return result.model_copy(
            update={"manifest_refresh_required": sync.manifest_refresh_required}
        )
