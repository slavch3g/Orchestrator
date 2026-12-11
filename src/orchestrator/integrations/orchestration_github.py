"""Bind LLM-15 observations to the existing LLM-64 durable coordinator.

No ownership registry, grant writer, HTTP client or cleanup retry loop lives here.
Only a transport with serialized exact-ref/generation preconditions can mutate.
"""

from collections.abc import Callable
from datetime import datetime
from typing import Protocol, runtime_checkable

from orchestrator.application.github import (
    GitHubRejected,
    validate_checks,
    validate_credentials,
    validate_grant,
    validate_pr,
    validate_squash,
)
from orchestrator.application.integration_completion import CleanupGuard
from orchestrator.domain.github import (
    CIRun,
    GitHubGrant,
    PullRequest,
    RefObservation,
    ReviewEvidence,
    SquashEvidence,
)
from orchestrator.domain.handoffs import REVRecord
from orchestrator.domain.intake import IssueIdentity, ManifestReference
from orchestrator.domain.integration_completion import (
    IntegrationChecks,
    IntegrationPermit,
    IntegrationPlan,
    MergeProof,
    RemoteIntegrationState,
)
from orchestrator.domain.lifecycle import CIEvidence
from orchestrator.integrations.github import (
    CurrentGitHubAuthority,
    CurrentIndependentReview,
    GitHubOperationsPort,
    GitHubWorkflowPort,
)


@runtime_checkable
class FencedGitHubTransport(GitHubOperationsPort, Protocol):
    """Trusted serialized boundary, not native GitHub's head-only merge API.

    Generation is an authenticated ref-incarnation identity, including tombstones;
    it must never be invented from the SHA. Each mutation rechecks exact refs,
    route, dependencies, generation and invokes authorize at the actual boundary.
    Returning while destructive execution is still outstanding is forbidden;
    ambiguous execution must retain durable ownership for exact stop recovery.
    """

    def supports_atomic_preconditions(self) -> bool: ...
    def source_observation(self, branch: str) -> RefObservation: ...
    def fenced_squash_if_current(
        self,
        expected: PullRequest,
        source: RefObservation,
        grant: GitHubGrant,
        checks: tuple[CIRun, ...],
        review: ReviewEvidence,
        authorize: Callable[[], None],
    ) -> PullRequest: ...
    def fenced_delete_source_if_current(
        self,
        expected: PullRequest,
        source: RefObservation,
        merge: SquashEvidence,
        grant: GitHubGrant,
        authorize: Callable[[], None],
    ) -> None: ...


def merge_proof(plan: IntegrationPlan, evidence: SquashEvidence) -> MergeProof:
    return MergeProof(
        operation_id=plan.operation_id,
        pr_number=evidence.pr_number,
        source=evidence.source_branch,
        target=evidence.target_branch,
        head=evidence.head_sha,
        base=evidence.base_sha,
        merge_sha=evidence.merge_sha,
        head_tree=evidence.head_tree_sha,
        merge_tree=evidence.merge_tree_sha,
        merge_parent=evidence.merge_parent_sha,
        target_contains_merge=evidence.target_contains_merge,
        observed_at=evidence.observed_at,
    )


def checks_facts(checks: IntegrationChecks) -> dict[str, object]:
    return {
        "route_revision": checks.route_revision,
        "runs": {
            event: run.model_dump(exclude={"observed_at"}) for event, run in checks.runs.items()
        },
    }


class OrchestrationGitHubBinding:
    def __init__(
        self,
        authority: CurrentGitHubAuthority,
        github: FencedGitHubTransport,
        reviews: CurrentIndependentReview,
        workflow: GitHubWorkflowPort,
        identity: IssueIdentity,
        plan: IntegrationPlan,
        clock: Callable[[], datetime],
    ) -> None:
        self.plan = IntegrationPlan.model_validate(plan.model_dump())
        if identity.identifier != plan.issue_id:
            raise GitHubRejected("binding issue differs from approved plan")
        self.authority, self.github, self.reviews, self.workflow = (
            authority,
            github,
            reviews,
            workflow,
        )
        self.identity, self.clock = identity, clock

    def _fresh(self, at: datetime) -> None:
        if not 0 <= (self.clock() - at).total_seconds() < 30:
            raise GitHubRejected("stale or future coordinator observation")

    def _plan(self, plan: IntegrationPlan) -> None:
        if IntegrationPlan.model_validate(plan.model_dump()) != self.plan:
            raise GitHubRejected("binding cannot substitute integration plan")

    def _grant(self, action: str) -> GitHubGrant:
        p = self.plan
        grant = self.authority.current(self.identity, p.operation_id)
        pin = p.policy_pin
        if grant is None:
            raise GitHubRejected("current scoped GitHub grant unavailable")
        grant = GitHubGrant.model_validate(grant.model_dump())
        if (
            grant.identity != self.identity
            or grant.manifest
            != ManifestReference(
                batch_id=pin.batch_id, revision=pin.manifest_revision, sha256=pin.manifest_hash
            )
            or (
                grant.operation_id,
                grant.pr_number,
                grant.head_sha,
                grant.base_sha,
                grant.route.head_branch,
                grant.route.base_branch,
                grant.route_revision,
            )
            != (p.operation_id, p.pr_number, p.head, p.base, p.source, p.target, p.route_revision)
            or grant.route.kind != {"issue": "flat", "child": "child", "batch": "batch"}[p.kind]
        ):
            raise GitHubRejected("GitHub grant differs from exact orchestration plan")
        validate_grant(grant, action, self.clock())
        validate_credentials(self.github.credential_scope(), grant, action, self.clock())
        return grant

    def _permit(self, permit: IntegrationPermit, action: str) -> None:
        permit = IntegrationPermit.model_validate(permit.model_dump())
        now = self.clock()
        if (
            (permit.operation_id, permit.plan_hash, permit.action)
            != (self.plan.operation_id, self.plan.digest, action)
            or permit.actor_role == "DEV"
            or not 0 <= (now - permit.observed_at).total_seconds() < 30
            or now >= permit.expires_at
        ):
            raise GitHubRejected("exact current coordinator permit required")

    def supports_atomic_preconditions(self) -> bool:
        return self.github.supports_atomic_preconditions()

    def _pr(self, grant: GitHubGrant) -> PullRequest:
        pr = PullRequest.model_validate(self.github.pr(self.plan.pr_number).model_dump())
        validate_pr(pr, grant, self.clock())
        self._fresh(pr.observed_at)
        if pr.draft or pr.state == "closed":
            raise GitHubRejected("draft or unmerged closed PR")
        return pr

    def _source(self) -> RefObservation:
        source = RefObservation.model_validate(
            self.github.source_observation(self.plan.source).model_dump()
        )
        self._fresh(source.observed_at)
        if source.branch != self.plan.source or source.sha != self.github.branch_sha(source.branch):
            raise GitHubRejected("source observation differs from current exact ref")
        return source

    def inspect(self, plan: IntegrationPlan) -> RemoteIntegrationState:
        self._plan(plan)
        grant = self._grant("inspect")
        pr, source = self._pr(grant), self._source()
        proof = None
        if pr.state == "merged":
            evidence = SquashEvidence.model_validate(self.github.squash_evidence(pr).model_dump())
            self._fresh(evidence.observed_at)
            validate_squash(evidence, pr, self.clock())
            proof = merge_proof(plan, evidence)
        return RemoteIntegrationState(
            pr_number=pr.number,
            source=pr.head_branch,
            target=pr.base_branch,
            head=pr.head_sha,
            base=pr.base_sha,
            route_revision=pr.route_revision,
            source_sha=source.sha,
            source_generation=source.generation,
            route_changed_at=pr.route_changed_at,
            dependencies=self.github.source_dependencies(plan.source),
            merged=pr.state == "merged",
            merge=proof,
            observed_at=min(
                pr.observed_at, source.observed_at, proof.observed_at if proof else pr.observed_at
            ),
        )

    def _expected(
        self, expected: RemoteIntegrationState, pr: PullRequest, source: RefObservation
    ) -> None:
        if (
            expected.pr_number,
            expected.source,
            expected.target,
            expected.head,
            expected.base,
            expected.route_revision,
            expected.source_sha,
            expected.source_generation,
        ) != (
            pr.number,
            pr.head_branch,
            pr.base_branch,
            pr.head_sha,
            pr.base_sha,
            pr.route_revision,
            source.sha,
            source.generation,
        ):
            raise GitHubRejected("remote refs, route or source generation changed")
        self._fresh(expected.observed_at)

    def _checks(
        self, pr: PullRequest
    ) -> tuple[tuple[CIRun, ...], ReviewEvidence, IntegrationChecks]:
        runs = tuple(CIRun.model_validate(run.model_dump()) for run in self.github.checks(pr))
        review = ReviewEvidence.model_validate(self.reviews.current(pr).model_dump())
        self._fresh(review.observed_at)
        for run in runs:
            self._fresh(run.observed_at)
        validate_checks(runs, review, pr, self.clock())
        self.workflow.preflight(self._grant("inspect"), review)
        checks = IntegrationChecks(
            route_revision=pr.route_revision,
            runs={
                r.event: CIEvidence(
                    head_sha=r.head_sha,
                    base_sha=r.base_sha,
                    run_id=str(r.run_id),
                    observed_at=r.observed_at,
                    checks={job.name: "success" for job in r.jobs},
                )
                for r in runs
            },
        )
        return runs, review, checks

    def checks(self, expected: RemoteIntegrationState) -> IntegrationChecks:
        pr = self._pr(self._grant("inspect"))
        self._expected(expected, pr, self._source())
        return self._checks(pr)[2]

    def squash_if_current(
        self,
        expected: RemoteIntegrationState,
        plan: IntegrationPlan,
        permit: IntegrationPermit,
        checks: IntegrationChecks,
        review: REVRecord,
        authorize: Callable[[], None],
    ) -> MergeProof:
        self._plan(plan)
        self._permit(permit, "merge")
        if not self.supports_atomic_preconditions():
            raise GitHubRejected("serialized GitHub mutation unavailable")
        grant = self._grant("squash")
        pr, source = self._pr(grant), self._source()
        self._expected(expected, pr, source)
        runs, independent, current_checks = self._checks(pr)
        target = review.session.packet.attempt.review_target
        if (
            checks_facts(current_checks) != checks_facts(checks)
            or target is None
            or review.report.verdict != "PASS"
            or (review.report.reviewed_head_sha, review.report.reviewed_base_sha)
            != (plan.head, plan.base)
            or (independent.dev.attempt_id, independent.rev.attempt_id)
            != (
                str(target.implementation_attempt_id),
                str(review.session.lease_identity.attempt_id),
            )
            or target.implementation_session_id == review.session.packet.attempt.session_id
        ):
            raise GitHubRejected("independent review receipts or CI differ across components")
        called = False

        def boundary() -> None:
            nonlocal called
            authorize()
            self._permit(permit, "merge")
            if self._grant("squash") != grant:
                raise GitHubRejected("GitHub authority changed at merge boundary")
            # Current review/workflow evidence is re-read at the serialized boundary.
            latest_runs, latest_review, latest_checks = self._checks(pr)
            if (
                checks_facts(latest_checks) != checks_facts(checks)
                or tuple(r.model_dump(exclude={"observed_at"}) for r in latest_runs)
                != tuple(r.model_dump(exclude={"observed_at"}) for r in runs)
                or latest_review.model_dump(exclude={"observed_at"})
                != independent.model_dump(exclude={"observed_at"})
            ):
                raise GitHubRejected("review/CI/workflow changed at merge boundary")
            called = True

        merged = self.github.fenced_squash_if_current(
            pr, source, grant, runs, independent, boundary
        )
        if not called or self.github.pr(pr.number).model_dump(
            exclude={"observed_at"}
        ) != merged.model_dump(exclude={"observed_at"}):
            raise GitHubRejected("merge boundary or independent readback missing")
        validate_pr(merged, grant, self.clock())
        if merged.state != "merged":
            raise GitHubRejected("confirmed squash required")
        evidence = SquashEvidence.model_validate(self.github.squash_evidence(merged).model_dump())
        self._fresh(evidence.observed_at)
        validate_squash(evidence, merged, self.clock())
        return merge_proof(plan, evidence)

    def delete_source_if_current(
        self,
        expected: RemoteIntegrationState,
        merge: MergeProof,
        plan: IntegrationPlan,
        permit: IntegrationPermit,
        authorize: CleanupGuard,
    ) -> None:
        self._plan(plan)
        self._permit(permit, "cleanup")
        if not self.supports_atomic_preconditions():
            raise GitHubRejected("serialized GitHub mutation unavailable")
        # The coordinator's exact durable owner/fence locks cover the entire
        # destructive call, including transport errors and acknowledgement loss.
        with authorize():
            grant = self._grant("cleanup")
            pr, source = self._pr(grant), self._source()
            self._expected(expected, pr, source)
            evidence = SquashEvidence.model_validate(self.github.squash_evidence(pr).model_dump())
            self._fresh(evidence.observed_at)
            validate_squash(evidence, pr, self.clock())
            if (
                pr.state != "merged"
                or source.sha != plan.head
                or self.github.source_dependencies(plan.source)
                or merge_proof(plan, evidence).model_dump(exclude={"observed_at"})
                != merge.model_dump(exclude={"observed_at"})
            ):
                raise GitHubRejected("exact confirmed merge/source required for cleanup")
            called = False

            def boundary() -> None:
                nonlocal called
                self._permit(permit, "cleanup")
                if self._grant("cleanup") != grant:
                    raise GitHubRejected("GitHub authority changed at deletion boundary")
                called = True

            self.github.fenced_delete_source_if_current(pr, source, evidence, grant, boundary)
            after = self._source()
            if not called or after.sha is not None or after.generation != source.generation:
                raise GitHubRejected("deletion boundary, original generation or absence unverified")
