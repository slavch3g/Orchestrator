"""GitHub facts to authoritative issue history, then LLM-55 persisted sync."""

from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from orchestrator.application.github import GitHubRejected, fresh, validate_route
from orchestrator.application.linear_sync import (
    canonical_projection,
    desired_state,
    validate_history,
)
from orchestrator.domain.github import CleanupEvidence, GitHubGrant, ReviewEvidence, SquashEvidence
from orchestrator.domain.intake import ORCHESTRATOR_PROJECT, ORCHESTRATOR_REPOSITORY
from orchestrator.domain.linear_sync import (
    AttemptRecord,
    AuthorizedIssueProjection,
    IntegrationEvidence,
    IssueProjection,
    SyncResult,
)
from orchestrator.integrations.github import CurrentGitHubAuthority
from orchestrator.integrations.linear_sync import CurrentSyncRecords, LinearSyncAdapter


class WorkflowRecordsWriter(Protocol):
    def compare_and_record(
        self, expected: AuthorizedIssueProjection, projection: IssueProjection, grant: GitHubGrant
    ) -> bool:
        """Trusted durable CAS/audit fact recording, never an agent authorization write."""
        ...


class SyncGitHubWorkflow:
    def __init__(
        self,
        source: CurrentSyncRecords,
        writer: WorkflowRecordsWriter,
        sync: LinearSyncAdapter,
        clock: Callable[[], datetime],
        authority: CurrentGitHubAuthority,
    ) -> None:
        self._source, self._writer, self._sync, self._clock = source, writer, sync, clock
        self._authority = authority

    def _current(self, grant: GitHubGrant) -> AuthorizedIssueProjection:
        current = self._source.current(grant.identity)
        if current is None:
            raise GitHubRejected("current workflow records unavailable")
        permission = current.grant
        if (
            permission.identity != grant.identity
            or permission.manifest != grant.manifest
            or permission.project_id != ORCHESTRATOR_PROJECT
            or permission.repository != ORCHESTRATOR_REPOSITORY
            or not permission.allow_sync
            or not permission.valid_from <= self._clock() < permission.expires_at
        ):
            raise GitHubRejected("current scoped workflow synchronization authority required")
        return current

    def preflight(self, grant: GitHubGrant, review: ReviewEvidence) -> None:
        current = self._current(grant)
        validate_route(grant.route, grant.identity.identifier)
        if (
            not review.independent
            or review.verdict != "PASS"
            or (
                review.repository,
                review.pr_number,
                review.head_branch,
                review.base_branch,
                review.route_revision,
            )
            != (
                grant.repository,
                grant.pr_number,
                grant.route.head_branch,
                grant.route.base_branch,
                grant.route_revision,
            )
        ):
            raise GitHubRejected("workflow review scope/verdict mismatch")
        if self._sync.verify_synchronized(grant.identity, grant.manifest) != current:
            raise GitHubRejected("workflow/synchronization authority changed")
        if (
            current.projection.pending_decision_id is not None
            or current.projection.pending_decision
        ):
            raise GitHubRejected("unresolved founder decision blocks integration")
        records = {a.attempt_id: a for a in canonical_projection(current.projection).attempts}
        if (
            records.get(review.dev.attempt_id) != review.dev
            or records.get(review.rev.attempt_id) != review.rev
        ):
            raise GitHubRejected("review records do not match authoritative issue history")
        proof = current.projection.integration
        if (
            proof is None
            or not all((proof.acceptance_passed, proof.ci_passed, proof.independent_rev_passed))
            or (proof.head_sha, proof.base_sha, proof.dev_attempt_id, proof.rev_attempt_id)
            != (grant.head_sha, grant.base_sha, review.dev.attempt_id, review.rev.attempt_id)
        ):
            raise GitHubRejected("confirmed exact-candidate workflow verification required")

    def _publish(
        self,
        current: AuthorizedIssueProjection,
        proposed: IssueProjection,
        grant: GitHubGrant,
        *,
        recovery: bool = False,
        final: CleanupEvidence | None = None,
    ) -> SyncResult:
        proposed = canonical_projection(proposed)
        old = canonical_projection(current.projection)
        validate_history(old, proposed)
        status, _ = desired_state(proposed)
        if status == "Done":
            if final is None:
                if proposed != old:
                    raise GitHubRejected("fresh final cleanup evidence required before Done")
                # No projection write from cached completion. Explicit recovery or
                # cleanup_finished supplies final scoped verification for writes.
                self._sync.verify_synchronized(grant.identity, grant.manifest)
                return SyncResult(
                    changed=False,
                    status="Done",
                    phase=None,
                    observed_content_sha256=current.grant.approved_content_sha256,
                    manifest_refresh_required=False,
                )
            self._validate_final(grant, final, "recover" if recovery else "cleanup")
        if proposed != old:
            if self._current(grant) != current or not self._writer.compare_and_record(
                current, proposed, grant
            ):
                raise GitHubRejected(
                    "workflow history changed; verified GitHub fact remains pending reconciliation"
                )
        if recovery:
            return self._sync.recover(grant.identity, grant.manifest)
        return self._sync.reconcile(grant.identity, grant.manifest)

    def merged(
        self, grant: GitHubGrant, merge: SquashEvidence, review: ReviewEvidence
    ) -> SyncResult:
        self.preflight(grant, review)
        fresh(merge.observed_at, self._clock())
        if (
            (
                merge.repository,
                merge.pr_number,
                merge.source_branch,
                merge.target_branch,
                merge.head_sha,
                merge.base_sha,
            )
            != (
                grant.repository,
                grant.pr_number,
                grant.route.head_branch,
                grant.route.base_branch,
                grant.head_sha,
                grant.base_sha,
            )
            or merge.merge_parent_sha != grant.base_sha
            or merge.head_tree_sha != merge.merge_tree_sha
            or not merge.target_contains_merge
        ):
            raise GitHubRejected("workflow squash provenance mismatch")
        current = self._current(grant)
        old = canonical_projection(current.projection)
        proof = old.integration
        expected = (merge.head_sha, merge.base_sha, merge.merge_sha)
        if proof is not None and (proof.head_sha, proof.base_sha, proof.merge_sha) == expected:
            return self._publish(current, old, grant)
        if "squash" not in grant.actions or grant.actor_role not in {"REV", "CONTROL"}:
            raise GitHubRejected("unrecorded merge requires authorized REV/control provenance")
        proof = IntegrationEvidence(
            head_sha=merge.head_sha,
            base_sha=merge.base_sha,
            merge_sha=merge.merge_sha,
            acceptance_passed=True,
            ci_passed=True,
            independent_rev_passed=True,
            merge_authorized=True,
            dev_attempt_id=review.dev.attempt_id,
            rev_attempt_id=review.rev.attempt_id,
        )
        proposed = old.model_copy(
            update={
                "revision": old.revision + 1,
                "stage": "merged",
                "integration": proof,
                "cleanup_activity": "pending",
            }
        )
        return self._publish(current, proposed, grant)

    def recover(self, grant: GitHubGrant, evidence: CleanupEvidence) -> SyncResult:
        """Replay only durable facts; no merge/cleanup intent or authorization creation."""
        from orchestrator.application.github import validate_grant

        validate_grant(grant, "recover", self._clock())
        self._merge_scope(grant, evidence.merge)
        if self._authority.current(grant.identity, grant.operation_id) != grant:
            raise GitHubRejected("recovery authority changed")
        current = self._current(grant)
        if not current.grant.allow_recovery:
            raise GitHubRejected("explicit current metadata recovery authority required")
        old = canonical_projection(current.projection)
        proof = old.integration
        merge = evidence.merge
        if (
            old.stage != "merged"
            or proof is None
            or not proof.merged()
            or (proof.head_sha, proof.base_sha, proof.merge_sha)
            != (merge.head_sha, merge.base_sha, merge.merge_sha)
            or old.pending_decision_id is not None
            or old.pending_decision
        ):
            raise GitHubRejected("recovery requires exact already-recorded merge facts")
        if (
            proof.cleanup_attempt_id is not None
            and proof.cleanup_attempt_id != grant.cleanup_attempt_id
        ):
            raise GitHubRejected("recovery cleanup attempt mismatch")
        desired_state(old)
        if proof.complete():
            if proof.cleanup_attempt_id != grant.cleanup_attempt_id:
                raise GitHubRejected("recovery cleanup attempt mismatch")
            if evidence.remote_verified_absent and evidence.local_verified_absent:
                self._validate_final(grant, evidence, "recover")
            else:
                invalidated = old.model_copy(
                    update={
                        "revision": old.revision + 1,
                        "cleanup_activity": "blocked",
                        "integration": proof.model_copy(
                            update={
                                "remote_cleanup_verified": False,
                                "local_cleanup_verified": False,
                            }
                        ),
                    }
                )
                return self._publish(current, invalidated, grant, recovery=True)
        # Reconciliation rechecks persisted history and mirror integrity, fencing
        # old pending writers. Changed acceptance still requires explicit refresh.
        return self._sync.recover(grant.identity, grant.manifest)

    def _merge_scope(self, grant: GitHubGrant, merge: SquashEvidence) -> None:
        fresh(merge.observed_at, self._clock())
        if (
            (
                merge.repository,
                merge.pr_number,
                merge.source_branch,
                merge.target_branch,
                merge.head_sha,
                merge.base_sha,
            )
            != (
                grant.repository,
                grant.pr_number,
                grant.route.head_branch,
                grant.route.base_branch,
                grant.head_sha,
                grant.base_sha,
            )
            or merge.merge_parent_sha != grant.base_sha
            or merge.head_tree_sha != merge.merge_tree_sha
            or not merge.target_contains_merge
        ):
            raise GitHubRejected("final workflow merge scope/provenance mismatch")

    def _validate_final(
        self, grant: GitHubGrant, evidence: CleanupEvidence, action: str = "cleanup"
    ) -> None:
        from orchestrator.application.github import validate_grant

        self._merge_scope(grant, evidence.merge)
        if evidence.final_verified_at is None or (
            evidence.operation_id,
            evidence.manifest,
            evidence.cleanup_attempt_id,
        ) != (grant.operation_id, grant.manifest, grant.cleanup_attempt_id):
            raise GitHubRejected("fresh final scoped cleanup evidence required")
        fresh(evidence.final_verified_at, self._clock())
        validate_grant(grant, action, self._clock())
        if self._authority.current(grant.identity, grant.operation_id) != grant:
            raise GitHubRejected("final cleanup authority changed")
        if not (evidence.remote_verified_absent and evidence.local_verified_absent):
            raise GitHubRejected("final cleanup absence not verified")

    def cleanup_started(self, grant: GitHubGrant, merge: SquashEvidence) -> tuple[bool, SyncResult]:
        current = self._current(grant)
        old = canonical_projection(current.projection)
        proof = old.integration
        if proof is None or (proof.head_sha, proof.base_sha, proof.merge_sha) != (
            merge.head_sha,
            merge.base_sha,
            merge.merge_sha,
        ):
            raise GitHubRejected("cleanup must bind recorded integrated candidate")
        existing = next((a for a in old.attempts if a.attempt_id == grant.cleanup_attempt_id), None)
        if existing is not None:
            if (
                existing.operation != "cleanup"
                or existing.role != grant.cleanup_role
                or (existing.candidate_sha, existing.base_sha, existing.merge_sha)
                != (merge.head_sha, merge.base_sha, merge.merge_sha)
            ):
                raise GitHubRejected("cleanup attempt identity/scope mismatch")
            if existing.outcome not in {None, "passed"}:
                raise GitHubRejected("failed cleanup requires a fresh authorized bounded attempt")
            return existing.outcome is None, self._publish(current, old, grant)
        record = AttemptRecord(
            attempt_id=grant.cleanup_attempt_id,
            revision=1,
            role=grant.cleanup_role,
            operation="cleanup",
            correction=grant.correction,
            candidate_sha=merge.head_sha,
            base_sha=merge.base_sha,
            merge_sha=merge.merge_sha,
        )
        proposed = old.model_copy(
            update={
                "revision": old.revision + 1,
                "stage": "merged",
                "cleanup_activity": "active",
                "attempts": (*old.attempts, record),
                "integration": proof.model_copy(
                    update={"cleanup_attempt_id": record.attempt_id, "cleanup_logged": False}
                ),
            }
        )
        return True, self._publish(current, proposed, grant)

    def cleanup_finished(self, grant: GitHubGrant, evidence: CleanupEvidence) -> SyncResult:
        current = self._current(grant)
        old = canonical_projection(current.projection)
        proof = old.integration
        if proof is None or (proof.head_sha, proof.base_sha, proof.merge_sha) != (
            evidence.merge.head_sha,
            evidence.merge.base_sha,
            evidence.merge.merge_sha,
        ):
            raise GitHubRejected("cleanup result scope mismatch")
        record = next((a for a in old.attempts if a.attempt_id == grant.cleanup_attempt_id), None)
        if record is None:
            raise GitHubRejected("recorded cleanup intent required")
        passed = evidence.remote_verified_absent and evidence.local_verified_absent
        if passed:
            self._validate_final(grant, evidence)
        outcome = "passed" if passed else "failed"
        if record.outcome is not None:
            if record.outcome != outcome:
                if record.outcome != "passed" or passed:
                    raise GitHubRejected("terminal cleanup outcome cannot be rewritten")
                invalidated = old.model_copy(
                    update={
                        "revision": old.revision + 1,
                        "cleanup_activity": "blocked",
                        "integration": proof.model_copy(
                            update={
                                "remote_cleanup_verified": False,
                                "local_cleanup_verified": False,
                            }
                        ),
                    }
                )
                return self._publish(current, invalidated, grant)
            return self._publish(current, old, grant, final=evidence if passed else None)
        # No worker timing/model was supplied by these workflow ports. Preserve
        # unknown measurement rather than manufacturing duration from status.
        finished = record.model_copy(
            update={
                "revision": record.revision + 1,
                "outcome": outcome,
                "evidence": (
                    *record.evidence,
                    evidence.checkpoint,
                    f"Observed remote absent={evidence.observed_remote_absent}; "
                    f"local absent={evidence.observed_local_absent}; "
                    f"final scoped verification={evidence.final_verified_at}",
                ),
            }
        )
        proposed = old.model_copy(
            update={
                "revision": old.revision + 1,
                "stage": "merged",
                "cleanup_activity": "pending" if passed else "blocked",
                "attempts": tuple(
                    finished if a.attempt_id == record.attempt_id else a for a in old.attempts
                ),
                "integration": proof.model_copy(
                    update={
                        "remote_cleanup_verified": evidence.remote_verified_absent,
                        "local_cleanup_verified": evidence.local_verified_absent,
                        "cleanup_logged": True,
                        "cleanup_attempt_id": record.attempt_id,
                    }
                ),
            }
        )
        return self._publish(current, proposed, grant, final=evidence if passed else None)
