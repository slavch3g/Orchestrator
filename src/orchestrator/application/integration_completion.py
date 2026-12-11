"""Lifecycle-bound merge/cleanup orchestration. LLM-15 owns GitHub/status transports."""

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from datetime import datetime
from typing import Protocol
from uuid import uuid4

from orchestrator.domain.handoffs import DEVRecord, REVRecord, WorktreeRecord
from orchestrator.domain.integration_completion import (
    CleanupProof,
    CleanupStopProof,
    FounderDecisionRequired,
    IntegrationChecks,
    IntegrationPermit,
    IntegrationPlan,
    IntegrationRecord,
    IntegrationRejected,
    MergeProof,
    RemoteIntegrationState,
)
from orchestrator.domain.lifecycle import Lifecycle
from orchestrator.domain.policy import content_hash
from orchestrator.persistence.integration_completion import (
    IntegrationConflict,
    PostgresIntegrationStore,
)
from orchestrator.persistence.worktree_records import FileWorktreeRecords

REQUIRED_CHECKS = frozenset({"quality", "tests (3.12.16)", "tests (3.15)"})


CleanupGuard = Callable[[], AbstractContextManager[None]]


class IntegrationAuthority(Protocol):
    def current(self, plan: IntegrationPlan, action: str) -> IntegrationPermit: ...


class IntegrationGitHubPort(Protocol):
    """Authenticated LLM-15 boundary, not agent data.

    Conditional writes MUST serialize current authority and exact head/base/route/
    generation/dependency preconditions. Native head-only merge or unconditional
    delete is insufficient; implementations lacking these guarantees deny writes.
    Operation ID is the idempotency key. No HTTP/credential implementation here.
    """

    def supports_atomic_preconditions(self) -> bool: ...
    def inspect(self, plan: IntegrationPlan) -> RemoteIntegrationState: ...
    def checks(self, expected: RemoteIntegrationState) -> IntegrationChecks: ...
    def squash_if_current(
        self,
        expected: RemoteIntegrationState,
        plan: IntegrationPlan,
        permit: IntegrationPermit,
        checks: IntegrationChecks,
        review: REVRecord,
        authorize: Callable[[], None],
    ) -> MergeProof: ...
    def delete_source_if_current(
        self,
        expected: RemoteIntegrationState,
        merge: MergeProof,
        plan: IntegrationPlan,
        permit: IntegrationPermit,
        authorize: CleanupGuard,
    ) -> None: ...


class CleanupStopVerifier(Protocol):
    # Trusted internal control port: authenticate actual remote/local stop, never
    # an agent-supplied receipt or a database connection merely disappearing.
    def verify(self, record: IntegrationRecord) -> CleanupStopProof: ...


class IntegrationLocalPort(Protocol):
    def cleanup_if_current(
        self,
        plan: IntegrationPlan,
        merge: MergeProof,
        worktree: WorktreeRecord,
        authorize: CleanupGuard,
    ) -> None: ...
    def inspect(
        self, plan: IntegrationPlan, merge: MergeProof, worktree: WorktreeRecord
    ) -> CleanupProof: ...


class IntegrationStatusPort(Protocol):
    # LLM-15 must publish/read back exactly status+single Agent phase, preserving
    # Phase2/unrelated labels/content, idempotently by operation/version.
    def publish(self, record: IntegrationRecord) -> None: ...


class IntegrationCompletion:
    def __init__(
        self,
        store: PostgresIntegrationStore,
        records: FileWorktreeRecords,
        authority: IntegrationAuthority,
        github: IntegrationGitHubPort,
        local: IntegrationLocalPort,
        status: IntegrationStatusPort,
        clock: Callable[[], datetime],
    ) -> None:
        (
            self.store,
            self.records,
            self.authority,
            self.github,
            self.local,
            self.status,
            self.clock,
        ) = store, records, authority, github, local, status, clock

    def _fresh(self, at: datetime) -> None:
        if not 0 <= (self.clock() - at).total_seconds() < 30:
            raise IntegrationRejected("stale_or_future_observation")

    def _permit(self, plan: IntegrationPlan, action: str) -> IntegrationPermit:
        permit = IntegrationPermit.model_validate(self.authority.current(plan, action).model_dump())
        self._fresh(permit.observed_at)
        if (
            permit.operation_id != plan.operation_id
            or permit.plan_hash != plan.digest
            or permit.action != action
            or permit.actor_role == "DEV"
            or self.clock() >= permit.expires_at
        ):
            raise IntegrationRejected("current_exact_action_authority_required")
        return permit

    def _receipts(
        self, plan: IntegrationPlan, *, current: bool
    ) -> tuple[Lifecycle, DEVRecord, REVRecord]:
        state = self.store.validated(plan, current=current)
        if state.dev_record_id is None or state.rev_record_id is None:
            raise IntegrationRejected("trusted_receipts_missing")
        dev = self.records.read("dev", state.dev_record_id, DEVRecord)
        rev = self.records.read("reviews", state.rev_record_id, REVRecord)
        if (
            content_hash(dev.model_dump(mode="json")) != state.dev_digest
            or content_hash(rev.model_dump(mode="json")) != state.rev_digest
            or rev.session != state.session
            or rev.report.verdict != "PASS"
            or rev.report.dev_record_id != dev.record_id
            or (
                dev.report.candidate_sha,
                rev.report.reviewed_head_sha,
                rev.report.reviewed_base_sha,
            )
            != (plan.head, plan.head, plan.base)
            or dev.session.lease_identity.attempt_id == rev.session.lease_identity.attempt_id
            or dev.session.packet.attempt.session_id == rev.session.packet.attempt.session_id
        ):
            raise IntegrationRejected("substituted_or_self_approved_review")
        task = state.session.packet.task_data
        if task.mode == "autonomous" and (
            task.topology != "flat"
            or task.risk != "low"
            or task.child_issue_ids
            or state.session.packet.attempt.reasoning in {"max", "ultra"}
        ):
            raise IntegrationRejected("unsupported_autonomous_task_do_not_flatten")
        if plan.kind == "child":
            if (
                task.mode != "supervised"
                or task.topology != "nested"
                or task.parent_issue_id is None
                or not plan.target.startswith(task.parent_issue_id.lower() + "-")
            ):
                raise IntegrationRejected("supervised_child_requires_approved_parent")
        elif task.topology != "flat":
            raise IntegrationRejected("nested_task_cannot_be_flattened")
        if plan.kind != "batch" and dev.session.worktree.branch != plan.source:
            raise IntegrationRejected("source_worktree_binding")
        return state, dev, rev

    def _remote(self, plan: IntegrationPlan) -> RemoteIntegrationState:
        value = RemoteIntegrationState.model_validate(self.github.inspect(plan).model_dump())
        self._fresh(value.observed_at)
        if (
            value.pr_number,
            value.source,
            value.target,
            value.head,
            value.base,
            value.route_revision,
        ) != (plan.pr_number, plan.source, plan.target, plan.head, plan.base, plan.route_revision):
            raise IntegrationRejected("remote_head_base_or_route_changed")
        return value

    def _merge_proof(self, plan: IntegrationPlan, proof: MergeProof) -> MergeProof:
        proof = MergeProof.model_validate(proof.model_dump())
        self._fresh(proof.observed_at)
        if (
            (
                proof.operation_id,
                proof.pr_number,
                proof.source,
                proof.target,
                proof.head,
                proof.base,
            )
            != (plan.operation_id, plan.pr_number, plan.source, plan.target, plan.head, plan.base)
            or proof.merge_parent != plan.base
            or proof.head_tree != proof.merge_tree
            or not proof.target_contains_merge
        ):
            raise IntegrationRejected("squash_content_or_provenance_mismatch")
        return proof

    def _save(self, old: IntegrationRecord, **values: object) -> IntegrationRecord:
        return self.store.save(old, old.model_copy(update={"version": old.version + 1, **values}))

    def run(
        self, plan: IntegrationPlan, *, cleanup_verifier: CleanupStopVerifier | None = None
    ) -> IntegrationRecord:
        plan = IntegrationPlan.model_validate(plan.model_dump())
        try:
            record = self.store.get(plan.operation_id)
        except IntegrationRejected as exc:
            if str(exc) != "integration_missing":
                raise
            self._permit(plan, "merge")
            self._receipts(plan, current=True)
            record = self.store.reserve(plan)
        if record.plan != plan:
            raise IntegrationRejected("operation_id_plan_conflict")
        if record.phase == "done":
            self.status.publish(record)
            return record  # Historical completion, no new branch action.
        if record.cleanup_state != "idle":
            if cleanup_verifier is None:
                return record  # An active or orphaned owner is never a retry grant.
            self._permit(plan, "recover")
            try:
                record = self.store.quarantine_cleanup(record)
                stop_proof = cleanup_verifier.verify(record)
                self._permit(plan, "recover")
                record = self.store.reconcile_cleanup(record, stop_proof)
            except IntegrationConflict:
                return self.store.get(plan.operation_id)
        try:
            self.status.publish(record)
            if record.merge is None:
                remote = self._remote(plan)
                if record.merge_requested:
                    if not remote.merged or remote.merge is None:
                        raise IntegrationRejected("merge_ack_unknown_reconcile_only")
                    proof = self._merge_proof(plan, remote.merge)
                else:
                    permit = self._permit(plan, "merge")
                    _, _, review = self._receipts(plan, current=True)
                    checks = IntegrationChecks.model_validate(
                        self.github.checks(remote).model_dump()
                    )
                    if (
                        remote.merged
                        or remote.source_sha != plan.head
                        or checks.route_revision != plan.route_revision
                        or set(checks.runs) != {"push", "pull_request"}
                        or len({run.run_id for run in checks.runs.values()}) != 2
                        or review.accepted_at < remote.route_changed_at
                    ):
                        raise IntegrationRejected("stale_independent_review_or_route")
                    for run in checks.runs.values():
                        self._fresh(run.observed_at)
                        if (
                            (run.head_sha, run.base_sha) != (plan.head, plan.base)
                            or not REQUIRED_CHECKS <= set(run.checks)
                            or any(v != "success" for v in run.checks.values())
                        ):
                            raise IntegrationRejected("fresh_exact_deterministic_CI_required")
                    if not self.github.supports_atomic_preconditions():
                        raise IntegrationRejected("atomic_merge_preconditions_unavailable")
                    record = self._save(
                        record,
                        phase="merging",
                        merge_requested=True,
                        source_generation=remote.source_generation,
                        error=None,
                    )

                    def authorize_merge() -> None:
                        self._fresh(remote.observed_at)
                        for run in checks.runs.values():
                            self._fresh(run.observed_at)
                        self._permit(plan, "merge")
                        self._receipts(plan, current=True)

                    authorize_merge()
                    proof = self._merge_proof(
                        plan,
                        self.github.squash_if_current(
                            remote, plan, permit, checks, review, authorize_merge
                        ),
                    )
                record = self._save(record, phase="merged", merge=proof, error=None)
            assert record.merge is not None
            record = self.store.claim_cleanup(record, uuid4())
            assert record.merge is not None
            self.status.publish(record)
            permit = self._permit(plan, "cleanup")
            _, dev, _ = self._receipts(plan, current=False)

            @contextmanager
            def authorize_cleanup() -> Iterator[None]:
                with self.store.cleanup_mutation(record):
                    self._permit(plan, "cleanup")
                    yield

            remote = self._remote(plan)
            if not remote.merged or remote.merge is None:
                raise IntegrationRejected("confirmed_merge_required_before_cleanup")
            self._merge_proof(plan, remote.merge)
            if remote.dependencies:
                raise IntegrationRejected("live_source_dependencies")
            if remote.source_sha is not None:
                if (
                    remote.source_sha != plan.head
                    or remote.source_generation != record.source_generation
                ):
                    raise IntegrationRejected("remote_source_replaced_preserve")
                if not self.github.supports_atomic_preconditions():
                    raise IntegrationRejected("conditional_delete_unavailable")
                self.github.delete_source_if_current(
                    remote, record.merge, plan, permit, authorize_cleanup
                )
            after = self._remote(plan)
            if after.source_sha is not None:
                raise IntegrationRejected("remote_absence_not_verified")
            self.local.cleanup_if_current(
                plan, record.merge, dev.session.worktree, authorize_cleanup
            )
            local = CleanupProof.model_validate(
                self.local.inspect(plan, record.merge, dev.session.worktree).model_dump()
            )
            self._fresh(local.observed_at)
            final = self._remote(plan)
            if final.merge is None:
                raise IntegrationRejected("final_merge_proof_missing")
            self._merge_proof(plan, final.merge)
            if (
                final.source_sha is not None
                or final.dependencies
                or not all((local.local_absent, local.tracking_absent, local.target_preserved))
            ):
                raise IntegrationRejected("cleanup_not_verified")
            cleanup_proof = local.model_copy(update={"remote_absent": True})
            record = self.store.save(
                record,
                record.model_copy(
                    update={
                        "version": record.version + 1,
                        "phase": "done",
                        "cleanup": cleanup_proof,
                        "error": None,
                        "cleanup_owner": None,
                        "cleanup_state": "idle",
                    }
                ),
                ownership_transition="complete",
            )
        except IntegrationConflict:
            return self.store.get(plan.operation_id)  # Competing owner: inspection only.
        except Exception as exc:
            try:
                record = self._save(
                    record,
                    phase="blocked",
                    error=type(exc).__name__,
                    founder_decision=isinstance(exc, FounderDecisionRequired),
                )
            except IntegrationConflict:
                return self.store.get(plan.operation_id)
        self.status.publish(record)
        return record
