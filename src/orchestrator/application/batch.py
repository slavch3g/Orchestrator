"""Explicit batch coordination through existing LLM-13 and LLM-15 gates only."""

from contextlib import AbstractContextManager
from typing import Any, Protocol
from uuid import UUID, uuid4

from orchestrator.application.github import REQUIRED_JOBS
from orchestrator.application.leases import StopVerifier
from orchestrator.application.lifecycle import CIVerifier, CorrectionLifecycle
from orchestrator.application.linear_sync import MANAGED_MARKER, SyncConflict
from orchestrator.application.worktree_handoffs import PacketContext
from orchestrator.domain.authorization import ApprovedManifest
from orchestrator.domain.batch import (
    BatchFailure,
    BatchNotFound,
    BatchRejected,
    BatchRun,
    BatchTargetGuard,
)
from orchestrator.domain.control import ManifestDraft
from orchestrator.domain.intake import (
    IntakeManifest,
    IntakeTask,
    IssueIdentity,
    LinearIssue,
)
from orchestrator.domain.integration_completion import IntegrationRecord, MergeProof
from orchestrator.domain.jobs import CheckpointSpec, JobRecord, QueueUnavailable
from orchestrator.domain.lifecycle import CIEvidence, PreparationIntent, ReceiptStopConflict
from orchestrator.domain.scheduler import BoundaryEvidence
from orchestrator.domain.supervisor import SupervisorPlan
from orchestrator.integrations.git_batch import GitBatchStartup
from orchestrator.integrations.linear_intake import IntakeRejected, LinearIntakeAdapter
from orchestrator.integrations.linear_sync import LinearSyncAdapter


class BatchStore(Protocol):
    def create(self, batch_id: UUID) -> BatchRun: ...
    def get(self, batch_id: UUID) -> BatchRun: ...
    def events_after(self, batch_id: UUID, version: int) -> tuple[BatchRun, ...]: ...
    def context(self, batch_id: UUID) -> tuple[ApprovedManifest, SupervisorPlan, BatchRun]: ...
    def ready(self, batch_id: UUID, version: int, observed_head: str) -> BatchRun: ...
    def select(
        self, batch_id: UUID, version: int, eligible: tuple[str, ...], observed_head: str
    ) -> BatchRun: ...
    def record_failure(self, batch_id: UUID, version: int, lifecycle_id: UUID) -> BatchRun: ...
    def acknowledge_sync(self, batch_id: UUID, version: int, issue_id: str) -> BatchRun: ...
    def enqueue(
        self,
        batch_id: UUID,
        version: int,
        role: str,
        operation_id: UUID,
        seconds: float,
        target_guard: BatchTargetGuard,
    ) -> JobRecord: ...
    def reserve(
        self, batch_id: UUID, intent: PreparationIntent, *, startup: GitBatchStartup | None = None
    ) -> BatchRun: ...
    def integration(self, operation: UUID) -> IntegrationRecord: ...
    def complete(
        self,
        batch_id: UUID,
        version: int,
        operation: UUID,
        ci: CIEvidence,
        target_guard: BatchTargetGuard,
    ) -> BatchRun: ...
    def checkpoint(
        self, batch_id: UUID, version: int, checkpoint: CheckpointSpec | None, reason: str
    ) -> BatchRun: ...
    def resume(self, batch_id: UUID, version: int, observed_head: str) -> BatchRun: ...


class BatchBranches(Protocol):
    def ensure(self, branch: str, anchor: str) -> str: ...
    def head(self, branch: str) -> str: ...
    def guard_startup(
        self, batch_id: UUID, expected: str, attempt_id: UUID
    ) -> AbstractContextManager[GitBatchStartup]: ...
    def guard_head(self, branch: str, expected: str) -> AbstractContextManager[None]:
        """Verify and hold the exact target until the guarded operation finishes."""
        ...


class BatchCoordinator:
    def __init__(
        self,
        store: BatchStore,
        branches: BatchBranches,
        intake: LinearIntakeAdapter,
        lifecycle: CorrectionLifecycle,
        sync: LinearSyncAdapter,
        ci: CIVerifier,
    ) -> None:
        self.store, self.branches, self.intake = store, branches, intake
        self.lifecycle, self.sync, self.ci = lifecycle, sync, ci

    def open(self, batch_id: UUID) -> BatchRun:
        run = self.store.create(batch_id)  # Durable intent precedes branch action.
        if run.state == "PREPARING":
            head = self.branches.ensure(run.branch, run.anchor_sha)
            return self.store.ready(batch_id, run.version, head)
        self._head(run)
        return run

    def events_after(self, batch_id: UUID, version: int) -> tuple[BatchRun, ...]:
        """Project persisted batch events without triggering work."""
        return self.store.events_after(batch_id, version)

    def _head(self, run: BatchRun) -> str:
        head = self.branches.head(run.branch)
        if head != run.head_sha:
            raise BatchRejected("batch branch changed outside validated integration")
        if run.head_ci is not None:
            ci = self.ci.observe("batch", head, run.head_ci.base_sha)
            self._ci(ci, head, run.head_ci.base_sha)
        return head

    def _ci(self, ci: CIEvidence, head: str, base: str) -> None:
        now = self.lifecycle.handoffs.authoritative_now()
        if (
            ci.head_sha != head
            or ci.base_sha != base
            or set(ci.checks) != REQUIRED_JOBS
            or any(v != "success" for v in ci.checks.values())
            or not 0 <= (now - ci.observed_at).total_seconds() < 60
        ):
            raise BatchRejected("fresh exact required batch CI missing")

    def _completed_merge(self, run: BatchRun, task: IntakeTask) -> MergeProof:
        identifier = task.identity.identifier
        if identifier not in run.completed:
            raise BatchRejected("trusted batch completion required")
        operation = run.operations[run.completed.index(identifier)]
        record = self.store.integration(operation)
        if record.merge is None or record.plan.issue_id != identifier:
            raise BatchRejected("trusted exact merge required for synchronization")
        return record.merge

    def _completed_requirements(
        self,
        run: BatchRun,
        manifest: IntakeManifest,
        task: IntakeTask,
        expected_issue: LinearIssue | None = None,
    ) -> str:
        issue = self.intake.read_approved_issue(manifest, task)
        if (issue.state, issue.state_type) != ("Done", "completed") or (
            expected_issue is not None and issue != expected_issue
        ):
            raise SyncConflict("completed issue state or scope readback changed")
        return self.sync.verify_completed_requirements(
            task,
            run.reference,
            merge=self._completed_merge(run, task),
            rule=manifest.issue_content_rule,
            expected_issue=issue,
        )

    def _failed_requirements(
        self,
        manifest: IntakeManifest,
        task: IntakeTask,
        failure: BatchFailure,
        expected_issue: LinearIssue | None = None,
    ) -> str:
        issue = self.intake.read_approved_issue(manifest, task)
        if (issue.state, issue.state_type) != ("In Progress", "started") or (
            expected_issue is not None and issue != expected_issue
        ):
            raise SyncConflict("failed issue state or scope readback changed")
        return self.sync.verify_failed_requirements(
            task,
            manifest.reference,
            failure=failure,
            rule=manifest.issue_content_rule,
            expected_issue=issue,
        )

    def _verify_acknowledged_history(self, run: BatchRun, manifest: IntakeManifest) -> None:
        if run.sync_pending is not None:
            raise BatchRejected("batch not ready: completion synchronization is pending")
        failures = {failure.issue_id: failure for failure in run.failures}
        for task in manifest.tasks:
            identifier = task.identity.identifier
            if identifier in run.completed:
                self._completed_requirements(run, manifest, task)
            elif identifier in failures:
                self._failed_requirements(manifest, task, failures[identifier])

    def _active_requirements(
        self,
        manifest: IntakeManifest,
        task: IntakeTask,
        issue: LinearIssue,
    ) -> str:
        if (issue.state, issue.state_type) not in {
            ("Backlog", "backlog"),
            ("Todo", "unstarted"),
            ("In Progress", "started"),
            ("In Review", "started"),
        }:
            raise SyncConflict("selected issue is no longer in an eligible workflow state")
        return self.sync.verify_active_requirements(
            task,
            manifest.reference,
            issue,
            rule=manifest.issue_content_rule,
        )

    def verify_worker_requirements(
        self, draft: ManifestDraft, issues: tuple[LinearIssue, ...]
    ) -> tuple[tuple[LinearIssue, ...], frozenset[IssueIdentity]]:
        try:
            self.store.get(draft.batch_id)
        except BatchNotFound:
            return issues, frozenset()
        _, _, run = self.store.context(draft.batch_id)
        self._head(run)
        manifest = self.intake._current(run.reference)
        if (
            run.sync_pending is not None
            or manifest.issue_content_rule != draft.issue_content_rule
            or manifest.tasks != draft.tasks
            or run.anchor_sha != draft.base_sha
        ):
            raise BatchRejected("current synchronized batch approval required for reconnect")
        task_by_identity = {task.identity: task for task in manifest.tasks}
        verified = []
        completed = set()
        failures = {failure.issue_id: failure for failure in run.failures}
        for issue in issues:
            task = task_by_identity.get(issue.identity)
            if task is None:
                verified.append(issue)
                continue
            if issue.identity.identifier in run.completed:
                description = self._completed_requirements(run, manifest, task, issue)
                completed.add(issue.identity)
            elif issue.identity.identifier in failures:
                description = self._failed_requirements(
                    manifest, task, failures[issue.identity.identifier], issue
                )
            elif issue.state_type == "completed" or issue.state == "Done":
                raise BatchRejected("trusted batch completion required for reconnect")
            elif (
                MANAGED_MARKER in issue.description or issue.identity.identifier == run.active_issue
            ):
                # A new active issue can still have its initial untouched content.
                description = self._active_requirements(manifest, task, issue)
            else:
                description = issue.description
            verified.append(issue.model_copy(update={"description": description}))
        if {identity.identifier for identity in completed} != set(run.completed):
            raise BatchRejected("incomplete verified batch history")
        if (
            self.store.context(draft.batch_id)[2] != run
            or self.intake._current(run.reference) != manifest
        ):
            raise BatchRejected("batch authority changed during reconnect")
        self._head(run)
        return tuple(verified), frozenset(completed)

    def select(self, batch_id: UUID) -> BatchRun:
        _, plan, run = self.store.context(batch_id)
        head = self._head(run)
        with self.branches.guard_head(run.branch, head):
            eligible = []
            manifest = self.intake._current(run.reference)
            self._verify_acknowledged_history(run, manifest)
            identities = {t.identity.identifier: t.identity for t in manifest.tasks}
            failed = {failure.issue_id for failure in run.failures}
            for task in plan.ordered_tasks:
                identifier = task.input.snapshot.issue_id
                if identifier in run.completed or identifier in failed:
                    continue
                try:
                    self.intake.intake(run.reference, identities[identifier])
                except IntakeRejected:
                    continue  # Eligible independent work may proceed, never inject new work.
                eligible.append(identifier)
            return self.store.select(batch_id, run.version, tuple(eligible), head)

    def enqueue(self, batch_id: UUID, role: str, operation_id: UUID, seconds: float) -> JobRecord:
        _, _, run = self.store.context(batch_id)
        self._head(run)
        self._verify_selected_requirements(run)
        return self.store.enqueue(
            batch_id, run.version, role, operation_id, seconds, self.branches.guard_head
        )

    def _verify_selected_requirements(self, run: BatchRun) -> None:
        if run.state != "ACTIVE" or run.active_issue is None or run.sync_pending is not None:
            raise BatchRejected("current synchronized selected task required")
        manifest = self.intake._current(run.reference)
        self._verify_acknowledged_history(run, manifest)
        task = next(
            (task for task in manifest.tasks if task.identity.identifier == run.active_issue),
            None,
        )
        if task is None:
            raise BatchRejected("selected task missing from approved scope")
        issue = self.intake.read_approved_issue(manifest, task)
        self._active_requirements(manifest, task, issue)
        self.intake.require_unchanged(manifest)

    def prepare(
        self, batch_id: UUID, lifecycle_id: UUID, context: PacketContext, version: int = 0
    ) -> None:
        m, plan, run = self.store.context(batch_id)
        self._head(run)
        task = next(
            (
                t.input.snapshot
                for t in plan.ordered_tasks
                if t.input.snapshot.issue_id == run.active_issue
            ),
            None,
        )
        if (
            run.state != "ACTIVE"
            or run.sync_pending
            or context.manifest != m
            or context.task != task
            or context.packet.base_sha != run.head_sha
        ):
            raise BatchRejected("current exact selected packet required")
        old = self.lifecycle.store.find(batch_id, context.task.issue_id)
        if old is not None and old.corrections > plan.request.max_corrections:
            raise BatchRejected("approved shared correction allowance exhausted")
        self._verify_selected_requirements(run)
        self.lifecycle.prepare_attempt(lifecycle_id, context, version=version)

    async def dispatch(self, batch_id: UUID, attempt_id: UUID, evidence: BoundaryEvidence) -> Any:
        _, _, run = self.store.context(batch_id)
        self._head(run)
        intent = self.lifecycle.store.get_preparation(attempt_id)
        if intent.packet.attempt.policy_pin.batch_id != batch_id:
            raise BatchRejected("preparation does not bind receiving batch")
        reserved = None
        try:
            with self.branches.guard_startup(batch_id, run.head_sha, attempt_id) as startup:
                self.lifecycle.require_startup(intent, startup, before_reservation=True)
                self._verify_selected_requirements(run)
                # Commit the permanent hold before any external startup action.
                try:
                    reserved = self.store.reserve(batch_id, intent, startup=startup)
                except QueueUnavailable as exc:
                    self.lifecycle.quarantine_uncertain_startup(intent, exc)
                    raise
                return await self.lifecycle.dispatch_prepared(attempt_id, evidence, startup=startup)
        except Exception:
            if reserved is not None:
                # Unknown external outcomes keep the task and full time hold. The
                # existing lifecycle/lease verifier owns process stop and recovery.
                self.store.checkpoint(
                    batch_id,
                    reserved.version,
                    None,
                    "dispatch requires existing lifecycle reconciliation",
                )
            raise

    def defer_stale_selection(self, batch_id: UUID) -> BatchRun:
        """Retain the selected issue and holds when fresh intake or the ref no longer agrees."""
        _, _, run = self.store.context(batch_id)
        if run.state != "ACTIVE" or run.active_issue is None:
            raise BatchRejected("an active selection is required for deferral")
        try:
            self._head(run)
            self._verify_selected_requirements(run)
        except (BatchRejected, IntakeRejected, SyncConflict):
            return self.store.checkpoint(
                batch_id, run.version, None, "selection_revalidation_failed"
            )
        raise BatchRejected("selection is current")

    def reconcile_attempt(
        self,
        batch_id: UUID,
        lifecycle_id: UUID,
        event_id: UUID,
        verification_id: UUID,
        *,
        verifier: StopVerifier | None = None,
    ) -> BatchRun:
        """Handle a stop event. Replays revisit durable reconciliation or synchronization."""
        state = self.lifecycle.store.get(lifecycle_id)
        if state.session.packet.attempt.policy_pin.batch_id != batch_id:
            raise BatchRejected("stop event does not bind this batch")
        if state.phase == "RECONCILING":
            try:
                state = self.lifecycle.reconcile(
                    lifecycle_id, state.version, event_id, verification_id, verifier
                )
            except ReceiptStopConflict:
                return self.recover_failure(batch_id, lifecycle_id)
        if state.phase == "FAILED":
            stopped = self.lifecycle.scheduler.queue.get_attempt(
                state.session.lease_identity.attempt_id
            )
            if (
                verifier is not None
                and stopped is not None
                and stopped.state == "interrupted"
                and stopped.verification_id != verification_id
            ):
                raise BatchRejected("interrupted attempt stop verification changed")
            return self.recover_failure(batch_id, lifecycle_id)
        return self.store.get(batch_id)

    def recover_preparation(
        self,
        batch_id: UUID,
        attempt_id: UUID,
        verification_id: UUID,
        *,
        verifier: StopVerifier | None = None,
    ) -> BatchRun:
        intent = self.lifecycle.store.get_preparation(attempt_id)
        if intent.packet.attempt.policy_pin.batch_id != batch_id:
            raise BatchRejected("preparation recovery does not bind this batch")
        try:
            self.lifecycle.recover_preparation(attempt_id, verification_id, verifier)
        except ReceiptStopConflict:
            return self.recover_failure(batch_id, intent.lifecycle_id)
        state = self.lifecycle.store.find(batch_id, intent.packet.task_data.issue_id)
        if (
            state is not None
            and state.session.lease_identity == intent.lease_identity
            and state.phase in {"CI", "READY_REV", "CORRECTION", "VALIDATED"}
        ):
            return self.store.get(batch_id)
        return self.recover_failure(batch_id, intent.lifecycle_id)

    def check_task_ci(self, batch_id: UUID, lifecycle_id: UUID, event_id: UUID) -> BatchRun:
        _, _, run = self.store.context(batch_id)
        state = self.lifecycle.store.get(lifecycle_id)
        if state.phase == "FAILED" and any(f.lifecycle_id == lifecycle_id for f in run.failures):
            return self.recover_failure(batch_id, lifecycle_id)
        packet = state.session.packet
        if (packet.attempt.policy_pin.batch_id, packet.task_data.issue_id, packet.base_sha) != (
            batch_id,
            run.active_issue,
            self._head(run),
        ):
            raise BatchRejected("CI event does not bind current selected task")
        if state.phase != "FAILED":
            state = self.lifecycle.check_ci(lifecycle_id, state.version, event_id)
        return self.recover_failure(batch_id, lifecycle_id) if state.phase == "FAILED" else run

    def recover_failure(self, batch_id: UUID, lifecycle_id: UUID) -> BatchRun:
        _, _, run = self.store.context(batch_id)
        self._head(run)
        prior = next((f for f in run.failures if f.lifecycle_id == lifecycle_id), None)
        if prior is not None:
            return self.synchronize(batch_id) if run.sync_pending == prior.issue_id else run
        if run.state == "ACTIVE" and run.active_issue is not None:
            state = self.lifecycle.store.find(batch_id, run.active_issue)
            if (
                state is not None
                and state.lifecycle_id == lifecycle_id
                and state.has_positive_receipt
            ):
                stopped = self.lifecycle.scheduler.queue.get_attempt(
                    state.session.lease_identity.attempt_id
                )
                if (
                    stopped is not None
                    and stopped.identity == state.session.lease_identity
                    and stopped.state == "interrupted"
                    and stopped.reported_outcome is None
                    and stopped.verification_id is not None
                ):
                    self.lifecycle.reconcile(
                        lifecycle_id, state.version, uuid4(), stopped.verification_id
                    )
        with self.branches.guard_head(run.branch, run.head_sha):
            result = self.store.record_failure(batch_id, run.version, lifecycle_id)
        return self.synchronize(batch_id) if result.sync_pending else result

    def complete(self, batch_id: UUID, operation: UUID) -> BatchRun:
        _, _, run = self.store.context(batch_id)
        record = self.store.integration(operation)
        if record.merge is None:
            raise BatchRejected("trusted completed integration required")
        ci = self.ci.observe("batch", record.merge.merge_sha, run.head_sha)
        self._ci(ci, record.merge.merge_sha, run.head_sha)
        result = self.store.complete(batch_id, run.version, operation, ci, self.branches.guard_head)
        return self.synchronize(batch_id) if result.sync_pending else result

    def synchronize(self, batch_id: UUID) -> BatchRun:
        _, _, run = self.store.context(batch_id)
        if run.sync_pending is None:
            return run
        with self.branches.guard_head(run.branch, run.head_sha):
            if self.store.context(batch_id)[2] != run:
                raise BatchRejected("batch changed before synchronization")
            manifest = self.intake._current(run.reference)
            task = next(
                (t for t in manifest.tasks if t.identity.identifier == run.sync_pending), None
            )
            if task is None:
                raise BatchRejected("pending completion is missing from approved scope")
            issue = self.intake.read_approved_issue(manifest, task)
            failure = next((f for f in run.failures if f.issue_id == run.sync_pending), None)
            if failure is None:
                merge = self._completed_merge(run, task)
                self.sync.reconcile_completion(
                    task,
                    run.reference,
                    merge,
                    rule=manifest.issue_content_rule,
                    expected_issue=issue,
                )
                self._completed_requirements(run, manifest, task)
            else:
                self.sync.reconcile_failure(
                    task,
                    run.reference,
                    failure,
                    rule=manifest.issue_content_rule,
                    expected_issue=issue,
                )
                self._failed_requirements(manifest, task, failure)
            self.intake.require_unchanged(manifest)
            return self.store.acknowledge_sync(batch_id, run.version, run.sync_pending)
