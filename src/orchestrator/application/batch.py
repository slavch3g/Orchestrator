"""Explicit batch coordination through existing LLM-13 and LLM-15 gates only."""

from typing import Any, Protocol
from uuid import UUID

from orchestrator.application.github import REQUIRED_JOBS
from orchestrator.application.lifecycle import CIVerifier, CorrectionLifecycle
from orchestrator.application.worktree_handoffs import PacketContext
from orchestrator.domain.authorization import ApprovedManifest
from orchestrator.domain.batch import BatchRejected, BatchRun
from orchestrator.domain.integration_completion import IntegrationRecord
from orchestrator.domain.jobs import CheckpointSpec, JobRecord, JobSpec
from orchestrator.domain.lifecycle import CIEvidence, PreparationIntent
from orchestrator.domain.scheduler import BoundaryEvidence
from orchestrator.domain.supervisor import SupervisorPlan
from orchestrator.integrations.linear_intake import IntakeRejected, LinearIntakeAdapter
from orchestrator.integrations.linear_sync import LinearSyncAdapter


class BatchStore(Protocol):
    def create(self, batch_id: UUID) -> BatchRun: ...
    def get(self, batch_id: UUID) -> BatchRun: ...
    def context(self, batch_id: UUID) -> tuple[ApprovedManifest, SupervisorPlan, BatchRun]: ...
    def ready(self, batch_id: UUID, version: int, observed_head: str) -> BatchRun: ...
    def select(
        self, batch_id: UUID, version: int, eligible: tuple[str, ...], observed_head: str
    ) -> BatchRun: ...
    def acknowledge_sync(self, batch_id: UUID, version: int, issue_id: str) -> BatchRun: ...
    def reserve(self, batch_id: UUID, intent: PreparationIntent) -> BatchRun: ...
    def integration(self, operation: UUID) -> IntegrationRecord: ...
    def complete(
        self, batch_id: UUID, version: int, operation: UUID, ci: CIEvidence
    ) -> BatchRun: ...
    def checkpoint(
        self, batch_id: UUID, version: int, checkpoint: CheckpointSpec | None, reason: str
    ) -> BatchRun: ...
    def resume(self, batch_id: UUID, version: int, observed_head: str) -> BatchRun: ...


class BatchBranches(Protocol):
    def ensure(self, branch: str, anchor: str) -> str: ...
    def head(self, branch: str) -> str: ...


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

    def select(self, batch_id: UUID) -> BatchRun:
        _, plan, run = self.store.context(batch_id)
        head = self._head(run)
        eligible = []
        identities = {
            t.identity.identifier: t.identity for t in self.intake._current(run.reference).tasks
        }
        for task in plan.ordered_tasks:
            identifier = task.input.snapshot.issue_id
            if identifier in run.completed:
                continue
            try:
                self.intake.intake(run.reference, identities[identifier])
            except IntakeRejected:
                continue  # Eligible independent work may proceed, never inject new work.
            eligible.append(identifier)
        return self.store.select(batch_id, run.version, tuple(eligible), head)

    def enqueue(self, batch_id: UUID, role: str, operation_id: UUID, seconds: float) -> JobRecord:
        m, _, run = self.store.context(batch_id)
        self._head(run)
        if run.state != "ACTIVE" or run.active_issue is None or run.sync_pending:
            raise BatchRejected("one selected active task required")
        permission = next(
            (p for p in m.tasks if p.issue_id == run.active_issue and p.role == role), None
        )
        if permission is None or not 0 < seconds <= min(
            permission.time_budget_seconds, run.total_seconds - run.reserved_seconds
        ):
            raise BatchRejected("role or aggregate time outside approval")
        now = self.lifecycle.handoffs.authoritative_now()
        envelope = permission.models[0]
        spec = JobSpec.model_validate(
            dict(
                idempotency_key=f"{batch_id}/{run.active_issue}/{role}/{operation_id}",
                issue_id=run.active_issue,
                batch_id=batch_id,
                manifest_revision=m.revision,
                manifest_hash=m.digest,
                scope_hash=permission.scope_hash,
                policy_revision=m.policy_revision,
                base_sha=run.head_sha,
                role=role,
                model=envelope.model,
                reasoning=envelope.efforts[0],
                available_at=now,
                expires_at=min(m.expires_at, permission.deadline),
                time_budget_seconds=seconds,
                max_attempts=permission.max_attempts,
            )
        )
        return self.lifecycle.scheduler.queue.enqueue(spec)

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
        self.lifecycle.prepare_attempt(lifecycle_id, context, version=version)

    async def dispatch(self, batch_id: UUID, attempt_id: UUID, evidence: BoundaryEvidence) -> Any:
        _, _, run = self.store.context(batch_id)
        self._head(run)
        intent = self.lifecycle.store.get_preparation(attempt_id)
        reserved = self.store.reserve(batch_id, intent)  # Permanent intent before external action.
        try:
            return await self.lifecycle.dispatch_prepared(attempt_id, evidence)
        except Exception:
            # Unknown external outcomes keep the task and full time hold. The
            # existing lifecycle/lease verifier owns process stop and recovery.
            self.store.checkpoint(
                batch_id,
                reserved.version,
                None,
                "dispatch requires existing lifecycle reconciliation",
            )
            raise

    def complete(self, batch_id: UUID, operation: UUID) -> BatchRun:
        _, _, run = self.store.context(batch_id)
        record = self.store.integration(operation)
        if record.merge is None:
            raise BatchRejected("trusted completed integration required")
        ci = self.ci.observe("batch", record.merge.merge_sha, run.head_sha)
        self._ci(ci, record.merge.merge_sha, run.head_sha)
        result = self.store.complete(batch_id, run.version, operation, ci)
        return self.synchronize(batch_id) if result.sync_pending else result

    def synchronize(self, batch_id: UUID) -> BatchRun:
        _, _, run = self.store.context(batch_id)
        if run.sync_pending is None:
            return run
        identity = next(
            t.identity
            for t in self.intake._current(run.reference).tasks
            if t.identity.identifier == run.sync_pending
        )
        self.sync.reconcile(identity, run.reference)
        self.sync.verify_synchronized(identity, run.reference)
        return self.store.acknowledge_sync(batch_id, run.version, run.sync_pending)
