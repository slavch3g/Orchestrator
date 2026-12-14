"""Trusted control composition. Agent UUIDs/reports cannot register runner ownership."""

import asyncio
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID, uuid4

from pydantic import ValidationError

from orchestrator.application.policy_packets import verify_packet
from orchestrator.application.scheduler import (
    AuthorizationGate,
    SchedulerClock,
    SystemSchedulerClock,
    request_hash,
)
from orchestrator.domain.authorization import ApprovedManifest
from orchestrator.domain.handoffs import (
    DEVHandoff,
    DEVRecord,
    EvidenceReference,
    HandoffContext,
    HandoffRejected,
    HandoffSubmission,
    InterruptionRecord,
    REVHandoff,
    REVRecord,
    SessionRecord,
    WorktreeRecord,
)
from orchestrator.domain.jobs import JobClaim, LeaseIdentity
from orchestrator.domain.policy import EngineeringPolicy, PacketAttempt, TaskPacket, TaskSnapshot
from orchestrator.domain.runner import ExecutionRequest, ExecutionResult, Outcome
from orchestrator.integrations.git_worktrees import GitWorktrees
from orchestrator.persistence.worktree_records import FileWorktreeRecords


class OwnedRunner(Protocol):
    def owns_handle(self, handle: Any, request: ExecutionRequest) -> bool: ...
    async def collect_result(self, handle: Any) -> ExecutionResult: ...


@dataclass(frozen=True)
class PacketContext:
    policy: EngineeringPolicy
    manifest: ApprovedManifest
    claim: JobClaim
    attempt: PacketAttempt
    task: TaskSnapshot
    packet: TaskPacket
    lifecycle_round: int | None = None


@dataclass(frozen=True)
class _OwnedSession:
    receipt: SessionRecord
    context: PacketContext
    handle: Any
    request: ExecutionRequest
    hard_cutoff: float


@dataclass(frozen=True)
class _AttemptAllowance:
    packet_hash: str
    hard_cutoff: float


class WorktreeHandoffs:
    def __init__(
        self,
        worktrees: GitWorktrees,
        records: FileWorktreeRecords,
        authority: AuthorizationGate,
        runner: OwnedRunner,
        clock: SchedulerClock | None = None,
    ) -> None:
        if worktrees.records is not records:
            raise HandoffRejected("control_record_store_mismatch")
        self.worktrees, self.records, self.authority, self.runner = (
            worktrees,
            records,
            authority,
            runner,
        )
        self.clock = clock or SystemSchedulerClock()
        self._owned: dict[int, _OwnedSession] = {}
        self._allowances: dict[UUID, _AttemptAllowance] = {}
        self._requests: dict[UUID, ExecutionRequest] = {}

    def authoritative_now(self) -> datetime:
        return self.authority.current_time()

    def _current(self, context: PacketContext, *, initial: bool = False) -> None:
        packet = context.packet
        now = self.authoritative_now()
        # The original packet is an immutable preparation artifact. Its original
        # observation is checked at creation, never cached as live permission.
        verify_packet(
            packet,
            context.policy,
            context.manifest,
            context.claim,
            context.attempt,
            context.task,
            now if initial else packet.compiled_at,
            lifecycle_round=context.lifecycle_round,
        )
        decision = self.authority.check_attempt(context.claim.attempt.identity)
        now = self.authoritative_now()
        pin = packet.attempt.policy_pin
        if (
            decision.attempt_id != packet.attempt.attempt_id
            or decision.integration_base != pin.integration_base
            or (decision.batch_id, decision.manifest_revision, decision.manifest_hash)
            != (pin.batch_id, pin.manifest_revision, pin.manifest_hash)
            or not decision.evaluated_at <= now < decision.valid_until
            or now >= packet.attempt.deadline
        ):
            raise HandoffRejected("current_authority_or_original_deadline_lost")

    def _trusted_dev(self, packet: TaskPacket, identity: UUID) -> DEVRecord:
        dev = self.records.read("dev", identity, DEVRecord)
        target = packet.attempt.review_target
        original = dev.session.packet
        if (
            dev.report.outcome != "completed"
            or target is None
            or target.implementation_attempt_id != original.attempt.attempt_id
            or target.implementation_session_id != original.attempt.session_id
            or target.head_sha != dev.report.candidate_sha
            or target.base_sha != original.base_sha
            or original.attempt.session_id == packet.attempt.session_id
            or original.attempt.attempt_id == packet.attempt.attempt_id
            or original.attempt.policy_pin != packet.attempt.policy_pin
            or original.task_data != packet.task_data
            or original.base_sha != packet.base_sha
        ):
            raise HandoffRejected("review_target_not_bound_to_trusted_DEV_record")
        sessions = [
            s
            for s in self.records.all("sessions", SessionRecord)
            if s.packet.attempt.role == "DEV"
            and s.packet.task_data == original.task_data
            and s.packet.attempt.policy_pin == original.attempt.policy_pin
        ]
        if not sessions or max(sessions, key=lambda s: s.sequence) != dev.session:
            raise HandoffRejected("superseded_DEV_session_or_candidate")
        if self.worktrees.inspect(dev.session.worktree, clean=True) != target.head_sha:
            raise HandoffRejected("trusted_DEV_candidate_changed")
        return dev

    def require_batch_target(self, packet: TaskPacket) -> None:
        if packet.task_data.mode == "autonomous" and (
            self.worktrees.integration_branch != f"batch/{packet.attempt.policy_pin.batch_id}"
            or self.worktrees.integration_sha != packet.base_sha
        ):
            raise HandoffRejected("autonomous_work_requires_authorized_batch_target")

    def prepare(
        self, context: PacketContext, *, dev_record_id: UUID | None = None
    ) -> WorktreeRecord:
        self._current(context, initial=True)
        packet = context.packet
        target = self.worktrees.integration_branch
        self.require_batch_target(packet)
        if packet.task_data.mode == "supervised" and packet.task_data.topology == "nested":
            parent = packet.task_data.parent_issue_id
            if parent is None or not target.startswith(parent.lower() + "-"):
                raise HandoffRejected("supervised_child_requires_exact_parent_route")
        elif packet.task_data.mode == "supervised" and target != "develop":
            raise HandoffRejected("standalone_supervised_target_mismatch")
        checkout = packet.base_sha
        if packet.attempt.role == "REV":
            if dev_record_id is None:
                raise HandoffRejected("trusted_DEV_handoff_required")
            dev = self._trusted_dev(packet, dev_record_id)
            assert dev.report.candidate_sha is not None
            checkout = dev.report.candidate_sha
        elif dev_record_id is not None:
            raise HandoffRejected("DEV_cannot_use_REV_provenance")
        now = self.authoritative_now()
        elapsed = (now - context.claim.attempt.claimed_at).total_seconds()
        remaining = min(
            (packet.attempt.deadline - now).total_seconds(),
            packet.attempt.time_budget_seconds - elapsed,
        )
        if elapsed < 0 or remaining <= 0:
            raise HandoffRejected("original_attempt_allowance_exhausted")
        allowance = _AttemptAllowance(packet.digest, self.clock.monotonic() + remaining)
        worktree = self.worktrees.create(packet, checkout, now)
        # A failed/restarted preparation cannot create a new local clock anchor.
        self._allowances.setdefault(packet.attempt.attempt_id, allowance)
        self._remaining(context)
        return worktree

    def _remaining(self, context: PacketContext) -> float:
        allowance = self._allowances.get(context.attempt.attempt_id)
        if allowance is None or allowance.packet_hash != context.packet.digest:
            raise HandoffRejected("original_allowance_unknown_reconcile_required")
        remaining = min(
            allowance.hard_cutoff - self.clock.monotonic(),
            (context.attempt.deadline - self.authoritative_now()).total_seconds(),
        )
        if remaining <= 0:
            raise HandoffRejected("original_attempt_allowance_exhausted")
        return remaining

    def execution_request(
        self, context: PacketContext, worktree: WorktreeRecord
    ) -> ExecutionRequest:
        self.require_batch_target(context.packet)
        self._current(context)
        if (worktree.packet_hash, worktree.attempt_id, worktree.session_id, worktree.role) != (
            context.packet.digest,
            context.attempt.attempt_id,
            context.attempt.session_id,
            context.attempt.role,
        ):
            raise HandoffRejected("worktree_packet_ownership_mismatch")
        self.worktrees.inspect(worktree, clean=True)
        packet = context.packet
        remaining = self._remaining(context)
        existing = self._requests.get(packet.attempt.attempt_id)
        if existing is not None:
            return existing  # Exact identity for adapter ownership; cutoff still checked above.
        request = ExecutionRequest(
            attempt_id=packet.attempt.attempt_id,
            role=packet.attempt.role,
            issue_id=packet.task_data.issue_id,
            base_sha=worktree.checkout_sha,
            worktree=Path(worktree.path),
            instructions=packet.render(),
            model=packet.attempt.model,
            reasoning=packet.attempt.reasoning,
            deadline=packet.attempt.deadline,
            time_budget_seconds=remaining,
            funding_mode="subscription",
            sandbox="read-only" if packet.attempt.role == "REV" else packet.attempt.sandbox,
            monotonic_deadline=self._allowances[packet.attempt.attempt_id].hard_cutoff,
        )
        self._requests[packet.attempt.attempt_id] = request
        return request

    def bind_runner(
        self, context: PacketContext, worktree: WorktreeRecord, handle: Any
    ) -> SessionRecord:
        request = self.execution_request(context, worktree)
        if self.worktrees.inspect(worktree, clean=True) != worktree.checkout_sha:
            raise HandoffRejected("runner_session_requires_original_checkout")
        if not self.runner.owns_handle(handle, request):
            raise HandoffRejected("actual_adapter_owned_handle_required")
        with self.records.lock():
            sessions = self.records.all("sessions", SessionRecord)
            if any(
                s.worktree.attempt_id == worktree.attempt_id
                or s.worktree.session_id == worktree.session_id
                for s in sessions
            ):
                raise HandoffRejected("session_already_bound_no_automatic_continuation")
            receipt = SessionRecord(
                record_id=uuid4(),
                sequence=max((s.sequence for s in sessions), default=0) + 1,
                worktree=worktree,
                packet=context.packet,
                lease_identity=context.claim.attempt.identity,
                request_hash=request_hash(request),
                registered_at=self.authoritative_now(),
            )
            self.records.write("sessions", receipt.record_id, receipt)
        self._owned[id(handle)] = _OwnedSession(
            receipt,
            context,
            handle,
            request,
            self._allowances[context.attempt.attempt_id].hard_cutoff,
        )
        return receipt

    def _session(self, handle: Any) -> _OwnedSession:
        owned = self._owned.get(id(handle))
        if (
            owned is None
            or owned.handle is not handle
            or not self.runner.owns_handle(handle, owned.request)
        ):
            raise HandoffRejected("UUID_or_unregistered_handle_is_not_session_proof")
        if self.clock.monotonic() >= owned.hard_cutoff:
            raise HandoffRejected("original_attempt_cutoff_expired")
        self._current(owned.context)
        if self.records.read("sessions", owned.receipt.record_id, SessionRecord) != owned.receipt:
            raise HandoffRejected("trusted_session_record_changed")
        return owned

    def bound_session(self, handle: Any) -> SessionRecord:
        """Fresh trusted ownership/authority/time check, never authenticate a UUID."""
        return self._session(handle).receipt

    def authenticates_review(self, identity: LeaseIdentity, request: ExecutionRequest) -> bool:
        for owned in self._owned.values():
            if owned.request == request and owned.receipt.lease_identity == identity:
                session = self.bound_session(owned.handle)
                target = session.packet.attempt.review_target
                if session.packet.attempt.role != "REV" or target is None:
                    return False
                matches = [
                    d
                    for d in self.records.all("dev", DEVRecord)
                    if d.report.candidate_sha == target.head_sha
                    and d.session.packet.attempt.attempt_id == target.implementation_attempt_id
                ]
                return (
                    len(matches) == 1
                    and self._trusted_dev(session.packet, matches[0].record_id) == matches[0]
                )
        return False

    async def _result(self, owned: _OwnedSession) -> ExecutionResult:
        try:
            result = await asyncio.wait_for(
                self.runner.collect_result(owned.handle),
                max(0, owned.hard_cutoff - self.clock.monotonic()),
            )
            result = ExecutionResult.model_validate(result.model_dump(warnings="none"))
        except (TimeoutError, ValidationError, AttributeError):
            raise HandoffRejected("runner_result_unknown_preserve_and_reconcile") from None
        self._session(owned.handle)
        if (
            result.attempt_id != owned.request.attempt_id
            or result.deadline != owned.request.deadline
            or (result.metadata.requested_model, result.metadata.requested_reasoning)
            != (owned.request.model, owned.request.reasoning)
            or not result.started_at <= result.ended_at <= self.clock.utcnow()
        ):
            raise HandoffRejected("stale_or_substituted_runner_result")
        return result

    @staticmethod
    def _bind_output(result: ExecutionResult, report: DEVHandoff | REVHandoff) -> None:
        if result.payload is None or result.payload.handoff is None:
            raise HandoffRejected("runner_structured_handoff_missing")
        try:
            # Parse the actual adapter-collected content, never a caller digest.
            actual = type(report).model_validate(result.payload.handoff)
        except (ValidationError, TypeError, ValueError):
            raise HandoffRejected("runner_structured_handoff_malformed") from None
        if actual != report:
            raise HandoffRejected("runner_structured_handoff_substituted")
        successful = (
            report.outcome == "completed"
            if isinstance(report, DEVHandoff)
            else report.verdict == "PASS"
        )
        if successful and result.payload.status != "completed":
            raise HandoffRejected("incomplete_structured_output_cannot_pass")

    async def accept_dev(self, handle: Any, report: DEVHandoff) -> DEVRecord:
        owned = self._session(handle)
        report = DEVHandoff.model_validate(report.model_dump(warnings="none"))
        if (
            owned.receipt.packet.attempt.role != "DEV"
            or report.context != HandoffContext.from_packet(owned.receipt.packet)
        ):
            raise HandoffRejected("DEV_handoff_context_mismatch")
        self._preserve_submission(owned, report)
        result = await self._result(owned)
        self._bind_output(result, report)
        head = self.worktrees.inspect(owned.receipt.worktree, clean=report.outcome == "completed")
        if report.candidate_sha is not None and report.candidate_sha != head:
            raise HandoffRejected("stale_DEV_candidate")
        if report.outcome == "completed" and (
            result.outcome != Outcome.SUCCEEDED
            or result.process_stopped is not True
            or result.deadline_overrun_seconds > 0
            or tuple(sorted(report.changed_files))
            != self.worktrees.changed_files(owned.receipt.worktree, head)
        ):
            raise HandoffRejected("DEV_completion_not_proven")
        if (report.reported_model, report.reported_reasoning) != (
            result.metadata.reported_model,
            result.metadata.reported_reasoning,
        ) or (
            report.measured_seconds is not None
            and report.measured_seconds != result.elapsed_seconds
        ):
            raise HandoffRejected("agent_metadata_is_not_runner_measurement")
        with self.records.lock():
            if any(
                d.session.record_id == owned.receipt.record_id
                for d in self.records.all("dev", DEVRecord)
            ):
                raise HandoffRejected("DEV_output_already_recorded")
            self._session(handle)
            record = DEVRecord(
                record_id=uuid4(),
                session=owned.receipt,
                report=report,
                accepted_at=self.authoritative_now(),
                runner_elapsed_seconds=result.elapsed_seconds,
            )
            self.records.write("dev", record.record_id, record)
        return record

    async def accept_rev(self, handle: Any, report: REVHandoff) -> REVRecord:
        owned = self._session(handle)
        report = REVHandoff.model_validate(report.model_dump(warnings="none"))
        if (
            owned.receipt.packet.attempt.role != "REV"
            or report.context != HandoffContext.from_packet(owned.receipt.packet)
        ):
            raise HandoffRejected("REV_handoff_context_mismatch")
        self._preserve_submission(owned, report)
        dev = self._trusted_dev(owned.receipt.packet, report.dev_record_id)
        if (report.reviewed_head_sha, report.reviewed_base_sha) != (
            dev.report.candidate_sha,
            dev.report.context.base_sha,
        ):
            raise HandoffRejected("reviewed_head_or_base_substituted")
        result = await self._result(owned)
        self._bind_output(result, report)
        if self.worktrees.inspect(owned.receipt.worktree, clean=True) != report.reviewed_head_sha:
            raise HandoffRejected("review_source_changed")
        self._trusted_dev(owned.receipt.packet, report.dev_record_id)
        if report.verdict == "PASS" and (
            result.outcome != Outcome.SUCCEEDED
            or result.process_stopped is not True
            or result.deadline_overrun_seconds > 0
        ):
            raise HandoffRejected("incomplete_runner_cannot_pass_review")
        with self.records.lock():
            if any(
                r.session.record_id == owned.receipt.record_id
                for r in self.records.all("reviews", REVRecord)
            ):
                raise HandoffRejected("REV_output_already_recorded")
            self._session(handle)
            self._trusted_dev(owned.receipt.packet, report.dev_record_id)
            record = REVRecord(
                record_id=uuid4(),
                session=owned.receipt,
                report=report,
                accepted_at=self.authoritative_now(),
                runner_elapsed_seconds=result.elapsed_seconds,
            )
            self.records.write("reviews", record.record_id, record)
        return record

    def _preserve_submission(self, owned: _OwnedSession, report: DEVHandoff | REVHandoff) -> None:
        submission = HandoffSubmission(
            record_id=uuid4(),
            session_record_id=owned.receipt.record_id,
            report=report,
            received_at=self.authoritative_now(),
        )
        with self.records.lock():
            self.records.write("submissions", submission.record_id, submission)

    def preserve_interruption(
        self,
        attempt_id: UUID,
        checkpoint: EvidenceReference | None,
        evidence: tuple[EvidenceReference, ...],
        reason: str,
    ) -> InterruptionRecord:
        # Preservation is allowed on authority loss; it cannot start/continue work.
        worktree = self.worktrees.recover(attempt_id)
        record = InterruptionRecord(
            record_id=uuid4(),
            worktree=worktree,
            checkpoint=checkpoint,
            evidence=evidence,
            observed_at=self.authoritative_now(),
            reason=reason,
        )
        with self.records.lock():
            self.records.write("interruptions", record.record_id, record)
        return record
