"""Bounded scheduler composition. No endpoint, polling worker or live funding switch."""

import asyncio
import hashlib
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, Protocol, TypeVar, get_args
from uuid import UUID, uuid4

from pydantic import ValidationError

from orchestrator.application.job_queue import JobQueue
from orchestrator.application.leases import LeaseStore, StopVerifier, TerminalOutcome
from orchestrator.domain.authorization import AuthorizationDecision
from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.credits import CreditPermit
from orchestrator.domain.funding import FundingAssessment
from orchestrator.domain.jobs import (
    AttemptRecord,
    CheckpointSpec,
    IdempotencyConflict,
    JobClaim,
    LeaseIdentity,
    LeaseRejected,
)
from orchestrator.domain.quota import QuotaState, WindowConsumption
from orchestrator.domain.runner import (
    ExecutionCheckpoint,
    ExecutionRequest,
    ExecutionResult,
    QuotaSnapshot,
)
from orchestrator.domain.scheduler import BoundaryEvidence, SchedulerEvent, SchedulerUnavailable
from orchestrator.integrations.git_batch import GitBatchStartup

T = TypeVar("T")


class SchedulerClock(Protocol):
    def utcnow(self) -> datetime: ...
    def monotonic(self) -> float: ...


class SystemSchedulerClock:
    def utcnow(self) -> datetime:
        return datetime.now(UTC)

    def monotonic(self) -> float:
        return time.monotonic()


class AuthorizationGate(Protocol):
    def current_time(self) -> datetime: ...
    def check_attempt(self, identity: LeaseIdentity) -> AuthorizationDecision: ...


class QuotaGate(Protocol):
    def check_job(
        self,
        job_id: UUID,
        snapshot: QuotaSnapshot | None,
        consumption: tuple[WindowConsumption, ...] | None,
        *,
        identity: LeaseIdentity | None = None,
    ) -> QuotaState: ...


class CreditGate(Protocol):
    def validate_reservation(self, reservation_id: UUID) -> CreditPermit: ...


class SchedulerJournal(Protocol):
    def dispatch_event(self, attempt_id: UUID) -> SchedulerEvent | None: ...
    def checkpoint_event(self, attempt_id: UUID) -> SchedulerEvent | None: ...
    def record(self, event: SchedulerEvent) -> tuple[SchedulerEvent, bool]: ...


class SchedulerRunner(Protocol):
    # Handles are adapter-owned opaque objects. Their request identity is checked
    # at attachment; only typed result/checkpoint envelopes enter durable storage.
    def funding_assessment(self, request: ExecutionRequest) -> FundingAssessment: ...
    def owns_handle(self, handle: Any, request: ExecutionRequest) -> bool: ...
    async def start(self, request: ExecutionRequest) -> Any: ...
    async def resume(
        self,
        checkpoint: ExecutionCheckpoint,
        request: ExecutionRequest,
        *,
        reconciled: bool = False,
    ) -> Any: ...
    async def interrupt(self, handle: Any) -> None: ...
    async def collect_result(self, handle: Any) -> ExecutionResult: ...


def request_hash(request: ExecutionRequest) -> str:
    # Preserve binding without persisting instructions/private transcripts.
    # Preserve the historical digest for requests without the new local bound.
    exclude = {"monotonic_deadline"} if request.monotonic_deadline is None else None
    return hashlib.sha256(request.model_dump_json(exclude=exclude).encode()).hexdigest()


class Scheduler:
    """Trusted internal composition, never an agent-facing approval API.

    The runner's funding assessment is revalidated against literal-false LLM-48
    contracts. No injected provider/configuration/mock can grant live dispatch.
    Claims and every observation are durable; uncertain stops retain the slot.
    """

    def __init__(
        self,
        queue: JobQueue,
        leases: LeaseStore,
        authorization: AuthorizationGate,
        quota: QuotaGate,
        credits: CreditGate,
        journal: SchedulerJournal,
        runner: SchedulerRunner,
        *,
        clock: SchedulerClock | None = None,
        review_binding: Callable[[LeaseIdentity, ExecutionRequest], bool] | None = None,
        dispatch_guard: Callable[[LeaseIdentity, ExecutionRequest, GitBatchStartup | None], None]
        | None = None,
    ) -> None:
        self.queue, self.leases, self.authorization = queue, leases, authorization
        self.quota, self.credits, self.journal, self.runner = quota, credits, journal, runner
        self.clock = clock or SystemSchedulerClock()
        self.review_binding = review_binding
        self.dispatch_guard = dispatch_guard
        self.register_batch_startup: Callable[[Any, GitBatchStartup], None] | None = None
        self._cutoffs: dict[UUID, tuple[str, float]] = {}

    def claim(self, worker_id: str, attempt_id: UUID) -> JobClaim | None:
        """Atomic persistent reservation only. Replayed claims never submit a turn."""
        return self.queue.claim(worker_id, attempt_id)

    async def _bounded(self, fn: Callable[[], T], deadline: float) -> T:
        remaining = deadline - self.clock.monotonic()
        if remaining <= 0:
            raise SchedulerUnavailable("deadline_expired_reconcile_required")
        try:
            return await asyncio.wait_for(asyncio.to_thread(fn), remaining)
        except TimeoutError:
            # A DB operation may still commit. Never retry/dispatch/release on
            # this unknown ACK. Its existing slot survives process restart.
            raise SchedulerUnavailable("control_deadline_unknown_reconcile_required") from None

    def _load(self, identity: LeaseIdentity, request: ExecutionRequest) -> JobClaim:
        attempt = self.queue.get_attempt(identity.attempt_id)
        if attempt is None or attempt.identity != identity:
            raise LeaseRejected("scheduler_stale_identity")
        job = self.queue.get_job(attempt.job_id)
        if job is None:
            raise LeaseRejected("scheduler_job_missing")
        if (
            (
                request.attempt_id,
                request.issue_id,
                request.repository,
                request.role,
                request.model,
                request.reasoning,
            )
            != (
                attempt.attempt_id,
                job.issue_id,
                job.repository,
                job.role,
                job.model,
                job.reasoning,
            )
            or request.deadline > attempt.deadline
            or request.time_budget_seconds > job.time_budget_seconds
            or (
                request.base_sha != job.base_sha
                and not (
                    request.role == "REV"
                    and self.review_binding is not None
                    and self.review_binding(identity, request)
                )
            )
        ):
            raise LeaseRejected("scheduler_request_binding")
        return JobClaim(job=job, attempt=attempt)

    def _evaluate(
        self,
        claim: JobClaim,
        request: ExecutionRequest,
        evidence: BoundaryEvidence,
        unguarded_dispatch: bool = False,
    ) -> tuple[tuple[str, ...], FundingAssessment | None, QuotaState | None]:
        evidence = BoundaryEvidence.model_validate(evidence)
        reasons: list[str] = []
        try:
            auth = self.authorization.check_attempt(claim.attempt.identity)
            if auth.batch_reserved is not None and unguarded_dispatch:
                reasons.append("batch_target_guard_required_at_dispatch")
            if auth.batch_reserved is False or (
                auth.batch_reserved is True
                and (
                    auth.batch_time_allowance is None
                    or request.time_budget_seconds > auth.batch_time_allowance
                )
            ):
                reasons.append("batch_aggregate_time_not_reserved")
            if (
                auth.attempt_id != request.attempt_id
                or (auth.batch_id, auth.manifest_revision, auth.manifest_hash)
                != (claim.job.batch_id, claim.job.manifest_revision, claim.job.manifest_hash)
                or not auth.evaluated_at <= self.authorization.current_time() < auth.valid_until
            ):
                reasons.append("authorization_stale")
        except Exception:
            reasons.append("authorization_denied_or_unavailable")
        now = self.authorization.current_time()
        quality = evidence.quality
        if quality is None or not (
            quality.accepted
            and quality.attempt_id == request.attempt_id
            and quality.scope_hash == claim.job.scope_hash
            and quality.base_sha == request.base_sha
            and (quality.model, quality.reasoning) == (request.model, request.reasoning)
            and quality.observed_at <= now < quality.valid_until
            and (now - quality.observed_at).total_seconds() < 30
        ):
            reasons.append("quality_missing_stale_or_mismatched")
        funding = None
        try:
            funding = FundingAssessment.model_validate(self.runner.funding_assessment(request))
            if (funding.attempt_id, funding.model, funding.reasoning, funding.funding_mode) != (
                request.attempt_id,
                request.model,
                request.reasoning,
                request.funding_mode,
            ):
                reasons.append("funding_mismatch")
            if (
                not 0
                <= (self.authorization.current_time() - funding.evaluated_at).total_seconds()
                < 30
            ):
                reasons.append("funding_stale")
        except (ValidationError, TypeError, ValueError, AttributeError):
            reasons.append("funding_invalid_or_untrusted")
        except Exception:
            reasons.append("funding_unavailable")
        # All inspected LLM-48 paths have literal False. Revalidating prevents
        # model_construct/model_copy and optimistic mock flags from bypassing it.
        if funding is None or funding.dispatch_enabled is not True:
            reasons.append("funding_capability_gap")
        quota = None
        try:
            # No verified prospective bounds exist. Never turn an estimate,
            # timeout, historical mean or a mock's arbitrary bounds into trust.
            quota = self.quota.check_job(
                claim.job.job_id, evidence.quota, None, identity=claim.attempt.identity
            )
            if quota.decision.action != "dispatch":
                reasons.append("quota_" + quota.decision.reason)
            elif (
                quota.decision.valid_until is None
                or self.authorization.current_time() >= quota.decision.valid_until
            ):
                reasons.append("quota_expired")
        except Exception:
            reasons.append("quota_unavailable")
        if request.funding_mode == "credits":
            if evidence.credit_reservation_id is None:
                reasons.append("credit_permission_missing")
            else:
                try:
                    permit = self.credits.validate_reservation(evidence.credit_reservation_id)
                    if (
                        not permit.evaluated_at
                        <= self.authorization.current_time()
                        < permit.valid_until
                    ):
                        reasons.append("credit_permission_expired")
                    # Credit permits are accounting snapshots, never an override.
                    if permit.live_dispatch_enabled is not True:
                        reasons.append("credit_dispatch_disabled")
                except Exception:
                    reasons.append("credit_denied_or_unavailable")
        # Re-read authority after all other control operations; a prior positive
        # snapshot is never cached as permission for dispatch/continuation.
        try:
            auth = self.authorization.check_attempt(claim.attempt.identity)
            if (
                auth.attempt_id != request.attempt_id
                or (auth.batch_id, auth.manifest_revision, auth.manifest_hash)
                != (claim.job.batch_id, claim.job.manifest_revision, claim.job.manifest_hash)
                or not auth.evaluated_at <= self.authorization.current_time() < auth.valid_until
            ):
                reasons.append("authorization_expired")
        except Exception:
            reasons.append("authorization_denied_or_unavailable")
        return tuple(dict.fromkeys(reasons)), funding, quota

    def _event(
        self,
        claim: JobClaim,
        request: ExecutionRequest,
        operation: str,
        started: float,
        reasons: tuple[str, ...],
        funding: FundingAssessment | None = None,
        quota: QuotaState | None = None,
        result: ExecutionResult | None = None,
    ) -> SchedulerEvent:
        return SchedulerEvent(
            event_id=uuid4(),
            identity=claim.attempt.identity,
            job_id=claim.job.job_id,
            issue_id=claim.job.issue_id,
            operation=operation,
            request_hash=request_hash(request),
            evaluated_at=self.authorization.current_time(),
            deadline=min(request.deadline, claim.attempt.deadline),
            elapsed_seconds=max(0, self.clock.monotonic() - started),
            action="blocked" if operation == "dispatch" else "stop",
            reasons=reasons,
            role=request.role,
            requested_model=request.model,
            requested_reasoning=request.reasoning,
            funding_mode=request.funding_mode,
            funding=funding,
            quota=quota.decision if quota else None,
            reported_model=result.metadata.reported_model if result else None,
            reported_reasoning=result.metadata.reported_reasoning if result else None,
            checkpoint=result.checkpoint if result else None,
            process_stopped=result.process_stopped if result else None,
            reported_runner_outcome=result.outcome if result else None,
            runner_elapsed_seconds=result.elapsed_seconds if result else None,
        )

    def _deadline(self, request: ExecutionRequest) -> float:
        digest = request_hash(request)
        previous = self._cutoffs.get(request.attempt_id)
        if previous is not None:
            if previous[0] != digest:
                raise IdempotencyConflict("scheduler_deadline_request_conflict")
            return previous[1]
        deadline = self.clock.monotonic() + max(
            0,
            min(
                request.time_budget_seconds,
                (request.deadline - self.authorization.current_time()).total_seconds(),
                1800,
            ),
        )
        self._cutoffs[request.attempt_id] = (digest, deadline)
        if request.monotonic_deadline is not None:
            deadline = min(deadline, request.monotonic_deadline)
            self._cutoffs[request.attempt_id] = (digest, deadline)
        return deadline

    async def dispatch(
        self,
        identity: LeaseIdentity,
        request: ExecutionRequest,
        evidence: BoundaryEvidence,
        *,
        resume_from: UUID | None = None,
        on_started: Callable[[Any], None] | None = None,
        startup: GitBatchStartup | None = None,
    ) -> SchedulerEvent:
        started = self.clock.monotonic()
        hard = self._deadline(request)
        claim = await self._bounded(lambda: self._load(identity, request), hard)
        # No restarted/replayed dispatch gets a second turn or a renewed deadline.
        previous = await self._bounded(
            lambda: self.journal.dispatch_event(identity.attempt_id), hard
        )
        if previous is not None:
            if previous.identity != identity or previous.request_hash != request_hash(request):
                raise IdempotencyConflict("scheduler_request_replay_conflict")
            return previous  # Historical audit only; never execution permission.
        if claim.attempt.state != "leased":
            await self._bounded(
                lambda: self.leases.require_reconciliation(identity, "worker_restart"), hard
            )
            raise LeaseRejected("scheduler_resume_requires_verified_new_attempt")
        guard = self.dispatch_guard
        register_batch = self.register_batch_startup
        if startup is not None:
            if (
                type(startup) is not GitBatchStartup
                or guard is None
                or register_batch is None
                or on_started is not None
            ):
                raise LeaseRejected("batch_target_guard_required_at_dispatch")
            try:
                await self._bounded(
                    lambda: startup.verify(
                        claim.job.batch_id,
                        claim.job.base_sha,
                        identity.attempt_id,
                        worktree=request.worktree,
                    ),
                    hard,
                )
                startup.require_reservation()
            except BatchRejected as exc:
                raise LeaseRejected(str(exc)) from exc
        if guard is not None:
            if startup is None and on_started is None:
                raise LeaseRejected("lifecycle_registration_callback_required")
            await self._bounded(lambda: guard(identity, request, startup), hard)
        checkpoint = None
        if resume_from is not None:
            checkpoint = await self._bounded(
                lambda: self._resume_checkpoint(claim, request, resume_from), hard
            )
        reasons, funding, quota = await self._bounded(
            lambda: self._evaluate(claim, request, evidence, startup is None), hard
        )
        event = self._event(claim, request, "dispatch", started, reasons, funding, quota)
        saved, created = await self._bounded(lambda: self.journal.record(event), hard)
        if not created:
            return saved
        if reasons or funding is None or funding.dispatch_enabled is not True:
            await self._bounded(
                lambda: self.leases.require_reconciliation(identity, "ambiguous"), hard
            )
            return saved
        # Deliberately unreachable with LLM-48 contracts, including mocks. Any
        # future provider enablement must change/review those contracts first.
        if guard is not None:
            await self._bounded(lambda: guard(identity, request, startup), hard)
        await self._bounded(
            lambda: self.leases.start(identity, "codex/" + str(identity.attempt_id)), hard
        )
        handle = None
        try:
            if guard is not None:
                await self._bounded(lambda: guard(identity, request, startup), hard)
            if startup is not None:
                startup.require_live()
            handle = await asyncio.wait_for(
                self.runner.resume(checkpoint, request, reconciled=True)
                if checkpoint
                else self.runner.start(request),
                max(0, hard - self.clock.monotonic()),
            )
            if startup is not None:
                assert register_batch is not None
                await self._bounded(lambda: register_batch(handle, startup), hard)
                startup.confirm_registration()
            elif on_started is not None:
                await self._bounded(lambda: on_started(handle), hard)
        except BaseException:
            if startup is not None:
                startup.cancel_startup()
            if handle is not None and self.runner.owns_handle(handle, request):
                await self._stop_owned_after_authority_loss(identity, handle, hard)
            else:
                await self._bounded(
                    lambda: self.leases.require_reconciliation(identity, "ambiguous"), hard
                )
            raise
        return await self.continue_owned(identity, request, handle, evidence)

    async def _stop_owned_after_authority_loss(
        self, identity: LeaseIdentity, handle: Any, hard: float
    ) -> None:
        """Stop an already ownership-checked local handle; never prove release.

        Persisted execution identity may describe something else, so collection
        cannot authenticate stop of that persisted execution or release its slot.
        Freeze only matching current ownership; a stale/terminal lease must not
        mutate a newer reservation. Every wait shares the original deadline.
        """
        remaining = hard - self.clock.monotonic()
        if remaining > 0:
            try:
                await asyncio.wait_for(self.runner.interrupt(handle), remaining / 2)
            except Exception:
                pass
        remaining = hard - self.clock.monotonic()
        if remaining > 0:
            try:
                await self._bounded(
                    lambda: self.leases.require_reconciliation(identity, "disconnected"),
                    min(hard, self.clock.monotonic() + remaining / 2),
                )
            except Exception:
                pass  # Unknown control state never supplies verified stop.
        remaining = hard - self.clock.monotonic()
        if remaining > 0:
            try:
                await asyncio.wait_for(self.runner.collect_result(handle), remaining)
            except Exception:
                pass

    async def continue_owned(
        self,
        identity: LeaseIdentity,
        request: ExecutionRequest,
        handle: Any,
        evidence: BoundaryEvidence,
    ) -> SchedulerEvent:
        started, hard = self.clock.monotonic(), self._deadline(request)
        # Never interrupt a foreign handle while trying to recover this slot.
        if (
            not isinstance(handle.request, ExecutionRequest)
            or request_hash(handle.request) != request_hash(request)
            or identity.attempt_id != request.attempt_id
            or not self.runner.owns_handle(handle, request)
        ):
            raise LeaseRejected("foreign_runner_handle")
        work_cutoff = hard - min(2, max(0, hard - started) / 4)
        try:
            claim = await self._bounded(lambda: self._load(identity, request), work_cutoff)
        except Exception:
            # Local adapter ownership was checked independently. Lost control
            # data must not prevent bounded stop of precisely this owned handle.
            await self._stop_owned_after_authority_loss(identity, handle, hard)
            raise SchedulerUnavailable("control_lost_owned_runner_stop_and_reconcile") from None
        if claim.attempt.state != "running" or claim.attempt.execution_ref != "codex/" + str(
            identity.attempt_id
        ):
            await self._stop_owned_after_authority_loss(identity, handle, hard)
            raise SchedulerUnavailable("execution_binding_lost_owned_runner_stop_and_reconcile")
        reasons: tuple[str, ...]
        funding, quota = None, None
        try:
            reasons, funding, quota = await self._bounded(
                lambda: self._evaluate(claim, request, evidence), work_cutoff
            )
            if not reasons:  # Impossible with current funding contracts.
                await self._bounded(lambda: self.leases.heartbeat(identity), hard)
                reasons = ("funding_capability_gap",)
        except Exception:
            reasons = ("control_unavailable_or_deadline",)
        result = None
        try:
            remaining = hard - self.clock.monotonic()
            if remaining > 0:
                await asyncio.wait_for(self.runner.interrupt(handle), remaining / 2)
        except Exception:
            reasons += ("interrupt_unconfirmed",)
            # Freeze persistent ownership while some cleanup time remains. A
            # subsequent process-stop wait cannot turn uncertainty into release.
            await self._bounded(
                lambda: self.leases.require_reconciliation(identity, "disconnected"), hard
            )
        try:
            remaining = hard - self.clock.monotonic()
            if remaining > 0:
                result = await asyncio.wait_for(self.runner.collect_result(handle), remaining)
                if result.attempt_id != identity.attempt_id:
                    result = None
                    reasons += ("foreign_runner_result",)
        except Exception:
            reasons += ("stop_unconfirmed",)
        event = self._event(claim, request, "continue", started, reasons, funding, quota, result)
        # A provider completion/stop flag never releases the slot or makes this
        # denied continuation successful. Trusted exact-attempt reconciliation is mandatory.
        if self.clock.monotonic() >= hard:
            raise SchedulerUnavailable("hard_deadline_stop_requires_reconciliation")
        saved, _ = await self._bounded(lambda: self.journal.record(event), hard)
        if result is not None and result.checkpoint is not None:
            checkpoint = result.checkpoint
            if checkpoint.attempt_id != identity.attempt_id:
                raise LeaseRejected("foreign_checkpoint")
            spec = CheckpointSpec(
                checkpoint_id=saved.event_id,
                artifact_ref="scheduler-events/" + str(saved.event_id),
                content_hash=hashlib.sha256(checkpoint.model_dump_json().encode()).hexdigest(),
            )
            await self._bounded(lambda: self.leases.checkpoint(identity, spec), hard)
        await self._bounded(
            lambda: self.leases.require_reconciliation(identity, "disconnected"), hard
        )
        return saved

    def _resume_checkpoint(
        self, claim: JobClaim, request: ExecutionRequest, previous_id: UUID
    ) -> ExecutionCheckpoint:
        previous = self.queue.get_attempt(previous_id)
        journal = self.journal.checkpoint_event(previous_id)
        checkpoint = self.leases.get_checkpoint(previous_id)
        if (
            previous is None
            or previous.job_id != claim.job.job_id
            or previous_id == request.attempt_id
            or previous.verification_id is None
            or previous.reconciled_retry is not True
            or previous.state not in {"failed", "timed_out", "interrupted"}
            or journal is None
            or journal.checkpoint is None
            or checkpoint is None
        ):
            raise LeaseRejected("verified_resume_checkpoint_required")
        value = journal.checkpoint
        if hashlib.sha256(value.model_dump_json().encode()).hexdigest() != checkpoint.content_hash:
            raise LeaseRejected("resume_checkpoint_hash_mismatch")
        if (
            value.attempt_id,
            value.repository,
            value.issue_id,
            value.role,
            value.base_sha,
            value.worktree,
        ) != (
            previous_id,
            request.repository,
            request.issue_id,
            request.role,
            request.base_sha,
            request.worktree,
        ):
            raise LeaseRejected("resume_checkpoint_scope_mismatch")
        proof = previous.stop_verification
        if (
            proof is None
            or proof.checkpoint_id != checkpoint.checkpoint_id
            or proof.checkpoint_hash != checkpoint.content_hash
        ):
            raise LeaseRejected("resume_stop_proof_mismatch")
        return value.model_copy(update={"process_stopped": True, "requires_reconciliation": False})

    def recover(
        self,
        identity: LeaseIdentity,
        verification_id: UUID,
        outcome: TerminalOutcome,
        *,
        verifier: StopVerifier | None = None,
        retry: bool = False,
    ) -> AttemptRecord:
        """No resubmission. Stop proof/retry bounds remain LLM-44's transaction.

        A new attempt still needs current authorization, quality/quota/funding
        checks; reconciliation never caches or creates dispatch authority.
        """
        if outcome not in get_args(TerminalOutcome) or type(retry) is not bool:
            raise LeaseRejected("invalid_recovery_outcome_or_retry")
        previous = self.queue.get_attempt(identity.attempt_id)
        if previous is None or previous.identity != identity:
            raise LeaseRejected("scheduler_recovery_identity")
        if previous.verification_id is None:
            self.leases.require_reconciliation(identity, "control_restart")
        return self.leases.reconcile(
            identity, verification_id, outcome, verifier=verifier, retry=retry
        )
