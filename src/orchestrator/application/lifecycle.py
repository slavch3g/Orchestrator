"""Bounded DEV/CI/independent REV progression; no activation, merge or agent API."""

from typing import Any, Protocol
from uuid import UUID, uuid4

from orchestrator.application.leases import StopVerifier
from orchestrator.application.scheduler import Scheduler, request_hash
from orchestrator.application.worktree_handoffs import PacketContext, WorktreeHandoffs
from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.handoffs import (
    DEVRecord,
    EvidenceReference,
    REVRecord,
    SessionRecord,
    WorktreeRecord,
)
from orchestrator.domain.jobs import CheckpointSpec, LeaseIdentity, LeaseRejected, QueueUnavailable
from orchestrator.domain.lifecycle import (
    CIEvidence,
    Lifecycle,
    LifecycleRejected,
    PreparationIntent,
    ReceiptStopConflict,
    correction,
)
from orchestrator.domain.policy import TaskPacket, content_hash
from orchestrator.domain.runner import ExecutionRequest
from orchestrator.domain.scheduler import BoundaryEvidence, is_quota_pause
from orchestrator.integrations.git_batch import GitBatchStartup

_STARTUP_INTERRUPTION = "registered_startup_interruption_pending_exact_stop"


class LifecycleStore(Protocol):
    def prepare(self, intent: PreparationIntent) -> None: ...
    def get_preparation(self, attempt_id: UUID) -> PreparationIntent: ...
    def consume_preparation(
        self, intent: PreparationIntent, *, startup: GitBatchStartup | None = None
    ) -> None: ...
    def validate_dispatch(self, intent: PreparationIntent) -> None: ...
    def quarantine_preparation(self, attempt_id: UUID) -> None: ...
    def resolve_preparation(self, attempt_id: UUID) -> None: ...
    def find(self, batch_id: UUID, issue_id: str) -> Lifecycle | None: ...
    def get(self, lifecycle_id: UUID) -> Lifecycle: ...
    def correction_limit(self, state: Lifecycle) -> int: ...
    def attempt_available(self, packet: TaskPacket, role: str) -> bool | None: ...
    def save(
        self,
        value: Lifecycle,
        expected_version: int,
        event_id: UUID,
        command_hash: str,
        *,
        startup: GitBatchStartup | None = None,
    ) -> Lifecycle: ...


class CIVerifier(Protocol):
    # Trusted deterministic integration port, never a report/digest supplied by an agent.
    # Re-observe current remote candidate/base AND required run identities each call.
    def observe(self, issue_id: str, head_sha: str, base_sha: str) -> CIEvidence: ...


class CorrectionLifecycle:
    def __init__(
        self,
        store: LifecycleStore,
        handoffs: WorktreeHandoffs,
        scheduler: Scheduler,
        ci: CIVerifier,
        required_checks: frozenset[str],
    ) -> None:
        if not required_checks or scheduler.runner is not handoffs.runner:
            raise LifecycleRejected("trusted_runner_and_required_CI_checks_needed")
        self.store, self.handoffs, self.scheduler, self.ci = store, handoffs, scheduler, ci
        self.required_checks = required_checks
        self._prepared: dict[UUID, PacketContext] = {}
        self._consumed: set[UUID] = set()
        self.scheduler.review_binding = self._review_binding
        self.scheduler.dispatch_guard = self._dispatch_guard
        self.scheduler.register_batch_startup = self._register_started

    def _correction(self, state: Lifecycle, reason: str) -> Lifecycle:
        return correction(state, reason, approved_limit=self.store.correction_limit(state))

    def _load(self, lifecycle_id: UUID, version: int) -> Lifecycle:
        value = self.store.get(lifecycle_id)
        if value.version != version:
            raise LifecycleRejected("lifecycle_version_conflict")
        return value

    def _save(
        self,
        old: Lifecycle | None,
        value: Lifecycle,
        event_id: UUID,
        *,
        startup: GitBatchStartup | None = None,
    ) -> Lifecycle:
        expected = old.version if old else 0
        value = Lifecycle.model_validate(
            value.model_copy(update={"version": expected + 1}).model_dump()
        )
        return self.store.save(
            value, expected, event_id, content_hash(value.model_dump(mode="json")), startup=startup
        )

    def _dev_receipt(self, value: Lifecycle) -> DEVRecord:
        if value.dev_record_id is None:
            raise LifecycleRejected("trusted_DEV_receipt_missing")
        record = self.handoffs.records.read("dev", value.dev_record_id, DEVRecord)
        if content_hash(record.model_dump(mode="json")) != value.dev_digest:
            raise LifecycleRejected("trusted_DEV_receipt_changed")
        return record

    def prepare_attempt(
        self, lifecycle_id: UUID, context: PacketContext, *, version: int = 0
    ) -> WorktreeRecord:
        """Mandatory workflow gate before worktree/request/provider preparation.

        The compiler's lifecycle_round input comes from this persisted aggregate;
        a caller's packet counter is not authority. Registration rechecks the same
        version/round/CI after asynchronous provider setup. No provider is started here.
        """
        old = self._load(lifecycle_id, version) if version else None
        round_number = old.corrections if old else 0
        if (
            old is None
            and self.store.find(context.manifest.batch_id, context.task.issue_id) is not None
        ):
            raise LifecycleRejected("existing_lifecycle_cannot_reset_rounds")
        if context.attempt.correction_round != round_number:
            raise LifecycleRejected("one_combined_correction_round_required")
        if old is not None and (
            context.task != old.session.packet.task_data
            or context.attempt.policy_pin != old.session.packet.attempt.policy_pin
            or context.packet.base_sha != old.session.packet.base_sha
        ):
            raise LifecycleRejected("prepared_scope_or_pin_changed")
        dev_id = None
        if context.attempt.role == "REV":
            if old is None or old.phase != "READY_REV" or old.dev_record_id is None:
                raise LifecycleRejected("successful_CI_before_REV_preparation_required")
            evidence = self._ci(old)
            if not self._target_matches(old, evidence) or any(
                v != "success" for v in evidence.checks.values()
            ):
                raise LifecycleRejected("fresh_exact_CI_before_REV_preparation_required")
            target = context.attempt.review_target
            if (
                target is None
                or target.head_sha != old.candidate_sha
                or target.base_sha != old.session.packet.base_sha
            ):
                raise LifecycleRejected("review_target_changed")
            dev_id = old.dev_record_id
            self._dev_receipt(old)
        elif old is not None and old.phase != "CORRECTION":
            raise LifecycleRejected("DEV_correction_not_eligible")
        worktree = self.handoffs.prepare(context, dev_record_id=dev_id)
        request = self.handoffs.execution_request(context, worktree)
        assert request.monotonic_deadline is not None
        intent = PreparationIntent(
            lifecycle_id=lifecycle_id,
            lifecycle_version=version,
            packet=context.packet,
            worktree=worktree,
            lease_identity=context.claim.attempt.identity,
            request_hash=request_hash(request),
            deadline=request.deadline,
            remaining_seconds=request.time_budget_seconds,
            monotonic_deadline=request.monotonic_deadline,
            prepared_at=self.handoffs.authoritative_now(),
        )
        self.store.prepare(intent)
        self._prepared[request.attempt_id] = context
        return worktree

    def require_startup(
        self,
        intent: PreparationIntent,
        startup: GitBatchStartup | None,
        *,
        before_reservation: bool = False,
    ) -> None:
        packet = intent.packet
        if packet.task_data.mode != "autonomous":
            if startup is not None:
                raise LifecycleRejected("unexpected_batch_target_guard")
            return
        self.handoffs.require_batch_target(packet)
        if type(startup) is not GitBatchStartup:
            raise LifecycleRejected("batch_target_guard_required_at_dispatch")
        try:
            startup.verify(
                packet.attempt.policy_pin.batch_id,
                packet.base_sha,
                intent.lease_identity.attempt_id,
                repository=self.handoffs.worktrees.repository,
            )
            if not before_reservation:
                startup.require_reservation()
        except BatchRejected as exc:
            raise LifecycleRejected(str(exc)) from exc

    def begin_dispatch(
        self, attempt_id: UUID, *, startup: GitBatchStartup | None = None
    ) -> ExecutionRequest:
        intent = self.store.get_preparation(attempt_id)
        context = self._prepared.get(attempt_id)
        if intent.phase != "prepared" or context is None:
            raise LifecycleRejected("preparation_consumed_or_restart_reconciliation_required")
        self.require_startup(intent, startup)
        request = self.handoffs.execution_request(context, intent.worktree)
        if (
            request_hash(request) != intent.request_hash
            or request.deadline != intent.deadline
            or request.monotonic_deadline != intent.monotonic_deadline
            or request.time_budget_seconds != intent.remaining_seconds
        ):
            raise LifecycleRejected("original_preparation_allowance_changed")
        if intent.packet.attempt.role == "REV":
            old = self._load(intent.lifecycle_id, intent.lifecycle_version)
            evidence = self._ci(old)
            if (
                old.phase != "READY_REV"
                or not self._target_matches(old, evidence)
                or any(v != "success" for v in evidence.checks.values())
            ):
                raise LifecycleRejected("CI_changed_before_dispatch")
            self._dev_receipt(old)
        self.require_startup(intent, startup)
        try:
            self.store.consume_preparation(intent, startup=startup)
        except QueueUnavailable as exc:
            if startup is not None:
                self.quarantine_uncertain_startup(intent, exc)
            raise
        if startup is not None:
            try:
                self.require_startup(intent, startup)
            except LifecycleRejected as exc:
                self.quarantine_uncertain_startup(intent, exc)
                raise
        self._consumed.add(attempt_id)
        return request

    def _review_binding(self, identity: Any, request: ExecutionRequest) -> bool:
        if request.attempt_id in self._consumed:
            intent = self.store.get_preparation(request.attempt_id)
            if (
                intent.phase == "dispatching"
                and intent.lease_identity == identity
                and intent.request_hash == request_hash(request)
            ):
                old = self._load(intent.lifecycle_id, intent.lifecycle_version)
                evidence = self._ci(old)
                return (
                    old.phase == "READY_REV"
                    and self._target_matches(old, evidence)
                    and all(v == "success" for v in evidence.checks.values())
                )
        return self.handoffs.authenticates_review(identity, request)

    def _dispatch_guard(
        self,
        identity: LeaseIdentity,
        request: ExecutionRequest,
        startup: GitBatchStartup | None = None,
    ) -> None:
        intent = self.store.get_preparation(identity.attempt_id)
        context = self._prepared.get(identity.attempt_id)
        if (
            context is None
            or identity != intent.lease_identity
            or intent.phase != "dispatching"
            or intent.request_hash != request_hash(request)
            or identity.attempt_id not in self._consumed
        ):
            raise LifecycleRejected("consumed_preparation_required_at_dispatch")
        self.require_startup(intent, startup)
        self.handoffs._current(context)
        if intent.packet.attempt.role == "REV" and not self._review_binding(identity, request):
            raise LifecycleRejected("CI_or_target_changed_at_dispatch")
        # Last control check for BOTH roles: serialize with durable invalidation,
        # rather than treating an earlier consumption as current eligibility.
        self.store.validate_dispatch(intent)

    def _quarantine(self, intent: PreparationIntent) -> None:
        self.store.quarantine_preparation(intent.lease_identity.attempt_id)
        attempt = self.scheduler.queue.get_attempt(intent.lease_identity.attempt_id)
        if (
            attempt
            and attempt.identity == intent.lease_identity
            and attempt.state in {"leased", "running", "reconciling"}
        ):
            self.scheduler.leases.require_reconciliation(intent.lease_identity, "control_restart")

    def quarantine_uncertain_startup(self, intent: PreparationIntent, cause: BaseException) -> None:
        try:
            self._quarantine(intent)
        except QueueUnavailable:
            # The existing slot is still fenced if the database cannot confirm
            # quarantine. Keep the original error for explicit recovery.
            cause.add_note("startup_quarantine_unconfirmed_reconcile_required")

    def _register_started(self, handle: Any, startup: GitBatchStartup | None = None) -> None:
        attempt_id = handle.request.attempt_id
        intent = self.store.get_preparation(attempt_id)
        self.require_startup(intent, startup)
        self.handoffs.bind_runner(self._prepared[attempt_id], intent.worktree, handle)
        if intent.packet.attempt.role == "DEV":
            self.start_dev(
                intent.lifecycle_id,
                uuid4(),
                handle,
                version=intent.lifecycle_version,
                startup=startup,
            )
        else:
            self.start_rev(
                intent.lifecycle_id, intent.lifecycle_version, uuid4(), handle, startup=startup
            )

    async def dispatch_prepared(
        self,
        attempt_id: UUID,
        evidence: BoundaryEvidence,
        *,
        startup: GitBatchStartup | None = None,
    ) -> Any:
        intent = self.store.get_preparation(attempt_id)
        request = self.begin_dispatch(attempt_id, startup=startup)
        uncertain = False
        try:
            return await self.scheduler.dispatch(
                intent.lease_identity,
                request,
                evidence,
                on_started=self._register_started if startup is None else None,
                startup=startup,
            )
        except BaseException as exc:
            uncertain = startup is not None and not startup.registration_confirmed
            if uncertain:
                self.quarantine_uncertain_startup(intent, exc)
            raise
        finally:
            if not uncertain:
                saved = self.store.get_preparation(attempt_id)
                if saved.phase == "dispatching":
                    self._quarantine(saved)

    def _register(
        self,
        lifecycle_id: UUID,
        version: int,
        event_id: UUID,
        handle: Any,
        role: str,
        startup: GitBatchStartup | None,
    ) -> Lifecycle:
        intent = self.store.get_preparation(handle.request.attempt_id)
        try:
            if (
                intent.phase != "dispatching"
                or intent.lifecycle_id != lifecycle_id
                or intent.lifecycle_version != version
                or intent.packet.attempt.role != role
                or intent.lease_identity.attempt_id not in self._consumed
                or intent.request_hash != request_hash(handle.request)
            ):
                raise LifecycleRejected("consumed_exact_preparation_required")
            self.require_startup(intent, startup)
            value = (
                self._start_dev(lifecycle_id, event_id, handle, version=version, startup=startup)
                if role == "DEV"
                else self._start_rev(lifecycle_id, version, event_id, handle, startup=startup)
            )
            self.require_startup(intent, startup)
            return value
        except BaseException:
            self._quarantine(intent)
            raise

    def start_dev(
        self,
        lifecycle_id: UUID,
        event_id: UUID,
        handle: Any,
        *,
        version: int = 0,
        startup: GitBatchStartup | None = None,
    ) -> Lifecycle:
        return self._register(lifecycle_id, version, event_id, handle, "DEV", startup)

    def start_rev(
        self,
        lifecycle_id: UUID,
        version: int,
        event_id: UUID,
        handle: Any,
        *,
        startup: GitBatchStartup | None = None,
    ) -> Lifecycle:
        return self._register(lifecycle_id, version, event_id, handle, "REV", startup)

    def recover_preparation(
        self, attempt_id: UUID, verification_id: UUID, verifier: StopVerifier | None = None
    ) -> PreparationIntent:
        intent = self.store.get_preparation(attempt_id)
        attempt = self.scheduler.queue.get_attempt(attempt_id)
        if attempt is None or attempt.identity != intent.lease_identity:
            raise LifecycleRejected("preparation_attempt_identity_changed")
        if verifier is not None and attempt.verification_id not in {None, verification_id}:
            raise LifecycleRejected("preparation_stop_verification_changed")
        if intent.phase == "resolved":
            return intent  # History only, no execution permission.
        # Fence registration before reading the projection. A registration
        # that won the lock is visible below and a later one cannot commit.
        # A submitted receipt already put its preparation in reconciliation.
        self.store.quarantine_preparation(attempt_id)
        old = self.store.find(
            intent.packet.attempt.policy_pin.batch_id, intent.packet.task_data.issue_id
        )
        if old is not None:
            if old.session.lease_identity == intent.lease_identity:
                self._require_registered_intent(old, intent)
                if old.has_positive_receipt:
                    self.reconcile(
                        old.lifecycle_id, old.version, uuid4(), verification_id, verifier
                    )
                    return self.store.get_preparation(attempt_id)
                if attempt.reported_outcome not in {None, "interrupted"}:
                    raise LifecycleRejected("use_current_lifecycle_reconciliation")
            old = self._mark_startup_interruption(old, intent)
        stopped = self.scheduler.recover(
            intent.lease_identity,
            attempt.verification_id or verification_id,
            "interrupted"
            if old is not None and old.reason == _STARTUP_INTERRUPTION
            else attempt.reported_outcome or "interrupted",
            verifier=verifier,
            retry=False,
        )
        dispatch = self.scheduler.journal.dispatch_event(attempt_id)
        quota_pause = (
            stopped.execution_ref is None
            and dispatch is not None
            and dispatch.identity == stopped.identity
            and is_quota_pause(dispatch)
        )
        retryable = (
            quota_pause
            and self.store.attempt_available(intent.packet, intent.packet.attempt.role) is True
        )
        if old is not None and old.phase != "FAILED" and not retryable:
            self._save(
                old,
                self._failed_startup(
                    old,
                    "quota_pause_attempt_allowance_exhausted"
                    if quota_pause
                    else "preparation_recovered_without_execution_permission",
                ),
                uuid4(),
            )
        self.store.resolve_preparation(attempt_id)
        return self.store.get_preparation(attempt_id)

    def _mark_startup_interruption(self, old: Lifecycle, intent: PreparationIntent) -> Lifecycle:
        if old.lifecycle_id != intent.lifecycle_id:
            raise LifecycleRejected("preparation_lifecycle_identity_changed")
        if old.session.lease_identity != intent.lease_identity:
            if old.version != intent.lifecycle_version and not (
                old.phase == "FAILED" and old.version == intent.lifecycle_version + 1
            ):
                raise LifecycleRejected("preparation_lifecycle_version_changed")
            return old
        if old.phase == "RECONCILING" and old.reason == _STARTUP_INTERRUPTION:
            return old
        if old.phase not in {"DEV", "REV"}:
            raise LifecycleRejected("use_current_lifecycle_reconciliation")
        # Compare-and-swap before touching the lease. A concurrent receipt takes
        # priority if it committed first, and cannot commit after this transition.
        return self._save(
            old,
            old.model_copy(
                update={
                    "phase": "RECONCILING",
                    "pending_outcome": "interrupted",
                    "pending_verdict": None,
                    "ci": None,
                    "reason": _STARTUP_INTERRUPTION,
                }
            ),
            uuid4(),
        )

    @staticmethod
    def _require_registered_intent(old: Lifecycle, intent: PreparationIntent) -> None:
        if (
            old.lifecycle_id != intent.lifecycle_id
            or old.session.packet != intent.packet
            or old.session.worktree != intent.worktree
            or old.session.request_hash != intent.request_hash
        ):
            raise LifecycleRejected("registered_preparation_does_not_match_session")

    @staticmethod
    def _failed_startup(old: Lifecycle, reason: str) -> Lifecycle:
        return old.model_copy(
            update={
                "phase": "FAILED",
                "ci": None,
                "rev_record_id": None,
                "rev_digest": None,
                "pending_outcome": None,
                "pending_verdict": None,
                "reason": reason,
            }
        )

    def invalidate(self, lifecycle_id: UUID, version: int, event_id: UUID) -> Lifecycle:
        old = self._load(lifecycle_id, version)
        if old.phase in {"DEV", "REV"}:
            return self.interrupt(lifecycle_id, version, event_id)
        if old.phase == "FAILED":
            return old
        if old.has_positive_receipt:
            stopped = self.scheduler.queue.get_attempt(old.session.lease_identity.attempt_id)
            if (
                stopped is not None
                and stopped.identity == old.session.lease_identity
                and stopped.verification_id is not None
                and stopped.state != "succeeded"
            ):
                if stopped.state != "interrupted" or stopped.reported_outcome is not None:
                    raise ReceiptStopConflict("positive_receipt_conflicts_with_verified_stop")
                return self._settle_interrupted_success(old, stopped.verification_id, event_id)
        return self._save(
            old,
            old.model_copy(
                update={
                    "phase": "FAILED",
                    "ci": None,
                    "rev_record_id": None,
                    "rev_digest": None,
                    "pending_outcome": None,
                    "pending_verdict": None,
                    "reason": "permission_reduced_after_authority_or_evidence_loss",
                }
            ),
            event_id,
        )

    def _start_dev(
        self,
        lifecycle_id: UUID,
        event_id: UUID,
        handle: Any,
        *,
        version: int,
        startup: GitBatchStartup | None,
    ) -> Lifecycle:
        session = self.handoffs.bound_session(handle)
        old = self._load(lifecycle_id, version) if version else None
        if session.packet.attempt.role != "DEV" or (old and old.phase != "CORRECTION"):
            raise LifecycleRejected("DEV_not_eligible")
        self._new_session(old, session, old.corrections if old else 0)
        value = Lifecycle(
            lifecycle_id=lifecycle_id,
            version=1,
            phase="DEV",
            corrections=old.corrections if old else 0,
            session=session,
            used_attempts=(*(old.used_attempts if old else ()), session.lease_identity.attempt_id),
            reason="DEV_started",
        )
        return self._save(old, value, event_id, startup=startup)

    @staticmethod
    def _new_session(old: Lifecycle | None, session: SessionRecord, round_number: int) -> None:
        if session.packet.attempt.correction_round != round_number:
            raise LifecycleRejected("one_combined_correction_round_required")
        if old and (
            session.lease_identity.attempt_id in old.used_attempts
            or session.packet.attempt.session_id == old.session.packet.attempt.session_id
        ):
            raise LifecycleRejected("independent_new_attempt_and_session_required")

    def submit_dev(
        self, lifecycle_id: UUID, version: int, event_id: UUID, record_id: UUID
    ) -> Lifecycle:
        old = self._load(lifecycle_id, version)
        record = self.handoffs.records.read("dev", record_id, DEVRecord)
        if old.phase != "DEV" or record is None or record.session != old.session:
            raise LifecycleRejected("trusted_current_DEV_receipt_required")
        head = self.handoffs.worktrees.inspect(
            record.session.worktree, clean=record.report.outcome == "completed"
        )
        if record.report.candidate_sha is not None and head != record.report.candidate_sha:
            raise LifecycleRejected("DEV_candidate_changed")
        outcome = {"completed": "succeeded", "checkpoint": "interrupted"}.get(
            record.report.outcome, record.report.outcome
        )
        value = old.model_copy(
            update={
                "phase": "RECONCILING",
                "candidate_sha": record.report.candidate_sha,
                "dev_record_id": record.record_id,
                "dev_digest": content_hash(record.model_dump(mode="json")),
                "pending_outcome": outcome,
                "reason": "DEV_receipt_pending_exact_stop",
            }
        )
        return self._save(old, value, event_id)

    def _ci(self, value: Lifecycle) -> CIEvidence:
        if value.candidate_sha is None:
            raise LifecycleRejected("candidate_missing")
        packet = value.session.packet
        evidence = CIEvidence.model_validate(
            self.ci.observe(
                packet.task_data.issue_id, value.candidate_sha, packet.base_sha
            ).model_dump()
        )
        age = (self.handoffs.authoritative_now() - evidence.observed_at).total_seconds()
        if not 0 <= age < 30 or set(evidence.checks) != self.required_checks:
            raise LifecycleRejected("CI_missing_stale_or_wrong_check_set")
        return evidence

    @staticmethod
    def _target_matches(value: Lifecycle, evidence: CIEvidence) -> bool:
        return (value.candidate_sha, value.session.packet.base_sha) == (
            evidence.head_sha,
            evidence.base_sha,
        )

    def check_ci(self, lifecycle_id: UUID, version: int, event_id: UUID) -> Lifecycle:
        old = self._load(lifecycle_id, version)
        if old.phase not in {"CI", "READY_REV", "REV", "VALIDATED"}:
            raise LifecycleRejected("CI_not_eligible")
        try:
            evidence = self._ci(old)
        except Exception:
            if old.phase == "CI":
                raise LifecycleRejected("CI_unavailable_or_stale") from None
            if old.phase == "REV":
                return self.interrupt(lifecycle_id, version, event_id)
            return self._save(
                old,
                old.model_copy(
                    update={
                        "phase": "FAILED",
                        "ci": None,
                        "rev_record_id": None,
                        "rev_digest": None,
                        "reason": "CI_unavailable_or_stale",
                    }
                ),
                event_id,
            )
        if old.phase == "REV":
            if not self._target_matches(old, evidence) or any(
                v != "success" for v in evidence.checks.values()
            ):
                return self.interrupt(lifecycle_id, version, event_id)
            return old
        if not self._target_matches(old, evidence):
            value = old.model_copy(
                update={
                    "phase": "FAILED",
                    "ci": None,
                    "rev_record_id": None,
                    "rev_digest": None,
                    "reason": "candidate_or_base_changed",
                }
            )
        elif any(v == "failure" for v in evidence.checks.values()):
            if old.phase != "CI":
                value = old.model_copy(
                    update={
                        "phase": "FAILED",
                        "ci": None,
                        "rev_record_id": None,
                        "rev_digest": None,
                        "reason": "CI_invalidated",
                    }
                )
            else:
                value = self._correction(old, "deterministic_CI_failed")
        elif any(v != "success" for v in evidence.checks.values()):
            if old.phase == "CI":
                return old
            value = old.model_copy(
                update={
                    "phase": "FAILED",
                    "ci": None,
                    "rev_record_id": None,
                    "rev_digest": None,
                    "reason": "CI_no_longer_successful",
                }
            )
        elif old.phase == "CI":
            review_available = self.store.attempt_available(old.session.packet, "REV")
            if review_available is None:
                raise LifecycleRejected("authority_pin_base_or_expiry")
            if review_available:
                value = old.model_copy(
                    update={"phase": "READY_REV", "ci": evidence, "reason": "exact_CI_passed"}
                )
            else:
                value = old.model_copy(
                    update={"phase": "FAILED", "reason": "independent_review_allowance_exhausted"}
                )
        else:
            return old  # Observation only, never renewed permission.
        return self._save(old, value, event_id)

    def _start_rev(
        self,
        lifecycle_id: UUID,
        version: int,
        event_id: UUID,
        handle: Any,
        *,
        startup: GitBatchStartup | None,
    ) -> Lifecycle:
        old = self._load(lifecycle_id, version)
        evidence = self._ci(old)
        if (
            old.phase != "READY_REV"
            or old.ci is None
            or not self._target_matches(old, evidence)
            or any(v != "success" for v in evidence.checks.values())
        ):
            raise LifecycleRejected("fresh_exact_successful_CI_before_REV_required")
        session = self.handoffs.bound_session(handle)
        self._new_session(old, session, old.corrections)
        target = session.packet.attempt.review_target
        if (
            session.packet.attempt.role != "REV"
            or target is None
            or old.dev_record_id is None
            or target.head_sha != old.candidate_sha
            or target.base_sha != old.session.packet.base_sha
            or target.implementation_attempt_id != old.session.lease_identity.attempt_id
            or target.implementation_session_id != old.session.packet.attempt.session_id
        ):
            raise LifecycleRejected("independent_exact_DEV_target_required")
        self._dev_receipt(old)
        self.handoffs._trusted_dev(session.packet, old.dev_record_id)
        return self._save(
            old,
            old.model_copy(
                update={
                    "phase": "REV",
                    "session": session,
                    "ci": evidence,
                    "used_attempts": (*old.used_attempts, session.lease_identity.attempt_id),
                    "reason": "independent_REV_started",
                }
            ),
            event_id,
            startup=startup,
        )

    def submit_rev(
        self, lifecycle_id: UUID, version: int, event_id: UUID, record_id: UUID
    ) -> Lifecycle:
        old = self._load(lifecycle_id, version)
        record = self.handoffs.records.read("reviews", record_id, REVRecord)
        if (
            old.phase != "REV"
            or record is None
            or record.session != old.session
            or record.report.dev_record_id != old.dev_record_id
            or record.report.reviewed_head_sha != old.candidate_sha
            or record.report.reviewed_base_sha != old.session.packet.base_sha
        ):
            raise LifecycleRejected("trusted_current_REV_receipt_required")
        evidence = self._ci(old)
        if not self._target_matches(old, evidence) or any(
            v != "success" for v in evidence.checks.values()
        ):
            return self.interrupt(lifecycle_id, version, event_id)
        assert old.dev_record_id is not None
        self._dev_receipt(old)
        self.handoffs._trusted_dev(old.session.packet, old.dev_record_id)
        value = old.model_copy(
            update={
                "phase": "RECONCILING",
                "rev_record_id": record.record_id,
                "rev_digest": content_hash(record.model_dump(mode="json")),
                "pending_verdict": record.report.verdict,
                "pending_outcome": "succeeded" if record.report.verdict == "PASS" else "failed",
                "reason": "REV_receipt_pending_exact_stop",
            }
        )
        return self._save(old, value, event_id)

    def interrupt(
        self,
        lifecycle_id: UUID,
        version: int,
        event_id: UUID,
        checkpoint: CheckpointSpec | None = None,
    ) -> Lifecycle:
        old = self._load(lifecycle_id, version)
        if old.phase not in {"DEV", "REV"}:
            raise LifecycleRejected("active_attempt_required")
        ref = (
            EvidenceReference(path=checkpoint.artifact_ref, content_hash=checkpoint.content_hash)
            if checkpoint
            else None
        )
        self.handoffs.preserve_interruption(
            old.session.lease_identity.attempt_id,
            ref,
            (ref,) if ref else (),
            "lifecycle_interrupted",
        )
        if checkpoint:
            self.scheduler.leases.checkpoint(old.session.lease_identity, checkpoint)
        self.scheduler.leases.require_reconciliation(old.session.lease_identity, "control_restart")
        return self._save(
            old,
            old.model_copy(
                update={
                    "phase": "RECONCILING",
                    "pending_outcome": "interrupted",
                    "ci": None,
                    "rev_record_id": None,
                    "rev_digest": None,
                    "pending_verdict": None,
                    "reason": "interrupted_checkpoint_retained",
                }
            ),
            event_id,
        )

    async def stop_owned(
        self,
        lifecycle_id: UUID,
        version: int,
        event_id: UUID,
        handle: Any,
        evidence: BoundaryEvidence,
    ) -> Lifecycle:
        old = self._load(lifecycle_id, version)
        request = getattr(handle, "request", None)
        if (
            old.phase not in {"DEV", "REV"}
            or not isinstance(request, ExecutionRequest)
            or request.attempt_id != old.session.lease_identity.attempt_id
            or request_hash(request) != old.session.request_hash
            or not self.scheduler.runner.owns_handle(handle, request)
        ):
            raise LifecycleRejected("owned_current_attempt_required")
        try:
            await self.scheduler.continue_owned(
                old.session.lease_identity, handle.request, handle, evidence
            )
        finally:
            # Even a failed/expired stop retains the original slot, local evidence
            # and reconciliation state; only the trusted verifier may release it.
            saved = self.interrupt(lifecycle_id, version, event_id)
        return saved

    def reconcile(
        self,
        lifecycle_id: UUID,
        version: int,
        event_id: UUID,
        verification_id: UUID,
        verifier: StopVerifier | None = None,
    ) -> Lifecycle:
        old = self._load(lifecycle_id, version)
        if old.phase != "RECONCILING" or old.pending_outcome is None:
            raise LifecycleRejected("pending_exact_attempt_required")
        if old.pending_outcome == "succeeded" and not old.has_positive_receipt:
            raise LifecycleRejected("matching_positive_receipt_required")
        identity = old.session.lease_identity
        attempt = self.scheduler.queue.get_attempt(identity.attempt_id)
        if attempt is None or attempt.identity != identity:
            raise LifecycleRejected("attempt_identity_changed")
        if attempt.state in {"leased", "running"}:
            try:
                attempt = self.scheduler.leases.report_outcome(identity, old.pending_outcome)
            except LeaseRejected:
                current = self.scheduler.queue.get_attempt(identity.attempt_id)
                if (
                    current is None
                    or current.identity != identity
                    or (
                        current.state in {"leased", "running"}
                        and self.handoffs.authoritative_now()
                        < min(current.deadline, current.lease_expires_at)
                    )
                ):
                    raise
                attempt = current
        outcome = old.pending_outcome
        interrupted_success = (
            old.has_positive_receipt
            and attempt.reported_outcome is None
            and (
                attempt.state in {"reconciling", "interrupted"}
                or (
                    attempt.state in {"leased", "running"}
                    and self.handoffs.authoritative_now()
                    >= min(attempt.deadline, attempt.lease_expires_at)
                )
            )
        )
        if interrupted_success:
            outcome = "interrupted"
        if (
            outcome == "interrupted"
            and verifier is not None
            and attempt.verification_id not in {None, verification_id}
        ):
            raise LifecycleRejected("attempt_stop_verification_changed")
        if (
            old.has_positive_receipt
            and attempt.verification_id is not None
            and (
                attempt.state != outcome
                or (outcome == "succeeded" and attempt.reported_outcome != "succeeded")
            )
        ):
            raise ReceiptStopConflict("positive_receipt_conflicts_with_verified_stop")
        # Existing lease transaction is the sole release authority. No record,
        # payload status or restart can replace its exact trusted stop verifier.
        stopped = self.scheduler.recover(
            identity,
            attempt.verification_id or verification_id,
            outcome,
            verifier=verifier,
            retry=False,
        )
        if interrupted_success:
            assert stopped.verification_id is not None
            return self._settle_interrupted_success(old, stopped.verification_id, event_id)
        if old.reason == _STARTUP_INTERRUPTION:
            value = self._failed_startup(old, "preparation_recovered_without_execution_permission")
        elif old.pending_outcome != "succeeded":
            value = self._correction(old, "attempt_failed_or_interrupted")
        elif (
            self.store.attempt_available(old.session.packet, old.session.packet.attempt.role)
            is None
        ):
            value = self._failed_startup(old, "authority_unavailable_after_exact_receipt_stop")
        elif old.session.packet.attempt.role == "DEV":
            value = old.model_copy(
                update={
                    "phase": "CI",
                    "pending_outcome": None,
                    "reason": "DEV_stopped_and_reconciled",
                }
            )
        else:
            assert old.dev_record_id is not None
            self._dev_receipt(old)
            self.handoffs._trusted_dev(old.session.packet, old.dev_record_id)
            evidence = self._ci(old)
            if (
                old.pending_verdict != "PASS"
                or not self._target_matches(old, evidence)
                or any(v != "success" for v in evidence.checks.values())
            ):
                value = self._correction(old, "REV_or_CI_rejected")
            else:
                if old.rev_record_id is None:
                    raise LifecycleRejected("trusted_REV_receipt_missing")
                review = self.handoffs.records.read("reviews", old.rev_record_id, REVRecord)
                if (
                    content_hash(review.model_dump(mode="json")) != old.rev_digest
                    or review.session != old.session
                    or review.report.verdict != "PASS"
                ):
                    raise LifecycleRejected("trusted_REV_receipt_changed")
                value = old.model_copy(
                    update={
                        "phase": "VALIDATED",
                        "pending_outcome": None,
                        "reason": "independent_REV_and_exact_CI_passed",
                    }
                )
        return self._save(old, value, event_id)

    def _settle_interrupted_success(
        self, old: Lifecycle, verification_id: UUID, event_id: UUID
    ) -> Lifecycle:
        failed = self._failed_startup(old, "positive_receipt_interrupted_after_reporting_loss")
        return self._save(
            old,
            failed.model_copy(update={"interrupted_success_verification_id": verification_id}),
            event_id,
        )
