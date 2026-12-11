"""Bounded DEV/CI/independent REV progression; no activation, merge or agent API."""

from typing import Any, Protocol
from uuid import UUID

from orchestrator.application.leases import StopVerifier
from orchestrator.application.scheduler import Scheduler, request_hash
from orchestrator.application.worktree_handoffs import PacketContext, WorktreeHandoffs
from orchestrator.domain.handoffs import (
    DEVRecord,
    EvidenceReference,
    REVRecord,
    SessionRecord,
    WorktreeRecord,
)
from orchestrator.domain.jobs import CheckpointSpec
from orchestrator.domain.lifecycle import CIEvidence, Lifecycle, LifecycleRejected, correction
from orchestrator.domain.policy import content_hash
from orchestrator.domain.runner import ExecutionRequest
from orchestrator.domain.scheduler import BoundaryEvidence


class LifecycleStore(Protocol):
    def find(self, batch_id: UUID, issue_id: str) -> Lifecycle | None: ...
    def get(self, lifecycle_id: UUID) -> Lifecycle: ...
    def save(
        self, value: Lifecycle, expected_version: int, event_id: UUID, command_hash: str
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

    def _load(self, lifecycle_id: UUID, version: int) -> Lifecycle:
        value = self.store.get(lifecycle_id)
        if value.version != version:
            raise LifecycleRejected("lifecycle_version_conflict")
        return value

    def _save(self, old: Lifecycle | None, value: Lifecycle, event_id: UUID) -> Lifecycle:
        expected = old.version if old else 0
        value = Lifecycle.model_validate(
            value.model_copy(update={"version": expected + 1}).model_dump()
        )
        return self.store.save(
            value, expected, event_id, content_hash(value.model_dump(mode="json"))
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
        return self.handoffs.prepare(context, dev_record_id=dev_id)

    def start_dev(
        self, lifecycle_id: UUID, event_id: UUID, handle: Any, *, version: int = 0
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
        return self._save(old, value, event_id)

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
        age = (self.handoffs.clock.utcnow() - evidence.observed_at).total_seconds()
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
                value = correction(old, "deterministic_CI_failed")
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
            value = old.model_copy(
                update={"phase": "READY_REV", "ci": evidence, "reason": "exact_CI_passed"}
            )
        else:
            return old  # Observation only, never renewed permission.
        return self._save(old, value, event_id)

    def start_rev(self, lifecycle_id: UUID, version: int, event_id: UUID, handle: Any) -> Lifecycle:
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
        identity = old.session.lease_identity
        attempt = self.scheduler.queue.get_attempt(identity.attempt_id)
        if attempt is None or attempt.identity != identity:
            raise LifecycleRejected("attempt_identity_changed")
        if attempt.state in {"leased", "running"}:
            self.scheduler.leases.report_outcome(identity, old.pending_outcome)
        # Existing lease transaction is the sole release authority. No record,
        # payload status or restart can replace its exact trusted stop verifier.
        self.scheduler.recover(
            identity,
            attempt.verification_id or verification_id,
            old.pending_outcome,
            verifier=verifier,
            retry=False,
        )
        if old.pending_outcome != "succeeded":
            value = correction(old, "attempt_failed_or_interrupted")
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
                value = correction(old, "REV_or_CI_rejected")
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
