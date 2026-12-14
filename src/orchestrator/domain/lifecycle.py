"""Durable issue progression; records and verdicts never grant dispatch/merge authority."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from orchestrator.domain.authorization import AuthorizationContract
from orchestrator.domain.handoffs import SessionRecord, WorktreeRecord
from orchestrator.domain.jobs import LeaseIdentity
from orchestrator.domain.policy import TaskPacket

Phase = Literal["DEV", "CI", "READY_REV", "REV", "RECONCILING", "CORRECTION", "VALIDATED", "FAILED"]


def next_attempt_role(phase: Phase | None) -> Literal["DEV", "REV"] | None:
    if phase in {None, "CORRECTION"}:
        return "DEV"
    if phase == "READY_REV":
        return "REV"
    return None


class CIEvidence(AuthorizationContract):
    head_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    run_id: str = Field(min_length=1, max_length=100)
    observed_at: AwareDatetime
    # Exact required check identities are configured by trusted control, not the agent.
    checks: dict[str, Literal["success", "failure", "pending"]]


class Lifecycle(AuthorizationContract):
    lifecycle_id: UUID
    version: int = Field(strict=True, gt=0)
    phase: Phase
    corrections: int = Field(strict=True, ge=0, le=3)
    session: SessionRecord
    candidate_sha: str | None = Field(default=None, pattern=r"^[0-9a-f]{40}$")
    dev_record_id: UUID | None = None
    dev_digest: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    rev_record_id: UUID | None = None
    rev_digest: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    ci: CIEvidence | None = None
    pending_outcome: (
        Literal["succeeded", "failed", "timed_out", "interrupted", "cancelled"] | None
    ) = None
    pending_verdict: Literal["PASS", "CHANGES_REQUIRED", "INCOMPLETE"] | None = None
    interrupted_success_verification_id: UUID | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    used_attempts: tuple[UUID, ...]
    reason: str

    @property
    def has_positive_receipt(self) -> bool:
        return (
            self.phase == "RECONCILING"
            and self.pending_outcome == "succeeded"
            and self.candidate_sha is not None
            and self.dev_record_id is not None
            and self.dev_digest is not None
            and (
                self.session.packet.attempt.role == "DEV"
                and self.pending_verdict is None
                or self.session.packet.attempt.role == "REV"
                and self.pending_verdict == "PASS"
                and self.rev_record_id is not None
                and self.rev_digest is not None
            )
        )

    @model_validator(mode="after")
    def consistent(self) -> "Lifecycle":
        if self.interrupted_success_verification_id is not None and self.phase != "FAILED":
            raise ValueError("interrupted positive receipt requires a terminal disposition")
        if (
            len(set(self.used_attempts)) != len(self.used_attempts)
            or self.session.lease_identity.attempt_id not in self.used_attempts
        ):
            raise ValueError("unique append-only attempt identities required")
        if (
            self.phase not in {"CORRECTION", "FAILED"}
            and self.corrections != self.session.packet.attempt.correction_round
        ):
            raise ValueError("current session must use combined round")
        if self.phase in {"CI", "READY_REV", "REV", "VALIDATED"} and (
            self.candidate_sha is None or self.dev_record_id is None or self.dev_digest is None
        ):
            raise ValueError("trusted DEV candidate and receipt digest required")
        if self.phase in {"DEV", "CI", "READY_REV"} and self.session.packet.attempt.role != "DEV":
            raise ValueError("DEV session required")
        if self.phase in {"REV", "VALIDATED"} and self.session.packet.attempt.role != "REV":
            raise ValueError("independent REV session required")
        if self.phase in {"READY_REV", "REV", "VALIDATED"} and (
            self.ci is None
            or not self.ci.checks
            or any(v != "success" for v in self.ci.checks.values())
            or self.ci.head_sha != self.candidate_sha
            or self.ci.base_sha != self.session.packet.base_sha
        ):
            raise ValueError("exact successful CI required")
        if self.phase == "VALIDATED" and (
            self.rev_record_id is None
            or self.rev_digest is None
            or self.pending_outcome is not None
        ):
            raise ValueError("settled independent review required")
        return self


class LifecycleRejected(Exception):
    """Keep reservations/evidence and reconcile; never infer successful completion."""


class ReceiptStopConflict(LifecycleRejected):
    """A positive receipt disagrees with a terminal lease that already has a stop."""


class PreparationIntent(AuthorizationContract):
    lifecycle_id: UUID
    lifecycle_version: int = Field(strict=True, ge=0)
    packet: TaskPacket
    worktree: WorktreeRecord
    lease_identity: LeaseIdentity
    request_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    deadline: AwareDatetime
    remaining_seconds: float = Field(gt=0, le=1800, allow_inf_nan=False)
    monotonic_deadline: float = Field(gt=0, allow_inf_nan=False)
    prepared_at: AwareDatetime
    phase: Literal["prepared", "dispatching", "registered", "reconciling", "resolved"] = "prepared"


def correction(state: Lifecycle, reason: str, *, approved_limit: int) -> Lifecycle:
    exhausted = state.corrections >= approved_limit
    return state.model_copy(
        update={
            "phase": "FAILED" if exhausted else "CORRECTION",
            "corrections": state.corrections if exhausted else state.corrections + 1,
            "ci": None,
            "rev_record_id": None,
            "rev_digest": None,
            "pending_outcome": None,
            "pending_verdict": None,
            "reason": reason,
        }
    )
