"""One persistent flat batch; issue execution remains the existing LLM-13 lifecycle."""

from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Literal
from uuid import UUID

from pydantic import Field, model_validator

from orchestrator.domain.authorization import AuthorizationContract
from orchestrator.domain.batch_pr import BatchPRConfirmation, BatchPRRequest
from orchestrator.domain.intake import ManifestReference
from orchestrator.domain.jobs import CheckpointSpec, LeaseIdentity
from orchestrator.domain.lifecycle import CIEvidence

type BatchTargetGuard = Callable[[str, str], AbstractContextManager[None]]


class StoppedBatchAttempt(AuthorizationContract):
    attempt_id: UUID
    verification_id: UUID
    role: Literal["DEV", "REV"]
    correction: int = Field(ge=0, le=3)
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    outcome: Literal["succeeded", "failed", "timed_out", "interrupted", "cancelled"]
    registered: bool = True
    verdict: Literal["PASS", "CHANGES_REQUIRED", "INCOMPLETE"] | None = None
    candidate_sha: str | None = Field(
        default=None, pattern=r"^[0-9a-f]{40}$", exclude_if=lambda value: value is None
    )
    reserved_seconds: float | None = Field(
        default=None, gt=0, le=1800, exclude_if=lambda value: value is None
    )

    @property
    def log_outcome(self) -> str:
        if self.verdict == "CHANGES_REQUIRED":
            return "changes_required"
        return "passed" if self.outcome == "succeeded" else self.outcome


class BatchFailure(StoppedBatchAttempt):
    issue_id: str = Field(pattern=r"^LLM-[1-9][0-9]*$")
    lifecycle_id: UUID
    reason: str = Field(min_length=1, max_length=1000)
    attempts: tuple[StoppedBatchAttempt, ...] = ()

    @model_validator(mode="after")
    def exact_terminal_attempt(self) -> "BatchFailure":
        if self.attempts and (
            self.attempts[-1].model_dump()
            != self.model_dump(exclude={"issue_id", "lifecycle_id", "reason", "attempts"})
            or len({item.attempt_id for item in self.attempts}) != len(self.attempts)
        ):
            raise ValueError("unique stop history must end at the recorded terminal attempt")
        return self


class UnboundBatchClaim(AuthorizationContract):
    identity: LeaseIdentity
    job_id: UUID
    verification_id: UUID
    state_version: int = Field(gt=0)


class BatchRun(AuthorizationContract):
    reference: ManifestReference
    version: int = Field(strict=True, gt=0)
    branch: str
    anchor_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    head_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    state: Literal["PREPARING", "READY", "ACTIVE", "DEFERRED", "FINAL_CHECKS"]
    active_issue: str | None = None
    completed: tuple[str, ...] = ()
    failures: tuple[BatchFailure, ...] = Field(default=(), exclude_if=lambda v: not v)
    operations: tuple[UUID, ...] = ()
    total_seconds: float = Field(gt=0, allow_inf_nan=False)
    reserved_seconds: float = Field(default=0, ge=0, allow_inf_nan=False)
    checkpoint: CheckpointSpec | None = None
    sync_pending: str | None = None
    head_ci: CIEvidence | None = None
    reason: str = ""
    unbound_claim: UnboundBatchClaim | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    final_pr_request: BatchPRRequest | None = Field(default=None, exclude_if=lambda v: v is None)
    final_pr_confirmation: BatchPRConfirmation | None = Field(
        default=None, exclude_if=lambda v: v is None
    )

    @model_validator(mode="after")
    def consistent(self) -> "BatchRun":
        if self.branch != f"batch/{self.reference.batch_id}":
            raise ValueError("exact batch branch required")
        if self.reserved_seconds > self.total_seconds:
            raise ValueError("aggregate allowance exhausted")
        if len(set(self.completed)) != len(self.completed) or len(set(self.operations)) != len(
            self.operations
        ):
            raise ValueError("unique append-only completion history required")
        if len(self.completed) != len(self.operations) or self.active_issue in self.completed:
            raise ValueError("completion/active identity mismatch")
        failed = {item.issue_id for item in self.failures}
        if (
            len(failed) != len(self.failures)
            or failed.intersection(self.completed)
            or self.active_issue in failed
        ):
            raise ValueError("unique failed issues must remain outside completion and selection")
        if self.state == "ACTIVE" and self.active_issue is None:
            raise ValueError("single active issue required")
        if self.unbound_claim is not None and (self.state != "DEFERRED" or not self.active_issue):
            raise ValueError("unbound claim requires a retained deferred selection")
        if self.state in {"PREPARING", "READY", "FINAL_CHECKS"} and self.active_issue is not None:
            raise ValueError("unexpected active issue")
        if self.final_pr_request is not None:
            request = self.final_pr_request
            confirmation = self.final_pr_confirmation
            binding = request.evidence.scope.binding
            pin = binding.policy
            if (
                self.state != "FINAL_CHECKS"
                or self.sync_pending is not None
                or self.failures
                or (pin.batch_id, pin.manifest_revision, pin.manifest_hash)
                != (self.reference.batch_id, self.reference.revision, self.reference.sha256)
                or (binding.anchor_sha, binding.head_sha) != (self.anchor_sha, self.head_sha)
                or (binding.task_ids, binding.operations) != (self.completed, self.operations)
                or self.version != request.journal_version + (confirmation is not None)
                or (confirmation is not None and not confirmation.matches(request))
            ):
                raise ValueError("final PR evidence must bind the exact settled batch")
        elif self.final_pr_confirmation is not None:
            raise ValueError("final PR confirmation requires an existing request")
        return self


class BatchRejected(ValueError):
    """Defer, preserve durable intent/checkpoint and never bypass existing gates."""


class BatchNotFound(BatchRejected):
    """No batch run exists for the approved reference."""
