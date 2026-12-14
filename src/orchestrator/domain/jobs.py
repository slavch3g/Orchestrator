"""Queue records contain approved-scope references, never execution authority."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from orchestrator.domain.runner import Contract


class JobSpec(Contract):
    idempotency_key: str = Field(min_length=1, max_length=128)
    project_id: Literal["3d39f6ee-a82d-45c8-bbab-541b3bbc93b6"] = (
        "3d39f6ee-a82d-45c8-bbab-541b3bbc93b6"
    )
    repository: Literal["slavch3g/Orchestrator"] = "slavch3g/Orchestrator"
    issue_id: str = Field(pattern=r"^LLM-\d+$", max_length=32)
    batch_id: UUID
    manifest_revision: int = Field(gt=0)
    manifest_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    scope_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    policy_revision: str = Field(min_length=1, max_length=100)
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    role: Literal["DEV", "REV", "SUP"]
    provider: Literal["codex"] = "codex"
    model: str = Field(min_length=1, max_length=100)
    reasoning: str = Field(min_length=1, max_length=20)
    available_at: AwareDatetime
    expires_at: AwareDatetime
    time_budget_seconds: float = Field(gt=0, le=1800, allow_inf_nan=False)
    max_attempts: int = Field(default=1, ge=1, le=4)

    @model_validator(mode="after")
    def valid_window(self) -> "JobSpec":
        if self.available_at >= self.expires_at:
            raise ValueError("job availability must precede expiry")
        return self


class JobRecord(JobSpec):
    job_id: UUID
    state: Literal[
        "queued", "leased", "expired", "running", "reconciling", "succeeded", "failed", "cancelled"
    ]
    created_at: AwareDatetime


class AttemptRecord(Contract):
    attempt_id: UUID
    job_id: UUID
    attempt_number: int = Field(gt=0)
    worker_id: str
    state: Literal[
        "leased",
        "running",
        "reconciling",
        "succeeded",
        "failed",
        "timed_out",
        "interrupted",
        "cancelled",
    ]
    role: Literal["DEV", "REV", "SUP"]
    provider: Literal["codex"]
    model: str
    reasoning: str
    claimed_at: AwareDatetime
    deadline: AwareDatetime
    lease_id: UUID
    fencing_token: int = Field(gt=0)
    state_version: int = Field(gt=0)
    heartbeat_at: AwareDatetime
    lease_expires_at: AwareDatetime
    execution_ref: str | None = None
    reported_outcome: (
        Literal["succeeded", "failed", "timed_out", "interrupted", "cancelled"] | None
    ) = None
    reconciliation_reason: str | None = None
    ended_at: AwareDatetime | None = None
    verification_id: UUID | None = None
    stop_verification: "StopVerification | None" = None
    reconciled_retry: bool | None = None

    @property
    def identity(self) -> "LeaseIdentity":
        return LeaseIdentity(
            attempt_id=self.attempt_id,
            lease_id=self.lease_id,
            worker_id=self.worker_id,
            fencing_token=self.fencing_token,
        )


class LeaseIdentity(Contract):
    attempt_id: UUID
    lease_id: UUID
    worker_id: str = Field(min_length=1, max_length=100)
    fencing_token: int = Field(gt=0)


class CheckpointSpec(Contract):
    checkpoint_id: UUID
    artifact_ref: str = Field(min_length=1, max_length=512)
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def relative_artifact(self) -> "CheckpointSpec":
        from pathlib import PurePosixPath

        path = PurePosixPath(self.artifact_ref)
        if path.is_absolute() or ".." in path.parts or ":" in self.artifact_ref or str(path) == ".":
            raise ValueError("checkpoint requires a relative artifact reference")
        return self


class CheckpointRecord(CheckpointSpec):
    attempt_id: UUID
    lease_id: UUID
    fencing_token: int
    sequence: int
    created_at: AwareDatetime


class StopVerification(Contract):
    """Trusted verifier result, never accepted directly from an agent/worker."""

    verification_id: UUID
    verifier_id: UUID
    identity: LeaseIdentity
    state_version: int = Field(gt=0)
    execution_ref: str | None
    checkpoint_id: UUID | None
    checkpoint_hash: str | None
    observed_at: AwareDatetime
    process_stopped: Literal[True]
    worktree_reconciled: Literal[True]


def has_exact_terminal_stop(attempt: AttemptRecord) -> bool:
    proof = attempt.stop_verification
    return (
        attempt.state in {"succeeded", "failed", "timed_out", "interrupted", "cancelled"}
        and attempt.verification_id is not None
        and proof is not None
        and proof.identity == attempt.identity
        and proof.verification_id == attempt.verification_id
        and proof.execution_ref == attempt.execution_ref
        and proof.state_version + 1 == attempt.state_version
        and proof.process_stopped is True
        and proof.worktree_reconciled is True
        and attempt.reconciled_retry is False
    )


class JobClaim(Contract):
    job: JobRecord
    attempt: AttemptRecord


class ReconciliationTarget(JobClaim):
    checkpoint: CheckpointRecord | None


class IdempotencyConflict(Exception):
    """An operation ID was reused for a different request; no payload is logged."""


class LeaseRejected(Exception):
    """Ownership, state, expiry or reconciliation evidence did not match."""


class QueueUnavailable(Exception):
    """Connection/commit outcome unknown. Stop locally and reconcile; never redispatch."""
