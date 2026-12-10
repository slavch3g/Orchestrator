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

    @model_validator(mode="after")
    def valid_window(self) -> "JobSpec":
        if self.available_at >= self.expires_at:
            raise ValueError("job availability must precede expiry")
        return self


class JobRecord(JobSpec):
    job_id: UUID
    state: Literal["queued", "leased", "expired"]
    created_at: AwareDatetime


class AttemptRecord(Contract):
    attempt_id: UUID
    job_id: UUID
    attempt_number: int = Field(gt=0)
    worker_id: str
    state: Literal["leased"]
    role: Literal["DEV", "REV", "SUP"]
    provider: Literal["codex"]
    model: str
    reasoning: str
    claimed_at: AwareDatetime
    deadline: AwareDatetime


class JobClaim(Contract):
    job: JobRecord
    attempt: AttemptRecord


class IdempotencyConflict(Exception):
    """An operation ID was reused for a different request; no payload is logged."""
