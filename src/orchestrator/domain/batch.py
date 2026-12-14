"""One persistent flat batch; issue execution remains the existing LLM-13 lifecycle."""

from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Literal
from uuid import UUID

from pydantic import Field, model_validator

from orchestrator.domain.authorization import AuthorizationContract
from orchestrator.domain.intake import ManifestReference
from orchestrator.domain.jobs import CheckpointSpec
from orchestrator.domain.lifecycle import CIEvidence

type BatchTargetGuard = Callable[[str, str], AbstractContextManager[None]]


class BatchRun(AuthorizationContract):
    reference: ManifestReference
    version: int = Field(strict=True, gt=0)
    branch: str
    anchor_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    head_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    state: Literal["PREPARING", "READY", "ACTIVE", "DEFERRED", "FINAL_CHECKS"]
    active_issue: str | None = None
    completed: tuple[str, ...] = ()
    operations: tuple[UUID, ...] = ()
    total_seconds: float = Field(gt=0, allow_inf_nan=False)
    reserved_seconds: float = Field(default=0, ge=0, allow_inf_nan=False)
    checkpoint: CheckpointSpec | None = None
    sync_pending: str | None = None
    head_ci: CIEvidence | None = None
    reason: str = ""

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
        if self.state == "ACTIVE" and self.active_issue is None:
            raise ValueError("single active issue required")
        if self.state in {"PREPARING", "READY", "FINAL_CHECKS"} and self.active_issue is not None:
            raise ValueError("unexpected active issue")
        return self


class BatchRejected(ValueError):
    """Defer, preserve durable intent/checkpoint and never bypass existing gates."""


class BatchNotFound(BatchRejected):
    """No batch run exists for the approved reference."""
