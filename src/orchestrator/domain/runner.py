"""Provider-neutral execution envelopes. Model output never grants authorization."""

from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue, model_validator

from orchestrator.domain.funding import FundingAssessment, FundingCapabilityReport, FundingMode


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Outcome(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"
    BLOCKED = "blocked"


class ExecutionRequest(Contract):
    schema_version: Literal[1] = 1
    attempt_id: UUID
    role: Literal["DEV", "REV", "SUP"]
    repository: Literal["slavch3g/Orchestrator"] = "slavch3g/Orchestrator"
    issue_id: str = Field(pattern=r"^LLM-\d+$")
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    worktree: Path
    instructions: str = Field(min_length=1, max_length=100_000, repr=False)
    model: str = Field(min_length=1, max_length=100)
    reasoning: str = Field(min_length=1, max_length=20)
    funding_mode: FundingMode = "subscription"
    deadline: AwareDatetime
    time_budget_seconds: float = Field(default=1800, gt=0, le=1800)
    sandbox: Literal["read-only", "workspace-write"] = "read-only"
    # Optional worker-local bound for prepared work. Never renew on binding or
    # transport; control must use the exact request issued on this clock domain.
    monotonic_deadline: float | None = Field(default=None, gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_scope(self) -> "ExecutionRequest":
        if not self.worktree.is_absolute():
            raise ValueError("worktree must be absolute")
        if self.role in {"REV", "SUP"} and self.sandbox != "read-only":
            raise ValueError("REV and SUP source access must be read-only")
        return self


class AgentPayload(Contract):
    """Untrusted structured output, distinct from the runner's trusted outcome."""

    status: Literal["completed", "checkpoint", "failed"]
    summary: str = Field(min_length=1, max_length=4000)
    evidence: list[str] = Field(max_length=20)
    checkpoint: str | None = Field(max_length=4000)
    handoff: dict[str, JsonValue] | None = None


class ModelMetadata(Contract):
    requested_model: str
    requested_reasoning: str
    reported_model: str | None = None
    reported_reasoning: str | None = None
    source: str | None = None


class QuotaWindow(Contract):
    scope: str
    used_percent: float = Field(ge=0, le=100)
    duration_minutes: int = Field(gt=0)
    resets_at: AwareDatetime


class QuotaSnapshot(Contract):
    observed_at: AwareDatetime
    windows: tuple[QuotaWindow, ...] = ()
    ordinary_usage_allowed: bool | None = None
    complete: bool = False
    restriction: str | None = None


class AccountStatus(Contract):
    auth_type: Literal["chatgpt", "apiKey", "unknown"] = "unknown"
    plan: str | None = None


class CapabilityReport(Contract):
    interface: Literal["codex-app-server-stdio"] = "codex-app-server-stdio"
    version: str | None
    validated_version: bool
    subscription_authentication: bool
    model_selection: bool
    reasoning_selection: bool
    permission_profiles: bool
    headless: bool
    structured_events: bool
    structured_results: bool
    session_resume: bool
    cancellation: bool
    deadlines: bool
    monotonic_timing: bool
    quota_telemetry: bool
    funding: FundingCapabilityReport | None = None
    metered_fallback: Literal[False] = False
    limitations: tuple[str, ...] = ()


class RunnerEvent(Contract):
    """Allowlisted lifecycle metadata only; never raw provider messages/logs."""

    kind: str
    at: AwareDatetime
    elapsed_seconds: float = Field(ge=0)
    remaining_seconds: float = Field(ge=0)


class ExecutionCheckpoint(Contract):
    schema_version: Literal[1] = 1
    attempt_id: UUID
    repository: Literal["slavch3g/Orchestrator"]
    issue_id: str = Field(pattern=r"^LLM-\d+$")
    role: Literal["DEV", "REV", "SUP"]
    base_sha: str
    worktree: Path
    thread_id: str
    turn_id: str | None
    recorded_at: AwareDatetime
    process_stopped: bool
    requires_reconciliation: bool


class ExecutionResult(Contract):
    schema_version: Literal[1] = 1
    attempt_id: UUID
    outcome: Outcome
    started_at: AwareDatetime
    deadline: AwareDatetime
    ended_at: AwareDatetime
    elapsed_seconds: float = Field(ge=0)
    deadline_overrun_seconds: float = Field(default=0, ge=0)
    metadata: ModelMetadata
    funding: FundingAssessment | None = None
    payload: AgentPayload | None = None
    checkpoint: ExecutionCheckpoint | None = None
    error_code: str | None = None
    process_stopped: bool
    events: tuple[RunnerEvent, ...]


def utc_timestamp(value: datetime) -> str:
    return value.isoformat()
