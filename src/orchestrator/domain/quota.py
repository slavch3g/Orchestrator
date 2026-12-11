"""Subscription-only quota contracts; telemetry never supplies execution authority."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, ConfigDict, Field, StrictBool, model_validator

from orchestrator.domain.runner import Contract


class QuotaContract(Contract):
    model_config = ConfigDict(extra="forbid", frozen=True, revalidate_instances="always")


class WindowReading(QuotaContract):
    scope: str = Field(pattern=r"^[^/]+/(primary|secondary)$", max_length=100)
    used_percent: float = Field(strict=True, ge=0, le=100, allow_inf_nan=False)
    duration_minutes: int = Field(strict=True, gt=0)
    resets_at: AwareDatetime


class SubscriptionObservation(QuotaContract):
    observed_at: AwareDatetime
    windows: tuple[WindowReading, ...]
    ordinary_usage_allowed: StrictBool | None = None
    complete: StrictBool = False
    restriction: str | None = None


class WindowConsumption(QuotaContract):
    """Trusted upper bounds in percentage points, never a model's estimate.

    unobserved covers all in-flight usage not yet reflected in telemetry.
    requested covers proposed work through the next check AND bounded safe stop.
    Missing/unknown bounds must be represented by absent consumption, not zero.
    """

    scope: str = Field(min_length=1, max_length=100)
    unobserved_percent: float = Field(strict=True, ge=0, le=100, allow_inf_nan=False)
    requested_percent: float = Field(strict=True, ge=0, le=100, allow_inf_nan=False)
    granularity_percent: float = Field(strict=True, ge=0, le=100, allow_inf_nan=False)


QuotaAction = Literal["dispatch", "pause", "defer", "stop"]
QuotaReason = Literal[
    "eligible",
    "telemetry_missing",
    "telemetry_invalid",
    "telemetry_unknown",
    "telemetry_stale",
    "telemetry_out_of_order",
    "telemetry_conflict",
    "subscription_unavailable",
    "provider_restricted",
    "windows_inconsistent",
    "reset_requires_refresh",
    "consumption_unknown",
    "reserve_reached",
    "quota_exhausted",
    "awaiting_reset",
    "refresh_required",
    "deadline_expired",
    "not_available",
    "reservation_held",
    "reconciliation_required",
    "job_not_eligible",
]


class QuotaDecision(QuotaContract):
    action: QuotaAction
    reason: QuotaReason
    operation: Literal["dispatch", "continue"]
    evaluated_at: AwareDatetime
    observed_at: AwareDatetime | None
    resume_after: AwareDatetime | None
    refresh_after: AwareDatetime | None
    valid_until: AwareDatetime | None
    reconciliation_required: bool
    funding_mode: Literal["subscription"] = "subscription"
    metered_fallback: Literal[False] = False

    @model_validator(mode="after")
    def positive_dispatch_validity(self) -> "QuotaDecision":
        if self.action == "dispatch" and (
            self.valid_until is None or self.valid_until <= self.evaluated_at
        ):
            raise ValueError("dispatch must have positive remaining validity")
        return self


class QuotaContext(QuotaContract):
    operation: Literal["dispatch", "continue"]
    reservation: Literal["free", "self", "other", "reconciling"]
    available_at: AwareDatetime
    deadline: AwareDatetime
    prior: QuotaDecision | None = None
    funding_mode: Literal["subscription"] = "subscription"


class QuotaState(QuotaContract):
    job_id: UUID
    version: int = Field(strict=True, gt=0)
    attempt_id: UUID | None
    fencing_token: int | None = Field(strict=True, gt=0)
    decision: QuotaDecision

    @model_validator(mode="after")
    def valid_identity(self) -> "QuotaState":
        if (self.attempt_id is None) != (self.fencing_token is None):
            raise ValueError("attempt/fence must be present together")
        return self


class QuotaRejected(Exception):
    """Invalid/stale ownership or policy input. Never dispatch or release."""


class QuotaUnavailable(Exception):
    """No authoritative control data/commit outcome. Stop locally and reconcile."""


class SubscriptionQuotaState(QuotaContract):
    subscription_id: Literal[1] = 1
    version: int = Field(strict=True, ge=0)
    decision: QuotaDecision | None = None
    observation_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
