"""Finite integer-unit credit accounting. Objects never enable live dispatch."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, StrictBool, model_validator

from orchestrator.domain.authorization import AuthorizationContract, ModelEnvelope, Role
from orchestrator.domain.jobs import LeaseIdentity

MAX_UNITS = 2**63 - 1


class CreditTask(AuthorizationContract):
    issue_id: str = Field(pattern=r"^LLM-\d+$")
    role: Role
    scope_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


class CreditPermission(AuthorizationContract):
    authorization_id: UUID
    revision: int = Field(strict=True, gt=0)
    batch_id: UUID
    manifest_revision: int = Field(strict=True, gt=0)
    manifest_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    provider: Literal["codex"] = "codex"
    account_ref: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,80}$")
    unit: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,32}$")
    enabled: StrictBool = False
    cap_units: int = Field(strict=True, gt=0, le=MAX_UNITS)
    approved_by: Literal["Georgi"]
    approved_at: AwareDatetime
    not_before: AwareDatetime
    expires_at: AwareDatetime
    models: tuple[ModelEnvelope, ...] = Field(min_length=1)
    tasks: tuple[CreditTask, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def valid_permission(self) -> "CreditPermission":
        if self.not_before >= self.expires_at or self.approved_at >= self.expires_at:
            raise ValueError("invalid credit permission window")
        if len({(t.issue_id, t.role) for t in self.tasks}) != len(self.tasks):
            raise ValueError("duplicate credit task")
        if len({m.model for m in self.models}) != len(self.models):
            raise ValueError("duplicate credit model")
        return self


class CreditCapability(AuthorizationContract):
    """Trusted provider-port evidence; defaults unsupported. Fixtures are not live proof."""

    purchased_credits_distinct: StrictBool = False
    balance_verified: StrictBool = False
    conservative_bounds_verified: StrictBool = False
    final_usage_verified: StrictBool = False


class CreditTelemetry(AuthorizationContract):
    observation_id: UUID
    provider: Literal["codex"] = "codex"
    account_ref: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,80}$")
    unit: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,32}$")
    observed_at: AwareDatetime
    balance_covers_through: AwareDatetime | None = None
    available_units: int | None = Field(default=None, strict=True, ge=0, le=MAX_UNITS)
    unobserved_external_units: int | None = Field(default=None, strict=True, ge=0, le=MAX_UNITS)
    granularity_units: int | None = Field(default=None, strict=True, ge=0, le=MAX_UNITS)
    capability: CreditCapability = CreditCapability()

    @model_validator(mode="after")
    def valid_coverage(self) -> "CreditTelemetry":
        if self.balance_covers_through and self.balance_covers_through > self.observed_at:
            raise ValueError("balance coverage cannot follow observation")
        return self


class CreditReservationRequest(AuthorizationContract):
    reservation_id: UUID
    batch_id: UUID
    job_id: UUID
    authorization_id: UUID
    authorization_revision: int = Field(strict=True, gt=0)
    account_ref: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,80}$")
    unit: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,32}$")
    identity: LeaseIdentity
    upper_bound_units: int = Field(strict=True, gt=0, le=MAX_UNITS)


class CreditReservation(AuthorizationContract):
    request: CreditReservationRequest
    recorded_at: AwareDatetime


class FinalCreditUsage(AuthorizationContract):
    reservation_id: UUID
    provider: Literal["codex"] = "codex"
    account_ref: str
    unit: str
    identity: LeaseIdentity
    verification_id: UUID
    observed_at: AwareDatetime
    actual_units: int = Field(strict=True, ge=0, le=MAX_UNITS)
    final_usage_verified: StrictBool = False


class CreditSettlementRequest(AuthorizationContract):
    settlement_id: UUID
    usage: FinalCreditUsage


class CreditSettlement(AuthorizationContract):
    request: CreditSettlementRequest
    recorded_at: AwareDatetime
    state: Literal["settled", "overrun"]


class CreditPermit(AuthorizationContract):
    reservation_id: UUID
    authorization_id: UUID
    evaluated_at: AwareDatetime
    valid_until: AwareDatetime
    live_dispatch_enabled: Literal[False] = False

    @model_validator(mode="after")
    def positive_validity(self) -> "CreditPermit":
        if self.valid_until <= self.evaluated_at:
            raise ValueError("expired credit permission snapshot")
        return self


class CreditDenied(Exception):
    """No new credit authority. Existing holds/audit remain intact."""


class CreditConflict(CreditDenied):
    """Operation/attempt identity reused with different accounting data."""


class CreditUnavailable(Exception):
    """Unknown control/commit state: stop, recover exact IDs, never spend/retry blindly."""
