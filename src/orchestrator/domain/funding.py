"""Capability evidence is diagnostic, never funding or execution authority."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StrictBool

FundingMode = Literal["subscription", "credits"]


class FundingContract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, revalidate_instances="always")


class FundingPathCapability(FundingContract):
    funding_mode: FundingMode
    authentication_interface: StrictBool
    quota_window_interface: StrictBool
    reset_time_interface: StrictBool
    token_activity_interface: StrictBool
    # No supported verifier/control was established for either path. These
    # literal negatives cannot be enabled by a flag, agent claim or credit grant.
    enforceable_funding_selection: Literal[False] = False
    prospective_consumption_bounds: Literal[False] = False
    bounded_reporting_latency: Literal[False] = False
    accounting_granularity_verified: Literal[False] = False
    balance_semantics_verified: Literal[False] = False
    final_funding_usage_verified: Literal[False] = False
    dispatch_enabled: Literal[False] = False


class FundingCapabilityReport(FundingContract):
    interface: Literal["codex-app-server-stdio"] = "codex-app-server-stdio"
    inspected_version: str
    evidence_date: Literal["2026-12-11"] = "2026-12-11"
    provenance: tuple[str, ...]
    subscription: FundingPathCapability
    credits: FundingPathCapability


class ConsumptionBoundClaim(FundingContract):
    """Unverified input retained only for rejection diagnostics.

    There is deliberately no `trusted` switch. A source string, schema-valid
    value or an exact attempt match cannot authenticate an upper bound.
    """

    attempt_id: UUID
    model: str = Field(min_length=1, max_length=100)
    reasoning: str = Field(min_length=1, max_length=20)
    funding_mode: FundingMode
    observed_at: AwareDatetime
    valid_until: AwareDatetime
    upper_bound: float = Field(strict=True, ge=0, allow_inf_nan=False)
    unit: str = Field(min_length=1, max_length=40)
    provenance: str = Field(min_length=1, max_length=200)


FundingGap = Literal[
    "funding_selection_unverified",
    "prospective_bounds_unsupported",
    "reporting_latency_unknown",
    "accounting_granularity_unknown",
    "final_funding_usage_unverified",
    "credit_balance_semantics_unknown",
    "funding_unknown",
    "funding_mismatch",
    "telemetry_missing",
    "telemetry_stale",
    "telemetry_invalid",
    "bounds_missing",
    "bounds_untrusted",
    "bounds_mismatch",
    "bounds_stale",
    "funding_revoked",
]


class FundingAssessment(FundingContract):
    attempt_id: UUID
    model: str
    reasoning: str
    funding_mode: FundingMode
    evaluated_at: AwareDatetime
    capability: FundingPathCapability
    gaps: tuple[FundingGap, ...] = Field(min_length=1)
    dispatch_enabled: Literal[False] = False
    # Token activity/estimated credit fields do not establish final charged
    # funding. Missing usage stays unknown, including for blocked attempts.
    actual_usage_units: None = None
    actual_usage_unit: None = None
    metered_fallback: Literal[False] = False


class FundingUsageReport(FundingContract):
    """Retrospective activity only; cannot settle a credit reservation."""

    source: Literal["account/usage/read"] = "account/usage/read"
    observed_at: AwareDatetime
    lifetime_tokens: int | None = Field(default=None, strict=True, ge=0)
    estimated_credit_micros: int | None = Field(default=None, strict=True, ge=0)
    native_usd_micros: int | None = Field(default=None, strict=True, ge=0)
    final_usage_verified: Literal[False] = False
    attributed_attempt_id: None = None
    funding_mode: None = None
