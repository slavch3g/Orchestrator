"""Offline supported-interface assessment; no RPC, scraping or funding operation."""

import math
from datetime import datetime
from typing import Any

from orchestrator.domain.funding import (
    ConsumptionBoundClaim,
    FundingAssessment,
    FundingCapabilityReport,
    FundingGap,
    FundingMode,
    FundingPathCapability,
    FundingUsageReport,
)
from orchestrator.domain.runner import ExecutionRequest, QuotaSnapshot
from orchestrator.providers.codex_transport import VALIDATED_CODEX_VERSION


def parse_usage_activity(response: dict[str, Any], observed_at: datetime) -> FundingUsageReport:
    """Normalize already-received official activity; never query or infer charges."""

    def count(value: Any) -> int | None:
        return value if type(value) is int and value >= 0 else None

    summary = response.get("summary")
    thread = response.get("threadUsage")
    return FundingUsageReport(
        observed_at=observed_at,
        lifetime_tokens=count(summary.get("lifetimeTokens")) if isinstance(summary, dict) else None,
        estimated_credit_micros=(
            count(thread.get("estimatedUsageCreditsMicros")) if isinstance(thread, dict) else None
        ),
        native_usd_micros=(
            count(thread.get("nativeUsageUsdMicros")) if isinstance(thread, dict) else None
        ),
    )


def funding_capabilities() -> FundingCapabilityReport:
    """Protocol presence and historical observations are not current telemetry."""
    return FundingCapabilityReport(
        inspected_version=VALIDATED_CODEX_VERSION,
        provenance=(
            "https://learn.chatgpt.com/docs/app-server",
            "https://learn.chatgpt.com/docs/auth",
            "https://learn.chatgpt.com/docs/pricing",
            "docs/llm-10-capabilities.md",
            "docs/provider-funding-capabilities.md",
        ),
        subscription=FundingPathCapability(
            funding_mode="subscription",
            authentication_interface=True,
            quota_window_interface=True,
            reset_time_interface=True,
            token_activity_interface=True,
        ),
        credits=FundingPathCapability(
            funding_mode="credits",
            authentication_interface=False,
            quota_window_interface=False,
            reset_time_interface=False,
            token_activity_interface=True,
        ),
    )


def assess_funding(
    request: ExecutionRequest,
    now: datetime,
    *,
    observed_funding: FundingMode | None = None,
    quota: QuotaSnapshot | None = None,
    observation_age_seconds: float | None = None,
    bound: ConsumptionBoundClaim | None = None,
    revoked: bool = False,
) -> FundingAssessment:
    """Always deny until a supported trusted verifier is separately implemented.

    Optional inputs improve diagnostics only. Neither apparent freshness nor a
    provider-looking provenance string turns an unsupported claim into evidence.
    Current authorization/lease/quota/credit gates remain separate obligations.
    """
    capabilities = funding_capabilities()
    capability = (
        capabilities.subscription
        if request.funding_mode == "subscription"
        else capabilities.credits
    )
    gaps: list[FundingGap] = [
        "funding_selection_unverified",
        "prospective_bounds_unsupported",
        "reporting_latency_unknown",
        "accounting_granularity_unknown",
        "final_funding_usage_unverified",
    ]
    if request.funding_mode == "credits":
        gaps.append("credit_balance_semantics_unknown")
    if observed_funding is None:
        gaps.append("funding_unknown")
    elif observed_funding != request.funding_mode:
        gaps.append("funding_mismatch")
    if revoked:
        gaps.append("funding_revoked")
    if quota is None:
        gaps.append("telemetry_missing")
    else:
        if (
            observation_age_seconds is None
            or not math.isfinite(observation_age_seconds)
            or not 0 <= observation_age_seconds < 30
            or not 0 <= (now - quota.observed_at).total_seconds() < 30
        ):
            gaps.append("telemetry_stale")
        buckets = {window.scope.rsplit("/", 1)[0] for window in quota.windows}
        expected = {
            (f"{bucket}/{name}", duration)
            for bucket in buckets
            for name, duration in (("primary", 300), ("secondary", 10080))
        }
        if (
            not quota.complete
            or quota.ordinary_usage_allowed is not True
            or quota.restriction is not None
            or not buckets
            or "codex" not in buckets
            or len(quota.windows) != len(expected)
            or {(w.scope, w.duration_minutes) for w in quota.windows} != expected
            or any(w.resets_at <= now or w.used_percent >= 97 for w in quota.windows)
        ):
            gaps.append("telemetry_invalid")
    if bound is None:
        gaps.append("bounds_missing")
    else:
        # No supported prospective bound source is established, even for an
        # exact match. Historical averages, deadlines and assumed zero all deny.
        gaps.append("bounds_untrusted")
        if (
            bound.attempt_id != request.attempt_id
            or bound.model != request.model
            or bound.reasoning != request.reasoning
            or bound.funding_mode != request.funding_mode
        ):
            gaps.append("bounds_mismatch")
        if (
            not bound.observed_at <= now < bound.valid_until
            or (now - bound.observed_at).total_seconds() >= 30
        ):
            gaps.append("bounds_stale")
    return FundingAssessment(
        attempt_id=request.attempt_id,
        model=request.model,
        reasoning=request.reasoning,
        funding_mode=request.funding_mode,
        evaluated_at=now,
        capability=capability,
        gaps=tuple(gaps),
    )
