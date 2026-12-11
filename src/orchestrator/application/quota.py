"""Deterministic 3% reserve policy over LLM-10 telemetry; no provider calls."""

from datetime import datetime, timedelta
from decimal import Decimal

from pydantic import ValidationError

from orchestrator.domain.quota import (
    QuotaContext,
    QuotaDecision,
    QuotaReason,
    QuotaRejected,
    SubscriptionObservation,
    WindowConsumption,
)
from orchestrator.domain.runner import QuotaSnapshot

MAX_AGE = timedelta(seconds=30)
RESERVE_THRESHOLD = Decimal("97")


def decide_quota(
    context: QuotaContext,
    snapshot: QuotaSnapshot | None,
    consumption: tuple[WindowConsumption, ...] | None,
    now: datetime,
) -> QuotaDecision:
    try:
        context = QuotaContext.model_validate(context)
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("aware authoritative clock required")
    except (ValidationError, TypeError, ValueError, AttributeError):
        raise QuotaRejected("invalid_quota_context") from None
    prior = context.prior
    if prior is not None and now < prior.evaluated_at:
        raise QuotaRejected("quota_clock_regressed")
    observed = prior.observed_at if prior else None
    resume = prior.resume_after if prior else None
    refresh = prior.refresh_after if prior else None

    def result(
        action: str,
        reason: QuotaReason,
        *,
        unsafe: bool = False,
        reset: datetime | None = None,
        until: datetime | None = None,
    ) -> QuotaDecision:
        nonlocal resume, refresh
        if reset is not None:
            resume = max(x for x in (resume, reset) if x is not None)
        if unsafe:
            refresh = max(x for x in (refresh, now) if x is not None)
        return QuotaDecision(
            action=action,
            reason=reason,
            operation=context.operation,
            evaluated_at=now,
            observed_at=observed,
            resume_after=resume,
            refresh_after=refresh,
            valid_until=until,
            reconciliation_required=action == "stop",
        )

    def deny(reason: QuotaReason, reset: datetime | None = None) -> QuotaDecision:
        return result(
            "stop" if context.operation == "continue" else "pause", reason, unsafe=True, reset=reset
        )

    if context.deadline <= now:
        return result("stop" if context.operation == "continue" else "defer", "deadline_expired")
    if snapshot is None:
        return deny("telemetry_missing")
    try:
        if not isinstance(snapshot, QuotaSnapshot):
            raise ValueError
        telemetry = SubscriptionObservation.model_validate(snapshot.model_dump(warnings="none"))
    except (ValidationError, ValueError, TypeError, AttributeError):
        return deny("telemetry_invalid")
    if observed is not None and telemetry.observed_at < observed:
        return deny("telemetry_out_of_order")
    age = now - telemetry.observed_at
    if age < timedelta(0) or age >= MAX_AGE:
        return deny("telemetry_stale")
    # Promote valid observation times even for explicit restriction/unknown data;
    # invalid/future timestamps never advance the shared watermark.
    observed = telemetry.observed_at
    if not telemetry.complete or not telemetry.windows:
        return deny("telemetry_unknown")
    if telemetry.ordinary_usage_allowed is not True:
        return deny("subscription_unavailable")
    if telemetry.restriction:
        return deny("provider_restricted")
    scopes = {w.scope for w in telemetry.windows}
    buckets = {s.split("/")[0] for s in scopes}
    if (
        len(scopes) != len(telemetry.windows)
        or "codex" not in buckets
        or scopes != {f"{b}/{kind}" for b in buckets for kind in ("primary", "secondary")}
    ):
        return deny("windows_inconsistent")
    for w in telemetry.windows:
        expected = 300 if w.scope.endswith("/primary") else 10080
        if (
            w.duration_minutes != expected
            or w.resets_at <= telemetry.observed_at
            or w.resets_at > telemetry.observed_at + timedelta(minutes=expected)
        ):
            return deny("windows_inconsistent")
    elapsed_resets = [w.resets_at for w in telemetry.windows if w.resets_at <= now]
    if elapsed_resets:
        return deny("reset_requires_refresh", max(elapsed_resets))
    try:
        if not isinstance(consumption, tuple) or not consumption:
            raise ValueError
        bounds = tuple(WindowConsumption.model_validate(x) for x in consumption)
        if len({x.scope for x in bounds}) != len(bounds) or {x.scope for x in bounds} != scopes:
            raise ValueError
    except (ValidationError, ValueError, TypeError, AttributeError):
        return deny("consumption_unknown")
    blocked = []
    exhausted = False
    for w in telemetry.windows:
        bound = next(x for x in bounds if x.scope == w.scope)
        upper = sum(
            (
                Decimal(str(x))
                for x in (
                    w.used_percent,
                    bound.unobserved_percent,
                    bound.requested_percent,
                    bound.granularity_percent,
                )
            ),
            Decimal(0),
        )
        if upper >= RESERVE_THRESHOLD:
            blocked.append(w.resets_at)
            exhausted = exhausted or w.used_percent >= 100
    if blocked:
        return deny("quota_exhausted" if exhausted else "reserve_reached", max(blocked))
    if resume is not None and now < resume:
        return result("stop" if context.operation == "continue" else "pause", "awaiting_reset")
    if resume is not None and telemetry.observed_at < resume:
        return deny("reset_requires_refresh")
    if refresh is not None and telemetry.observed_at <= refresh:
        return deny("refresh_required")
    # Clearing a pause needs fresh post-barrier telemetry, never merely a timer.
    resume = refresh = None
    if context.reservation == "reconciling":
        return result("stop", "reconciliation_required")
    if context.operation == "continue" and context.reservation != "self":
        return result("stop", "reservation_held")
    if context.operation == "dispatch" and context.reservation != "free":
        return result("defer", "reservation_held")
    if context.available_at > now:
        return result("defer", "not_available", until=context.available_at)
    return result(
        "dispatch",
        "eligible",
        until=min(
            context.deadline,
            telemetry.observed_at + MAX_AGE,
            *(w.resets_at for w in telemetry.windows),
        ),
    )
