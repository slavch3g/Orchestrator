"""Subscription-wide quota evidence; job lifecycle never clears these barriers."""

import hashlib
import json
from datetime import UTC, datetime

from pydantic import ValidationError

from orchestrator.application.quota import MAX_AGE, decide_quota
from orchestrator.domain.quota import (
    QuotaContext,
    QuotaDecision,
    SubscriptionObservation,
    SubscriptionQuotaState,
    WindowConsumption,
)
from orchestrator.domain.runner import QuotaSnapshot


def assess_subscription(
    prior: SubscriptionQuotaState,
    snapshot: QuotaSnapshot | None,
    consumption: tuple[WindowConsumption, ...] | None,
    now: datetime,
) -> SubscriptionQuotaState:
    context = QuotaContext(
        operation="dispatch",
        reservation="free",
        available_at=now,
        deadline=now + MAX_AGE,
        prior=prior.decision,
    )
    decision = decide_quota(context, snapshot, consumption, now)
    digest = prior.observation_hash
    candidate = None
    try:
        if isinstance(snapshot, QuotaSnapshot):
            candidate = SubscriptionObservation.model_validate(snapshot.model_dump(warnings="none"))
            if not 0 <= (now - candidate.observed_at).total_seconds() < MAX_AGE.total_seconds():
                candidate = None
    except (ValidationError, TypeError, ValueError, AttributeError):
        candidate = None
    if candidate is not None:
        previous_time = prior.decision.observed_at if prior.decision else None
        data = candidate.model_dump(mode="json")
        data["observed_at"] = candidate.observed_at.astimezone(UTC).isoformat()
        data["windows"] = [
            dict(w.model_dump(mode="json"), resets_at=w.resets_at.astimezone(UTC).isoformat())
            for w in sorted(candidate.windows, key=lambda x: x.scope)
        ]
        fingerprint = hashlib.sha256(
            json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        if previous_time is None or candidate.observed_at > previous_time:
            digest = fingerprint
        elif candidate.observed_at == previous_time:
            if digest is not None and digest != fingerprint:
                # Preserve the more restrictive computed reset barrier too.
                decision = decision.model_copy(
                    update={
                        "action": "pause",
                        "reason": "telemetry_conflict",
                        "valid_until": None,
                        "refresh_after": max(
                            x for x in (now, decision.refresh_after) if x is not None
                        ),
                        "reconciliation_required": False,
                    }
                )
            elif digest is None:
                digest = fingerprint
    return SubscriptionQuotaState(
        version=prior.version + 1, decision=decision, observation_hash=digest
    )


def combined_prior(shared: QuotaDecision, job: QuotaDecision | None) -> QuotaDecision:
    if job is None:
        return shared
    values = {}
    for key in ("evaluated_at", "observed_at", "resume_after", "refresh_after"):
        candidates = [x for x in (getattr(shared, key), getattr(job, key)) if x is not None]
        values[key] = max(candidates) if candidates else None
    # This is prior evidence, not a permission; job deadlines do not enter the
    # subscription assessment and job stop authority remains separately fenced.
    return shared.model_copy(update=values)
