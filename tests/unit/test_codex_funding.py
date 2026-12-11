import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError

from orchestrator.domain.funding import ConsumptionBoundClaim, FundingPathCapability
from orchestrator.domain.runner import ExecutionCheckpoint, ExecutionRequest, Outcome
from orchestrator.providers.codex import CodexAdapter, parse_quota
from orchestrator.providers.codex_funding import (
    assess_funding,
    funding_capabilities,
    parse_usage_activity,
)
from tests.unit.test_codex_runner import FakeTransport, quota


@pytest.fixture
def execution_request() -> ExecutionRequest:
    from pathlib import Path

    return ExecutionRequest(
        attempt_id=uuid4(),
        role="DEV",
        issue_id="LLM-48",
        base_sha="a" * 40,
        worktree=Path("/synthetic/orchestrator"),
        instructions="synthetic",
        model="authorized-model",
        reasoning="xhigh",
        deadline=datetime.now(UTC) + timedelta(minutes=5),
    )


def claim(
    execution_request: ExecutionRequest, now: datetime, **updates: Any
) -> ConsumptionBoundClaim:
    values = {
        "attempt_id": execution_request.attempt_id,
        "model": execution_request.model,
        "reasoning": execution_request.reasoning,
        "funding_mode": execution_request.funding_mode,
        "observed_at": now,
        "valid_until": now + timedelta(seconds=20),
        "upper_bound": 1.0,
        "unit": "percent",
        "provenance": "unsupported-assertion",
    }
    values.update(updates)
    return ConsumptionBoundClaim.model_validate(values)


def test_funding_capabilities_are_independent_and_offline() -> None:
    report = funding_capabilities()
    assert report.subscription.authentication_interface
    assert report.subscription.quota_window_interface
    assert report.subscription.reset_time_interface
    assert not report.credits.authentication_interface
    assert not report.credits.quota_window_interface
    for path in (report.subscription, report.credits):
        assert path.token_activity_interface
        assert not path.dispatch_enabled
        assert not path.enforceable_funding_selection
        assert not path.prospective_consumption_bounds
        assert not path.bounded_reporting_latency
        assert not path.accounting_granularity_verified
        assert not path.final_funding_usage_verified
    assert report.inspected_version == "0.176.0-alpha.10"
    assert report.provenance


@pytest.mark.parametrize("mode", ["subscription", "credits"])
def test_missing_capabilities_never_become_zero_usage(
    execution_request: ExecutionRequest, mode: str
) -> None:
    execution_request = ExecutionRequest.model_validate(
        {**execution_request.model_dump(), "funding_mode": mode}
    )
    result = assess_funding(execution_request, datetime.now(UTC))
    assert not result.dispatch_enabled
    assert {"funding_unknown", "telemetry_missing", "bounds_missing"} <= set(result.gaps)
    assert result.actual_usage_units is None and result.actual_usage_unit is None
    assert result.attempt_id == execution_request.attempt_id
    assert (
        result.model == execution_request.model and result.reasoning == execution_request.reasoning
    )
    assert not result.metered_fallback
    assert ("credit_balance_semantics_unknown" in result.gaps) == (mode == "credits")


@pytest.mark.parametrize(
    "mode,observed", [("subscription", "credits"), ("credits", "subscription")]
)
def test_funding_mismatch(execution_request: ExecutionRequest, mode: str, observed: Any) -> None:
    execution_request = ExecutionRequest.model_validate(
        {**execution_request.model_dump(), "funding_mode": mode}
    )
    assert (
        "funding_mismatch"
        in assess_funding(execution_request, datetime.now(UTC), observed_funding=observed).gaps
    )


@pytest.mark.parametrize("age", [None, -1.0, 30.0, 31.0, float("nan"), float("inf")])
def test_stale_or_unknown_monotonic_age(
    execution_request: ExecutionRequest, age: float | None
) -> None:
    now = datetime.now(UTC)
    result = assess_funding(
        execution_request, now, quota=parse_quota(quota(now), now), observation_age_seconds=age
    )
    assert "telemetry_stale" in result.gaps
    assert not result.dispatch_enabled


@pytest.mark.parametrize("seconds", [-1, 30, 60])
def test_quota_timestamp_cannot_be_refreshed_by_client_age(
    execution_request: ExecutionRequest, seconds: int
) -> None:
    now = datetime.now(UTC)
    result = assess_funding(
        execution_request,
        now,
        quota=parse_quota(quota(now), now - timedelta(seconds=seconds)),
        observation_age_seconds=0,
    )
    assert "telemetry_stale" in result.gaps


@pytest.mark.parametrize("case", ["weekly_absent", "wrong_duration", "revoked", "restricted"])
def test_incomplete_windows_and_revocation(execution_request: ExecutionRequest, case: str) -> None:
    now = datetime.now(UTC)
    raw = quota(now)
    bucket = raw["rateLimitsByLimitId"]["codex"]
    if case == "weekly_absent":
        bucket["secondary"] = None
    elif case == "wrong_duration":
        bucket["secondary"]["windowDurationMins"] = 60
    elif case == "revoked":
        raw["ordinaryUsageAllowed"] = False
    else:
        bucket["rateLimitReachedType"] = "usageLimit"
    result = assess_funding(
        execution_request, now, quota=parse_quota(raw, now), observation_age_seconds=0, revoked=True
    )
    assert {"telemetry_invalid", "funding_revoked"} <= set(result.gaps)


@pytest.mark.parametrize(
    "source", ["historical average", "timeout", "assumed zero", "official RPC"]
)
@pytest.mark.parametrize("upper", [0.0, 0.1, 100.0])
def test_no_claim_or_provenance_string_is_trusted(
    execution_request: ExecutionRequest, source: str, upper: float
) -> None:
    now = datetime.now(UTC)
    result = assess_funding(
        execution_request,
        now,
        observed_funding="subscription",
        quota=parse_quota(quota(now), now),
        observation_age_seconds=0,
        bound=claim(execution_request, now, upper_bound=upper, provenance=source),
    )
    assert "bounds_untrusted" in result.gaps
    assert "bounds_missing" not in result.gaps
    assert "telemetry_stale" not in result.gaps
    assert not result.dispatch_enabled


@pytest.mark.parametrize(
    "updates",
    [
        {"attempt_id": uuid4()},
        {"model": "other"},
        {"reasoning": "low"},
        {"funding_mode": "credits"},
    ],
)
def test_bounds_bind_exact_attempt_model_effort_and_funding(
    execution_request: ExecutionRequest, updates: dict[str, Any]
) -> None:
    now = datetime.now(UTC)
    result = assess_funding(execution_request, now, bound=claim(execution_request, now, **updates))
    assert {"bounds_untrusted", "bounds_mismatch"} <= set(result.gaps)


@pytest.mark.parametrize("case", ["expired", "old", "future"])
def test_bound_freshness(execution_request: ExecutionRequest, case: str) -> None:
    now = datetime.now(UTC)
    updates = {
        "expired": {"valid_until": now},
        "old": {"observed_at": now - timedelta(seconds=30)},
        "future": {"observed_at": now + timedelta(seconds=1)},
    }[case]
    result = assess_funding(execution_request, now, bound=claim(execution_request, now, **updates))
    assert {"bounds_stale", "bounds_untrusted"} <= set(result.gaps)


def test_capability_cannot_be_enabled_by_agent_flag() -> None:
    values = funding_capabilities().subscription.model_dump()
    for name in (
        "dispatch_enabled",
        "prospective_consumption_bounds",
        "enforceable_funding_selection",
    ):
        with pytest.raises(ValidationError):
            FundingPathCapability.model_validate({**values, name: True})


@pytest.mark.parametrize("value", [None, "100", True, -1, 1.5])
def test_missing_or_malformed_usage_is_unknown(value: Any) -> None:
    report = parse_usage_activity(
        {"summary": {"lifetimeTokens": value}, "threadUsage": {"nativeUsageUsdMicros": value}},
        datetime.now(UTC),
    )
    assert report.lifetime_tokens is None and report.native_usd_micros is None
    assert report.estimated_credit_micros is None
    assert not report.final_usage_verified


def test_reported_token_and_credit_activity_is_not_final_funding() -> None:
    report = parse_usage_activity(
        {
            "summary": {"lifetimeTokens": 123},
            "threadUsage": {
                "threadId": "synthetic",
                "estimatedUsageCreditsMicros": 400,
                "nativeUsageUsdMicros": 0,
            },
        },
        datetime.now(UTC),
    )
    assert report.lifetime_tokens == 123 and report.estimated_credit_micros == 400
    assert report.native_usd_micros == 0
    assert not report.final_usage_verified
    assert report.attributed_attempt_id is None and report.funding_mode is None


@pytest.mark.parametrize("mode", ["subscription", "credits"])
@pytest.mark.parametrize("resume", [False, True])
def test_real_adapter_blocks_start_and_resume_before_provider_open(
    execution_request: ExecutionRequest, mode: str, resume: bool
) -> None:
    async def verify() -> None:
        request_with_mode = ExecutionRequest.model_validate(
            {**execution_request.model_dump(), "funding_mode": mode}
        )
        transport = FakeTransport(datetime.now(UTC))

        async def forbidden_open() -> str:
            raise AssertionError("production funding denial must precede provider open")

        transport.open = forbidden_open  # type: ignore[method-assign]
        adapter = CodexAdapter(lambda: transport)
        if resume:
            checkpoint = ExecutionCheckpoint(
                attempt_id=uuid4(),
                repository=execution_request.repository,
                issue_id=execution_request.issue_id,
                role=execution_request.role,
                base_sha=execution_request.base_sha,
                worktree=execution_request.worktree,
                thread_id="synthetic",
                turn_id="synthetic",
                recorded_at=datetime.now(UTC),
                process_stopped=True,
                requires_reconciliation=False,
            )
            handle = await adapter.resume(checkpoint, request_with_mode)
        else:
            handle = await adapter.start(request_with_mode)
        result = await adapter.collect_result(handle)
        assert result.outcome == Outcome.BLOCKED
        assert result.error_code == "funding_capability_gap"
        assert result.process_stopped and result.checkpoint is None
        assert result.funding and not result.funding.dispatch_enabled
        assert result.funding.actual_usage_units is None
        assert not transport.calls

    asyncio.run(verify())


def test_capabilities_surface_funding_gap_without_using_credit_fields() -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.quota["rateLimitsByLimitId"]["codex"]["credits"] = {
            "hasCredits": True,
            "unlimited": True,
            "balance": "100000",
        }
        report = await CodexAdapter(lambda: transport).capabilities()
        assert report.funding
        assert "subscription_dispatch_disabled" in report.limitations
        assert "credit_dispatch_disabled" in report.limitations
        assert not report.funding.credits.balance_semantics_verified
        assert not report.funding.credits.dispatch_enabled
        assert not report.funding.subscription.dispatch_enabled
        assert all(
            method not in {"turn/start", "account/usage/read"} for method, _ in transport.calls
        )

    asyncio.run(verify())
