from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from orchestrator.application.model_routing import BoundedModelRouter, RoutingDenied
from orchestrator.application.subscription_quota import assess_subscription
from orchestrator.domain.authorization import ApprovedManifest, ModelEnvelope, TaskPermission
from orchestrator.domain.credits import CreditDenied, CreditPermit
from orchestrator.domain.model_capabilities import CapabilityCatalog, EstimateRange, ModelCapability
from orchestrator.domain.model_routing import (
    RoutingConfiguration,
    RoutingObservation,
    RoutingRequest,
)
from orchestrator.domain.quota import SubscriptionQuotaState, WindowConsumption
from orchestrator.domain.runner import (
    CapabilityReport,
    ExecutionRequest,
    QuotaSnapshot,
    QuotaWindow,
)
from orchestrator.policies import load_policy
from orchestrator.providers.codex_funding import assess_funding
from tests.unit.test_model_recommendations import POLICY, PREFERENCES, profile, task

NOW = datetime(2026, 12, 11, 14, tzinfo=UTC)


def configured() -> RoutingConfiguration:
    models = []
    for name, tier, duration, cost in (("preferred", "xhigh", 4, 5), ("economy", "medium", 2, 1)):
        base = profile(name, dev=95, rev=95)
        data = base.model_dump()
        data.update(
            provider="codex", model="gpt-6.1-sol", reasoning=tier, tier=tier, resource_units=cost
        )
        data["roles"] = [
            dict(
                r.model_dump(),
                duration_minutes=EstimateRange(
                    low=1,
                    high=duration,
                    source="fixture scenario",
                    uncertainty="not a completion guarantee",
                ),
            )
            for r in base.roles
        ]
        models.append(ModelCapability.model_validate(data))
    return RoutingConfiguration(
        catalog=CapabilityCatalog(
            revision="fixture", source="mocked reviewed config", models=tuple(models)
        ),
        policy=POLICY,
        preferences=PREFERENCES,
        tasks=(task(),),
    )


def approved(config: RoutingConfiguration, now: datetime = NOW) -> ApprovedManifest:
    return ApprovedManifest(
        batch_id=UUID(int=53),
        revision=1,
        base_sha="a" * 40,
        policy_revision=load_policy().manifest_reference,
        routing_configuration_hash=config.digest,
        not_before=now - timedelta(seconds=1),
        expires_at=now + timedelta(minutes=30),
        approval_id=uuid4(),
        approved_by="Georgi",
        approved_at=now - timedelta(seconds=1),
        tasks=(
            TaskPermission(
                issue_id="LLM-52",
                role="DEV",
                scope="fixture acceptance",
                scope_hash="a" * 64,
                models=(
                    ModelEnvelope(
                        model="gpt-6.1-sol",
                        efforts=("low", "medium", "high", "xhigh", "max", "ultra"),
                    ),
                ),
                deadline=now + timedelta(minutes=20),
                max_attempts=1,
                time_budget_seconds=600.0,
            ),
        ),
    )


def request(manifest: ApprovedManifest, config: RoutingConfiguration) -> RoutingRequest:
    return RoutingRequest(
        attempt_id=uuid4(),
        batch_id=manifest.batch_id,
        manifest_revision=manifest.revision,
        manifest_hash=manifest.digest,
        engineering_policy_reference=manifest.policy_revision,
        configuration_hash=config.digest,
        identity=config.tasks[0].task.identity,
        role="DEV",
        base_sha=manifest.base_sha,
        scope_hash="a" * 64,
        deadline=NOW + timedelta(minutes=10),
        time_budget_seconds=300.0,
    )


def capability() -> CapabilityReport:
    return CapabilityReport(
        version="fixture-version",
        validated_version=True,
        subscription_authentication=True,
        model_selection=True,
        reasoning_selection=True,
        permission_profiles=True,
        headless=True,
        structured_events=True,
        structured_results=True,
        session_resume=True,
        cancellation=True,
        deadlines=True,
        monotonic_timing=True,
        quota_telemetry=True,
    )


class Authority:
    def __init__(self, manifest: ApprovedManifest) -> None:
        self.manifest: ApprovedManifest | None = manifest
        self.calls = 0
        self.revoke_after_first = False

    def current_time(self) -> datetime:
        return NOW

    def current_manifest(self, batch_id: UUID) -> ApprovedManifest | None:
        self.calls += 1
        return None if self.revoke_after_first and self.calls > 1 else self.manifest


class Configuration:
    def __init__(self, config: RoutingConfiguration) -> None:
        self.config = config

    def current(self, batch_id: UUID) -> RoutingConfiguration:
        return self.config


class Resources:
    def __init__(self) -> None:
        self.used = 10.0
        self.changes: dict[str, Any] = {}
        self.credit_calls = 0
        self.forge_funding = False

    def observe(self, req: RoutingRequest, model: ModelCapability) -> RoutingObservation:
        quota = QuotaSnapshot(
            observed_at=NOW,
            complete=True,
            ordinary_usage_allowed=True,
            windows=(
                QuotaWindow(
                    scope="codex/primary",
                    used_percent=self.used,
                    duration_minutes=300,
                    resets_at=NOW + timedelta(hours=4),
                ),
                QuotaWindow(
                    scope="codex/secondary",
                    used_percent=self.used,
                    duration_minutes=10080,
                    resets_at=NOW + timedelta(days=6),
                ),
            ),
        )
        execution = ExecutionRequest(
            attempt_id=req.attempt_id,
            role=req.role,
            issue_id=req.identity.identifier,
            base_sha=req.base_sha,
            worktree=Path("/tmp/orchestrator-routing-fixture"),
            instructions="mocked fixture; never submitted",
            model=model.model,
            reasoning=model.reasoning,
            funding_mode=req.funding_mode,
            deadline=req.deadline,
            time_budget_seconds=req.time_budget_seconds,
        )
        funding = assess_funding(
            execution,
            NOW,
            observed_funding=req.funding_mode,
            quota=quota,
            observation_age_seconds=0,
        )
        if self.forge_funding:
            funding = funding.model_copy(update={"dispatch_enabled": True})
        values: dict[str, Any] = dict(
            attempt_id=req.attempt_id,
            profile_id=model.id,
            observed_at=NOW,
            valid_until=NOW + timedelta(seconds=30),
            capability=capability(),
            quota=quota,
            quota_state=SubscriptionQuotaState(version=0),
            reservation="free",
            funding=funding,
            consumption=tuple(
                WindowConsumption(
                    scope=w.scope,
                    unobserved_percent=0.0,
                    requested_percent=5.0 if model.tier == "xhigh" else 1.0,
                    granularity_percent=0.0,
                )
                for w in quota.windows
            ),
        )
        values.update(self.changes)
        return RoutingObservation.model_construct(**values)

    def validate_credit(self, reservation_id: UUID) -> CreditPermit:
        self.credit_calls += 1
        raise CreditDenied("fixture insufficient/revoked funding")


def router(
    config: RoutingConfiguration | None = None,
) -> tuple[BoundedModelRouter, Authority, Configuration, Resources, RoutingRequest]:
    config = config or configured()
    manifest = approved(config)
    auth, source, resources = Authority(manifest), Configuration(config), Resources()
    return (
        BoundedModelRouter(auth, source, resources),
        auth,
        source,
        resources,
        request(manifest, config),
    )


def test_extra_high_inside_envelope_requires_no_new_model_approval_but_funding_stays_off() -> None:
    service, auth, _, _, req = router()
    decision = service.route(req)
    assert decision.planned_profile and decision.planned_profile.id == "preferred"
    assert decision.constrained_candidate and decision.constrained_candidate.id == "preferred"
    assert all(c.envelope_eligible for c in decision.candidates)
    assert auth.calls == 2
    assert decision.selected_profile is None and not decision.live_dispatch_enabled
    assert decision.actual_consumption is None and decision.reported_model is None
    assert all("funding_capability_gap" in c.reasons for c in decision.candidates)


def test_quota_reserve_selects_only_adequate_allowed_alternative_without_credit_fallback() -> None:
    service, _, _, resources, req = router()
    resources.used = 92.0
    result = service.route(req)
    assert result.constrained_candidate and result.constrained_candidate.id == "economy"
    preferred = next(c for c in result.candidates if c.profile.id == "preferred")
    assert "quota_reserve_reached" in preferred.reasons
    assert resources.credit_calls == 0


def test_faster_founder_priority_is_manifest_bound() -> None:
    config = configured().model_copy(update={"optimization": "faster"})
    service, _, _, _, req = router(config)
    result = service.route(req)
    assert result.constrained_candidate and result.constrained_candidate.id == "economy"


@pytest.mark.parametrize(
    "field,value",
    [
        ("manifest_revision", 2),
        ("manifest_hash", "b" * 64),
        ("configuration_hash", "b" * 64),
        ("base_sha", "b" * 40),
        ("scope_hash", "b" * 64),
        ("role", "REV"),
        ("identity", task().task.identity.model_copy(update={"id": uuid4()})),
        ("deadline", NOW + timedelta(minutes=25)),
        ("time_budget_seconds", 900.0),
    ],
)
def test_stale_or_unapproved_request_is_denied(field: str, value: Any) -> None:
    service, _, _, _, req = router()
    with pytest.raises(RoutingDenied):
        service.route(req.model_copy(update={field: value}))


def test_material_change_cannot_authorize_itself_with_a_new_request_hash() -> None:
    service, _, source, _, req = router()
    source.config = source.config.model_copy(update={"optimization": "faster"})
    with pytest.raises(RoutingDenied, match="explicit manifest refresh"):
        service.route(req.model_copy(update={"configuration_hash": source.config.digest}))


def test_revocation_during_other_control_reads_invalidates_routing() -> None:
    service, auth, _, _, req = router()
    auth.revoke_after_first = True
    with pytest.raises(RoutingDenied, match="current authorization"):
        service.route(req)


@pytest.mark.parametrize(
    "change",
    [
        {"risk": "high"},
        {"risk": "medium"},
        {"kind": "nested"},
        {"kind": "exceptional"},
    ],
)
def test_even_explicit_envelope_does_not_authorize_unsupported_pilot_tasks(
    change: dict[str, str],
) -> None:
    config = configured()
    facts = config.tasks[0]
    config = config.model_copy(
        update={"tasks": (facts.model_copy(update={"task": facts.task.model_copy(update=change)}),)}
    )
    service, _, _, _, req = router(config)
    with pytest.raises(RoutingDenied, match="manual planning"):
        service.route(req)


def test_exceptional_technical_need_is_never_silently_lowered() -> None:
    config = configured()
    ordinary = config.catalog.models[0]
    exceptional = ordinary.model_copy(
        update={"id": "required-max", "tier": "max", "reasoning": "max"}
    )
    config = config.model_copy(
        update={
            "tasks": (config.tasks[0].model_copy(update={"complexity": "exceptional"}),),
            "catalog": config.catalog.model_copy(update={"models": (ordinary, exceptional)}),
        }
    )
    service, _, _, _, req = router(config)
    with pytest.raises(RoutingDenied, match="never downgrade"):
        service.route(req)


@pytest.mark.parametrize(
    "change",
    [
        {"model": "unsupported"},
        {"provider": "other"},
        {"reasoning": "ultra"},
    ],
)
def test_runtime_allowlist_cannot_be_widened_by_capability_configuration(
    change: dict[str, str],
) -> None:
    config = configured()
    config = config.model_copy(
        update={
            "catalog": config.catalog.model_copy(
                update={"models": (config.catalog.models[0].model_copy(update=change),)}
            )
        }
    )
    service, _, _, _, req = router(config)
    result = service.route(req)
    assert result.constrained_candidate is None
    assert all(not c.envelope_eligible for c in result.candidates)


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"quota": None}, "quota_telemetry_missing"),
        ({"consumption": None}, "quota_consumption_unknown"),
        ({"quota_state": None}, "shared_quota_state_missing"),
        ({"capability": None}, "current_runtime_capability_unsupported"),
        ({"funding": None}, "funding_missing_stale_or_mismatched"),
        ({"observed_at": NOW - timedelta(seconds=31)}, "runtime_or_funding_unavailable"),
        ({"reservation": "other"}, "quota_reservation_held"),
    ],
)
def test_missing_or_stale_safety_data_fails_closed(changes: dict[str, Any], reason: str) -> None:
    service, _, _, resources, req = router()
    resources.changes = changes
    result = service.route(req)
    assert result.selected_profile is None
    assert all(reason in c.reasons for c in result.candidates)


def test_approval_expiry_and_quota_barrier_are_not_reset_by_routing() -> None:
    service, _, _, resources, req = router()
    state = assess_subscription(SubscriptionQuotaState(version=0), None, None, NOW)
    resources.changes = {"quota_state": state}
    result = service.route(req)
    assert result.constrained_candidate is None
    assert all("quota_refresh_required" in c.reasons for c in result.candidates)
    assert state.decision and state.decision.refresh_after == NOW


def test_credit_failure_and_optimistic_funding_object_cannot_enable_execution() -> None:
    service, _, _, resources, req = router()
    credit_request = req.model_copy(update={"funding_mode": "credits"})
    missing = service.route(credit_request)
    assert all("credit_reservation_missing" in c.reasons for c in missing.candidates)
    resources.changes = {"credit_reservation_id": uuid4()}
    denied = service.route(credit_request)
    assert all("runtime_or_funding_unavailable" in c.reasons for c in denied.candidates)
    resources.forge_funding = True
    forged = service.route(req)
    assert forged.constrained_candidate is None
    assert all("runtime_or_funding_unavailable" in c.reasons for c in forged.candidates)


def test_repeated_routing_is_deterministic_and_does_not_manufacture_usage() -> None:
    service, _, _, _, req = router()
    first = service.route(req)
    assert first == service.route(req)
    assert first.actual_consumption is None and first.reported_reasoning is None


def test_role_quality_floor_rejects_cheaper_inadequate_alternative() -> None:
    config = configured()
    economy = config.catalog.models[1]
    economy = economy.model_copy(
        update={"roles": tuple(r.model_copy(update={"quality": 79}) for r in economy.roles)}
    )
    config = config.model_copy(
        update={
            "catalog": config.catalog.model_copy(
                update={"models": (config.catalog.models[0], economy)}
            )
        }
    )
    service, _, _, resources, req = router(config)
    resources.used = 92.0
    result = service.route(req)
    assert result.constrained_candidate is None
    assert [c.profile.id for c in result.candidates] == ["preferred"]


def test_short_deadline_can_only_choose_an_adequate_faster_profile() -> None:
    service, _, _, _, req = router()
    req = req.model_copy(
        update={"deadline": NOW + timedelta(seconds=150), "time_budget_seconds": 150.0}
    )
    result = service.route(req)
    assert result.constrained_candidate and result.constrained_candidate.id == "economy"
    assert any(
        "expected_duration_exceeds_deadline_or_budget" in c.reasons for c in result.candidates
    )


@pytest.mark.parametrize("used", [97.0, 100.0])
def test_no_profile_can_consume_the_interactive_reserve(used: float) -> None:
    service, _, _, resources, req = router()
    resources.used = used
    result = service.route(req)
    assert result.constrained_candidate is None
    assert all(c.quota and c.quota.action != "dispatch" for c in result.candidates)


def test_changed_quality_floor_requires_approval_even_with_same_configuration_revision() -> None:
    service, _, source, _, req = router()
    source.config = source.config.model_copy(
        update={"policy": source.config.policy.model_copy(update={"dev_quality_floor": 1})}
    )
    with pytest.raises(RoutingDenied, match="explicit manifest refresh"):
        service.route(req.model_copy(update={"configuration_hash": source.config.digest}))


def test_expired_approval_and_cross_project_copied_manifest_are_revalidated() -> None:
    service, auth, _, _, req = router()
    assert auth.manifest
    old = auth.manifest
    auth.manifest = old.model_copy(update={"project_id": "other"})
    with pytest.raises(RoutingDenied):
        service.route(req)
    auth.manifest = old.model_copy(update={"expires_at": NOW - timedelta(seconds=1)})
    with pytest.raises(RoutingDenied):
        service.route(req)


def test_routing_configuration_digest_preserves_preference_order_but_not_catalog_order() -> None:
    config = configured()
    reverse = config.model_copy(
        update={
            "catalog": config.catalog.model_copy(
                update={"models": tuple(reversed(config.catalog.models))}
            )
        }
    )
    assert reverse.digest == config.digest
    preference = config.preferences.model_copy(update={"dev_profiles": ("preferred", "economy")})
    reverse_preference = preference.model_copy(update={"dev_profiles": ("economy", "preferred")})
    assert (
        config.model_copy(update={"preferences": preference}).digest
        != config.model_copy(update={"preferences": reverse_preference}).digest
    )
