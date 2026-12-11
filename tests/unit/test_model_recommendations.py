from uuid import UUID

import pytest
from pydantic import ValidationError

from orchestrator.application.model_recommendations import (
    classify,
    recommend_models,
    require_pilot_eligible,
)
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    IntakeTask,
    IssueIdentity,
)
from orchestrator.domain.model_capabilities import (
    CapabilityCatalog,
    Complexity,
    EstimateRange,
    FounderPreferences,
    ModelCapability,
    ReasoningTier,
    RecommendationPolicy,
    RecommendationTask,
    RoleCapability,
)


def profile(
    name: str,
    tier: ReasoningTier = "xhigh",
    dev: int | None = 85,
    rev: int | None = 85,
    units: float | None = 5,
) -> ModelCapability:
    return ModelCapability(
        id=name,
        provider="fixture-provider",
        model=name,
        reasoning=tier,
        tier=tier,
        supported=True,
        maximum_complexity="exceptional",
        features=frozenset({"python", "typed"}),
        roles=(RoleCapability(role="DEV", quality=dev), RoleCapability(role="REV", quality=rev)),
        resource_units=units,
        resource_scale="fixture-relative-scenario" if units is not None else None,
    )


def task() -> RecommendationTask:
    return RecommendationTask(
        task=IntakeTask(
            identity=IssueIdentity(id=UUID(int=52), identifier="LLM-52"),
            content_sha256="a" * 64,
            dependencies=(),
            risk="low",
            kind="ordinary",
        ),
        project_id=str(ORCHESTRATOR_PROJECT),
        repository=ORCHESTRATOR_REPOSITORY,
        complexity="standard",
        work_type="implementation",
        required_features=frozenset({"python"}),
    )


def catalog(*profiles: ModelCapability) -> CapabilityCatalog:
    return CapabilityCatalog(
        revision="fixture-1", source="test configuration only", models=profiles
    )


POLICY = RecommendationPolicy(revision="policy-1", dev_quality_floor=80, rev_quality_floor=90)
PREFERENCES = FounderPreferences(revision="preferences-1")


def test_separate_roles_budget_alternative_and_advisory_boundary() -> None:
    models = catalog(
        profile("dev-fit", dev=85, rev=80, units=5),
        profile("rev-fit", dev=80, rev=95, units=7),
        profile("economy", tier="medium", dev=80, rev=90, units=1),
        profile("under-floor", dev=79, rev=89, units=0.1),
    )
    plan = recommend_models(task(), models, POLICY, PREFERENCES)
    dev, rev = plan.recommendations
    assert dev.technical_best_fit == models.models[0]
    assert rev.technical_best_fit == models.models[1]
    assert [p.id for p in dev.budget_alternatives] == ["economy"]
    assert [p.id for p in rev.budget_alternatives] == ["economy"]
    assert plan.authorizes_execution is False
    assert dev.duration_minutes is None and dev.quota_percent is None
    assert "Unknown" in " ".join(dev.rationale)
    require_pilot_eligible(plan)  # This is not authorization or an execution request.


def test_preferences_cannot_weaken_floor_and_are_role_specific() -> None:
    models = catalog(profile("preferred", dev=79, rev=95), profile("adequate", dev=90, rev=92))
    prefs = FounderPreferences(
        revision="founder-2", dev_profiles=("preferred",), rev_profiles=("preferred",)
    )
    plan = recommend_models(task(), models, POLICY, prefs)
    assert plan.recommendations[0].technical_best_fit == models.models[1]
    assert plan.recommendations[1].technical_best_fit == models.models[0]
    raised = task().model_copy(update={"dev_quality_floor": 99})
    assert (
        recommend_models(raised, models, POLICY, prefs).recommendations[0].technical_best_fit
        is None
    )


@pytest.mark.parametrize("unsupported", [False, None])
def test_missing_support_cannot_qualify(unsupported: bool | None) -> None:
    candidate = profile("unknown", dev=99, rev=99).model_copy(update={"supported": unsupported})
    plan = recommend_models(task(), catalog(candidate), POLICY, PREFERENCES)
    assert all(r.technical_best_fit is None for r in plan.recommendations)
    with pytest.raises(ValueError, match="manual planning"):
        require_pilot_eligible(plan)


def test_unknown_quality_missing_features_and_complexity_are_rejected() -> None:
    candidates = (
        profile("unknown", dev=None, rev=None),
        profile("features", dev=99, rev=99).model_copy(update={"features": frozenset()}),
        profile("limited", dev=99, rev=99).model_copy(update={"maximum_complexity": "routine"}),
        profile("effort", tier="low", dev=99, rev=99),
    )
    plan = recommend_models(task(), catalog(*candidates), POLICY, PREFERENCES)
    assert all(r.technical_best_fit is None for r in plan.recommendations)


@pytest.mark.parametrize("complexity", ["standard", "exceptional"])
def test_exceptional_technical_need_is_retained_and_deferred(complexity: Complexity) -> None:
    models = catalog(profile("ordinary", dev=79, rev=89), profile("required-max", "max", 99, 99))
    request = task().model_copy(update={"complexity": complexity})
    plan = recommend_models(request, models, POLICY, PREFERENCES)
    assert all(r.technical_best_fit == models.models[1] for r in plan.recommendations)
    assert any("Do not silently downgrade" in reason for reason in plan.manual_planning_reasons)
    with pytest.raises(ValueError, match="excluded from autonomous pilot"):
        require_pilot_eligible(plan)


@pytest.mark.parametrize("kind", ["nested", "exceptional"])
def test_unsupported_task_kind_never_becomes_dispatchable(kind: str) -> None:
    facts = task()
    facts = facts.model_copy(update={"task": facts.task.model_copy(update={"kind": kind})})
    plan = recommend_models(facts, catalog(profile("capable", "max", 99, 99)), POLICY, PREFERENCES)
    with pytest.raises(ValueError, match="Unsupported autonomous task kind"):
        require_pilot_eligible(plan)


@pytest.mark.parametrize("risk", ["medium", "high"])
def test_risk_floor_and_flat_low_risk_pilot(risk: str) -> None:
    facts = task()
    facts = facts.model_copy(update={"task": facts.task.model_copy(update={"risk": risk})})
    plan = recommend_models(facts, catalog(profile("capable", dev=99, rev=99)), POLICY, PREFERENCES)
    assert plan.complexity == ("complex" if risk == "high" else "standard")
    with pytest.raises(ValueError, match="low-risk"):
        require_pilot_eligible(plan)


def test_security_and_quality_critical_cannot_claim_routine_quality() -> None:
    assert classify(
        task().model_copy(update={"complexity": "routine", "work_type": "security"})
    ) == ("complex")
    assert classify(task().model_copy(update={"quality_critical": True})) == "complex"


@pytest.mark.parametrize("work_type", ["architecture", "security", "debugging", "review"])
def test_complex_work_requires_high_reasoning(work_type: str) -> None:
    facts = task().model_copy(update={"complexity": "routine", "work_type": work_type})
    assert classify(facts) == "complex"
    inadequate = profile("medium", "medium", 100, 100)
    plan = recommend_models(facts, catalog(inadequate), POLICY, PREFERENCES)
    assert all(r.technical_best_fit is None for r in plan.recommendations)


@pytest.mark.parametrize("work_type", ["documentation", "tests", "crud"])
def test_routine_work_can_use_an_adequate_low_tier(work_type: str) -> None:
    facts = task().model_copy(update={"complexity": "routine", "work_type": work_type})
    low = profile("low", "low", 100, 100)
    plan = recommend_models(facts, catalog(low), POLICY, PREFERENCES)
    assert plan.complexity == "routine"
    assert all(r.technical_best_fit == low for r in plan.recommendations)


def test_no_quality_floor_downgrade_for_budget_and_unknown_cost_stays_unknown() -> None:
    models = catalog(
        profile("adequate", dev=95, rev=95, units=None),
        profile("under-floor", "medium", 70, 70, 1),
    )
    plan = recommend_models(task(), models, POLICY, PREFERENCES)
    assert all(r.technical_best_fit == models.models[0] for r in plan.recommendations)
    assert all(not r.budget_alternatives for r in plan.recommendations)
    assert all(r.credit_units is None for r in plan.recommendations)


def test_ultra_requirement_is_reported_without_execution_permission() -> None:
    ultra = profile("required-ultra", "ultra", 100, 100)
    plan = recommend_models(task(), catalog(ultra), POLICY, PREFERENCES)
    assert all(r.technical_best_fit == ultra for r in plan.recommendations)
    assert plan.authorizes_execution is False
    with pytest.raises(ValueError, match="requires ultra"):
        require_pilot_eligible(plan)


@pytest.mark.parametrize("field", ["project_id", "repository"])
def test_cross_project_rejected(field: str) -> None:
    with pytest.raises(ValueError, match="only the Orchestrator"):
        recommend_models(
            task().model_copy(update={field: "unrelated"}),
            catalog(profile("capable")),
            POLICY,
            PREFERENCES,
        )


def test_repeat_and_reordered_catalog_are_identical_and_content_changes_digest() -> None:
    a, b = profile("a", dev=99, rev=99), profile("b", "medium", 99, 99, 1)
    first = recommend_models(task(), catalog(a, b), POLICY, PREFERENCES)
    assert first == recommend_models(task(), catalog(b, a), POLICY, PREFERENCES)
    changed = task().model_copy(
        update={"task": task().task.model_copy(update={"content_sha256": "b" * 64})}
    )
    assert (
        first.input_sha256
        != recommend_models(changed, catalog(a, b), POLICY, PREFERENCES).input_sha256
    )


def test_estimates_preserve_uncertainty_and_incomparable_cost_is_not_cheaper() -> None:
    estimate = EstimateRange(
        low=5, high=20, source="founder scenario", uncertainty="low confidence"
    )
    quota = EstimateRange(low=1, high=4, source="configured scenario", uncertainty="unvalidated")
    primary = profile("primary", dev=99, rev=99).model_copy(
        update={
            "roles": (
                RoleCapability(
                    role="DEV",
                    quality=99,
                    duration_minutes=estimate,
                    quota_percent=quota,
                    quota_window="5-hour",
                ),
                RoleCapability(role="REV", quality=99),
            )
        }
    )
    cheaper = profile("incomparable", "medium", 99, 99, 1).model_copy(
        update={"resource_scale": "different-provider-unit"}
    )
    plan = recommend_models(task(), catalog(primary, cheaper), POLICY, PREFERENCES)
    dev, rev = plan.recommendations
    assert dev.duration_minutes == estimate and dev.quota_percent == quota
    assert dev.budget_alternatives == ()
    assert rev.quota_percent is None  # Unknown remains Unknown, never zero.


def test_configuration_rejects_ambiguous_or_incomplete_capabilities() -> None:
    with pytest.raises(ValidationError, match="duplicate"):
        catalog(profile("a"), profile("a"))
    with pytest.raises(ValidationError, match="range is reversed"):
        EstimateRange(low=10, high=1, source="scenario", uncertainty="unknown")
    with pytest.raises(ValidationError, match="window"):
        RoleCapability(
            role="DEV",
            quality=80,
            quota_percent=EstimateRange(low=1, high=2, source="x", uncertainty="x"),
        )
    with pytest.raises(ValidationError):
        FounderPreferences(revision="invalid", dev_profiles=("same", "same"))
