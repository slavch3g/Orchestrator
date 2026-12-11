"""Deterministic recommendations from explicit configuration, without live probes."""

import hashlib
import json

from orchestrator.domain.intake import ORCHESTRATOR_PROJECT, ORCHESTRATOR_REPOSITORY
from orchestrator.domain.model_capabilities import (
    CapabilityCatalog,
    Complexity,
    FounderPreferences,
    ModelCapability,
    RecommendationPlan,
    RecommendationPolicy,
    RecommendationRole,
    RecommendationTask,
    RoleCapability,
    RoleRecommendation,
)

COMPLEXITIES: tuple[Complexity, ...] = ("routine", "standard", "complex", "exceptional")
TIERS = ("minimal", "low", "medium", "high", "xhigh", "max", "ultra")
MINIMUM_TIER = {"routine": "low", "standard": "medium", "complex": "high", "exceptional": "max"}


def classify(task: RecommendationTask) -> Complexity:
    floor: Complexity = "routine"
    if task.work_type == "implementation" or task.task.risk == "medium":
        floor = "standard"
    if (
        task.work_type in {"architecture", "security", "debugging", "review"}
        or task.quality_critical
    ):
        floor = "complex"
    if task.task.risk == "high":
        floor = "complex"
    if task.task.kind == "exceptional":
        floor = "exceptional"
    return max((task.complexity, floor), key=COMPLEXITIES.index)


def _role(profile: ModelCapability, role: RecommendationRole) -> RoleCapability | None:
    return next((entry for entry in profile.roles if entry.role == role), None)


def _recommend(
    task: RecommendationTask,
    complexity: Complexity,
    role: RecommendationRole,
    catalog: CapabilityCatalog,
    policy: RecommendationPolicy,
    preferences: FounderPreferences,
) -> RoleRecommendation:
    floor = max(
        policy.dev_quality_floor if role == "DEV" else policy.rev_quality_floor,
        task.dev_quality_floor if role == "DEV" else task.rev_quality_floor,
    )
    preferred = preferences.dev_profiles if role == "DEV" else preferences.rev_profiles
    eligible: list[ModelCapability] = []
    for profile in catalog.models:
        ability = _role(profile, role)
        if (
            profile.supported is True
            and ability is not None
            and ability.quality is not None
            and ability.quality >= floor
            and COMPLEXITIES.index(profile.maximum_complexity) >= COMPLEXITIES.index(complexity)
            and TIERS.index(profile.tier) >= TIERS.index(MINIMUM_TIER[complexity])
            and task.required_features <= profile.features
        ):
            eligible.append(profile)

    def fit(profile: ModelCapability) -> tuple[int, int, int, str]:
        # Preferences apply only AFTER capability and quality filters. Prefer an
        # adequate ordinary tier over exceptional tiers unless explicitly needed.
        exceptional = int(profile.tier in {"max", "ultra"})
        preference = preferred.index(profile.id) if profile.id in preferred else len(preferred)
        tier = TIERS.index(profile.tier)
        distance = abs(tier - TIERS.index(preferences.preferred_tier))
        return exceptional, preference, distance, profile.id

    eligible.sort(key=fit)
    best = eligible[0] if eligible else None
    ability = _role(best, role) if best is not None else None
    alternatives = tuple(
        sorted(
            (
                profile
                for profile in eligible
                if best is not None
                and profile.id != best.id
                and best.resource_units is not None
                and profile.resource_units is not None
                and profile.resource_scale == best.resource_scale
                and profile.resource_units < best.resource_units
                # An exceptional tier is never advertised as a pilot alternative.
                and profile.tier not in {"max", "ultra"}
            ),
            key=lambda profile: (profile.resource_units or 0, profile.id),
        )
    )
    rationale = [
        f"{role}: {complexity} task; quality floor {floor}; required features checked.",
        "Known support and role quality are required; unknown capability is insufficient.",
        "Best fit prefers adequate ordinary tiers, configured role preferences, then preferred "
        "reasoning proximity and stable profile ID. Quality scores are floors, not measured odds.",
        "Recommendations are advisory; current manifest, quota, deadline and permission checks "
        "remain mandatory and are not performed or granted here.",
    ]
    if best is None:
        rationale.append("No supported profile satisfies the technical and quality requirements.")
    else:
        rationale.append(
            f"Selected {best.id} ({best.provider}/{best.model}, {best.reasoning}); "
            "preferences cannot lower the quality floor or required capability."
        )
    if not alternatives:
        rationale.append(
            "No proven cheaper qualifying alternative on a comparable configured scale."
        )
    if ability is None or ability.duration_minutes is None:
        rationale.append("Expected duration: Unknown; no configured scenario evidence.")
    if ability is None or ability.quota_percent is None:
        rationale.append("Expected quota: Unknown; never inferred from duration or reasoning tier.")
    if ability is None or ability.credit_units is None:
        rationale.append(
            "Expected credits: Unknown; configuration never grants paid usage permission."
        )
    rationale.append("Configured estimates retain their uncertainty; they are not dispatch bounds.")
    return RoleRecommendation(
        role=role,
        quality_floor=floor,
        technical_best_fit=best,
        budget_alternatives=alternatives,
        duration_minutes=ability.duration_minutes if ability else None,
        quota_percent=ability.quota_percent if ability else None,
        quota_window=ability.quota_window if ability else None,
        credit_units=ability.credit_units if ability else None,
        rationale=tuple(rationale),
    )


def recommend_models(
    task: RecommendationTask,
    catalog: CapabilityCatalog,
    policy: RecommendationPolicy,
    preferences: FounderPreferences,
) -> RecommendationPlan:
    if task.project_id != str(ORCHESTRATOR_PROJECT) or task.repository != ORCHESTRATOR_REPOSITORY:
        raise ValueError("recommendations support only the Orchestrator project and repository")
    complexity = classify(task)
    recommendations = (
        _recommend(task, complexity, "DEV", catalog, policy, preferences),
        _recommend(task, complexity, "REV", catalog, policy, preferences),
    )
    manual: list[str] = []
    if task.task.kind != "ordinary":
        manual.append(
            f"Unsupported autonomous task kind: {task.task.kind}; manual planning required."
        )
    if task.task.risk != "low":
        manual.append("Autonomous pilot supports low-risk tasks only.")
    if complexity == "exceptional":
        manual.append(
            "Exceptional complexity requires manual planning; no decomposition is authorized."
        )
    for item in recommendations:
        if item.technical_best_fit is None:
            manual.append(f"{item.role}: insufficient known capability; manual planning required.")
        elif item.technical_best_fit.tier in {"max", "ultra"}:
            manual.append(
                f"{item.role}: technical recommendation requires {item.technical_best_fit.tier}; "
                "excluded from autonomous pilot. Do not silently downgrade."
            )
    # Canonicalize catalog order and unordered feature sets for repeatable output.
    payload = {
        "task": task.model_dump(mode="json"),
        "catalog": catalog.model_dump(mode="json"),
        "policy": policy.model_dump(mode="json"),
        "preferences": preferences.model_dump(mode="json"),
    }
    payload["catalog"]["models"] = sorted(payload["catalog"]["models"], key=lambda m: m["id"])
    payload["task"]["required_features"] = sorted(task.required_features)
    for model in payload["catalog"]["models"]:
        model["features"] = sorted(model["features"])
        model["roles"] = sorted(model["roles"], key=lambda r: r["role"])
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    return RecommendationPlan(
        input_sha256=digest,
        catalog_revision=catalog.revision,
        policy_revision=policy.revision,
        preference_revision=preferences.revision,
        complexity=complexity,
        recommendations=recommendations,
        manual_planning_reasons=tuple(manual),
    )


def require_pilot_eligible(plan: RecommendationPlan) -> None:
    """Fail before any caller dispatch; success remains advisory, never permission."""
    if plan.manual_planning_reasons:
        raise ValueError("manual planning required: " + "; ".join(plan.manual_planning_reasons))
