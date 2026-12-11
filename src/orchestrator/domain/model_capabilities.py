"""Configured advisory capabilities; these contracts never grant execution authority."""

from typing import Annotated, Literal

from pydantic import Field, model_validator

from orchestrator.domain.intake import IntakeContract, IntakeTask

RecommendationRole = Literal["DEV", "REV"]
Complexity = Literal["routine", "standard", "complex", "exceptional"]
ReasoningTier = Literal["minimal", "low", "medium", "high", "xhigh", "max", "ultra"]
Score = Annotated[int, Field(strict=True, ge=0, le=100)]
Name = Annotated[str, Field(min_length=1, max_length=200)]


class EstimateRange(IntakeContract):
    """Configured scenario, not measured usage or a conservative dispatch bound."""

    low: float = Field(ge=0, allow_inf_nan=False)
    high: float = Field(ge=0, allow_inf_nan=False)
    source: Name
    uncertainty: Name

    @model_validator(mode="after")
    def ordered(self) -> "EstimateRange":
        if self.low > self.high:
            raise ValueError("estimate range is reversed")
        return self


class RoleCapability(IntakeContract):
    role: RecommendationRole
    quality: Score | None
    duration_minutes: EstimateRange | None = None
    quota_percent: EstimateRange | None = None
    quota_window: Name | None = None
    credit_units: EstimateRange | None = None

    @model_validator(mode="after")
    def quota_context(self) -> "RoleCapability":
        if (self.quota_percent is None) != (self.quota_window is None):
            raise ValueError("quota estimate and window must be supplied together")
        if self.quota_percent is not None and self.quota_percent.high > 100:
            raise ValueError("quota percentage exceeds window capacity")
        return self


class ModelCapability(IntakeContract):
    id: Name
    provider: Name
    model: Name
    reasoning: Name
    tier: ReasoningTier
    supported: bool | None
    maximum_complexity: Complexity
    features: frozenset[Name] = frozenset()
    roles: tuple[RoleCapability, ...] = Field(min_length=1, max_length=2)
    # Relative configured resource units on ONE explicitly named comparable scale.
    resource_units: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    resource_scale: Name | None = None

    @model_validator(mode="after")
    def consistent(self) -> "ModelCapability":
        if len({item.role for item in self.roles}) != len(self.roles):
            raise ValueError("duplicate role capability")
        if (self.resource_units is None) != (self.resource_scale is None):
            raise ValueError("resource units require a comparison scale")
        return self


class CapabilityCatalog(IntakeContract):
    revision: Name
    source: Name
    models: tuple[ModelCapability, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def unique_models(self) -> "CapabilityCatalog":
        identities = {(m.provider, m.model, m.reasoning) for m in self.models}
        if len({m.id for m in self.models}) != len(self.models) or len(identities) != len(
            self.models
        ):
            raise ValueError("duplicate model profile or provider/model/reasoning")
        return self


class RecommendationTask(IntakeContract):
    """Facts to classify, not a manifest approval or a dispatch request."""

    task: IntakeTask
    project_id: str
    repository: str
    complexity: Complexity
    work_type: Literal[
        "documentation",
        "tests",
        "crud",
        "implementation",
        "architecture",
        "security",
        "debugging",
        "review",
    ]
    quality_critical: bool = False
    required_features: frozenset[Name] = frozenset()
    dev_quality_floor: Score = 0
    rev_quality_floor: Score = 0


class RecommendationPolicy(IntakeContract):
    revision: Name
    dev_quality_floor: Score
    rev_quality_floor: Score


class FounderPreferences(IntakeContract):
    revision: Name
    dev_profiles: tuple[Name, ...] = ()
    rev_profiles: tuple[Name, ...] = ()
    preferred_tier: ReasoningTier = "xhigh"

    @model_validator(mode="after")
    def unique_preferences(self) -> "FounderPreferences":
        if len(set(self.dev_profiles)) != len(self.dev_profiles) or len(
            set(self.rev_profiles)
        ) != len(self.rev_profiles):
            raise ValueError("duplicate founder preference")
        return self


class RoleRecommendation(IntakeContract):
    role: RecommendationRole
    quality_floor: Score
    technical_best_fit: ModelCapability | None
    budget_alternatives: tuple[ModelCapability, ...]
    duration_minutes: EstimateRange | None
    quota_percent: EstimateRange | None
    quota_window: Name | None
    credit_units: EstimateRange | None
    rationale: tuple[str, ...]


class RecommendationPlan(IntakeContract):
    input_sha256: str
    catalog_revision: str
    policy_revision: str
    preference_revision: str
    complexity: Complexity
    recommendations: tuple[RoleRecommendation, RoleRecommendation]
    manual_planning_reasons: tuple[str, ...]
    # No approved model envelope, ledger write, execution selection or dispatch.
    authorizes_execution: Literal[False] = False
