"""Immutable planning data; a proposal is never authority to run a batch."""

from typing import Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, field_serializer, model_validator

from orchestrator.domain.authorization import AuthorizationContract
from orchestrator.domain.model_capabilities import RecommendationPlan
from orchestrator.domain.policy import FundingConstraints, TaskSnapshot, content_hash


class PlannedEffort(AuthorizationContract):
    """Correction minutes are aggregate effort per role, not an individual attempt."""

    estimated_at: AwareDatetime
    dev_minutes: float = Field(ge=0, allow_inf_nan=False)
    rev_minutes: float = Field(ge=0, allow_inf_nan=False)
    dev_correction_minutes: float = Field(ge=0, allow_inf_nan=False)
    rev_correction_minutes: float = Field(ge=0, allow_inf_nan=False)
    assumptions: str = Field(min_length=1, max_length=4000)


class PlanningTask(AuthorizationContract):
    snapshot: TaskSnapshot
    effort: PlannedEffort


class EveningRequest(AuthorizationContract):
    batch_id: UUID
    revision: int = Field(strict=True, gt=0)
    project_id: Literal["3d39f6ee-a82d-45c8-bbab-541b3bbc93b6"] = (
        "3d39f6ee-a82d-45c8-bbab-541b3bbc93b6"
    )
    repository: Literal["slavch3g/Orchestrator"] = "slavch3g/Orchestrator"
    base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    tasks: tuple[PlanningTask, ...] = Field(min_length=1, max_length=50)
    valid_from: AwareDatetime
    expires_at: AwareDatetime
    max_tasks: int = Field(strict=True, ge=1, le=50)
    max_attempt_seconds: int = Field(strict=True, gt=0, le=1800)
    max_corrections: int = Field(strict=True, ge=0, le=3)
    total_time_budget_seconds: float = Field(gt=0, allow_inf_nan=False)
    exclusions: tuple[str, ...] = ()

    @model_validator(mode="after")
    def bounded(self) -> "EveningRequest":
        if self.valid_from >= self.expires_at or len(self.tasks) > self.max_tasks:
            raise ValueError("invalid window or task count")
        if len({t.snapshot.issue_id for t in self.tasks}) != len(self.tasks):
            raise ValueError("duplicate planning issue")
        if any(not item.strip() for item in self.exclusions):
            raise ValueError("empty exclusion")
        return self


class PlannedTask(AuthorizationContract):
    input: PlanningTask
    dependencies: tuple[str, ...]
    recommendation: RecommendationPlan


class SupervisorPlan(AuthorizationContract):
    request: EveningRequest
    pilot_attempt_limit: Literal[2] | None = Field(default=None, exclude_if=lambda v: v is None)
    policy_reference: str
    routing_configuration_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    ordered_tasks: tuple[PlannedTask, ...] = Field(min_length=1, max_length=50)
    quality_gates: tuple[
        Literal[
            "locked_checks",
            "postgresql_migration_parity",
            "independent_exact_head_base_REV",
            "exact_head_base_CI",
            "verified_remote_local_cleanup",
        ],
        ...,
    ] = (
        "locked_checks",
        "postgresql_migration_parity",
        "independent_exact_head_base_REV",
        "exact_head_base_CI",
        "verified_remote_local_cleanup",
    )
    mandatory_exclusions: tuple[str, ...] = (
        "external_projects",
        "nested_or_exceptional_work",
        "new_unapproved_issues",
        "paid_API_or_purchased_credits",
        "Max_or_Ultra",
        "live_provider_probes",
        "unattended_execution",
        "main_merge",
        "deployment_or_self_activation",
    )
    funding: FundingConstraints = FundingConstraints()
    authorizes_execution: Literal[False] = False

    @field_serializer("ordered_tasks")
    def canonical_tasks(self, tasks: tuple[PlannedTask, ...]) -> list[dict[str, Any]]:
        # Model features are frozensets: Python hash seeds and a JSONB reload can
        # change iteration order. Role capability order is also semantically
        # unordered, matching RoutingConfiguration's existing canonical hash.
        payload = [task.model_dump(mode="json") for task in tasks]
        for task in payload:
            for role in task["recommendation"]["recommendations"]:
                for profile in [role["technical_best_fit"], *role["budget_alternatives"]]:
                    if profile is not None:
                        profile["features"].sort()
                        profile["roles"].sort(key=lambda capability: capability["role"])
        return payload

    @property
    def digest(self) -> str:
        return content_hash(self.model_dump(mode="json"))
