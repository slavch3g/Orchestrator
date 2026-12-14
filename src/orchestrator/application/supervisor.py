"""Deterministic evening proposal and approval preparation, without execution."""

from datetime import datetime
from typing import Literal

from orchestrator.application.linear_sync import requirements_description
from orchestrator.application.model_recommendations import recommend_models, require_pilot_eligible
from orchestrator.domain.authorization import ApprovedManifest, ModelEnvelope, TaskPermission
from orchestrator.domain.control import ControlSnapshot, ManifestDraft
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    REQUIREMENTS_V1,
    IntakeTask,
    IssueContentRule,
    IssueIdentity,
    LinearIssue,
    acceptance_content_digest,
    require_unique,
)
from orchestrator.domain.model_routing import RoutingConfiguration
from orchestrator.domain.policy import EngineeringPolicy, content_hash
from orchestrator.domain.supervisor import EveningRequest, PlannedTask, SupervisorPlan
from orchestrator.policies import validate_policy


class PlanningRejected(ValueError):
    """Unsupported/changed proposal; no flattening, downgrade or dispatch."""


def plan_evening(
    request: EveningRequest,
    issues: tuple[LinearIssue, ...],
    configuration: RoutingConfiguration,
    policy: EngineeringPolicy,
    now: datetime,
    *,
    issue_content_rule: IssueContentRule | None = REQUIREMENTS_V1,
    pilot_attempt_limit: Literal[2] | None = 2,
) -> ManifestDraft:
    return _plan_evening(
        request, issues, configuration, policy, now, issue_content_rule, pilot_attempt_limit
    )


def _plan_evening(
    request: EveningRequest,
    issues: tuple[LinearIssue, ...],
    configuration: RoutingConfiguration,
    policy: EngineeringPolicy,
    now: datetime,
    issue_content_rule: IssueContentRule | None,
    pilot_attempt_limit: Literal[2] | None,
    verified_completed: frozenset[IssueIdentity] = frozenset(),
) -> ManifestDraft:
    request = EveningRequest.model_validate(request.model_dump())
    configuration = RoutingConfiguration.model_validate(configuration.model_dump())
    policy = validate_policy(policy)
    issues = tuple(LinearIssue.model_validate(i.model_dump()) for i in issues)
    require_unique(tuple(i.identity for i in issues))
    if pilot_attempt_limit is not None and request.max_corrections >= pilot_attempt_limit:
        raise PlanningRejected("new pilot work allows at most one shared retry")
    if now >= request.expires_at:
        raise PlanningRejected("expired planning window")
    observed = {i.identity.identifier: i for i in issues}
    inputs = {t.snapshot.issue_id: t for t in request.tasks}
    facts = {t.task.identity.identifier: t for t in configuration.tasks}
    if set(inputs) != set(facts):
        raise PlanningRejected("routing configuration must name exactly the proposed tasks")
    pending: dict[str, set[str]] = {}
    recommendations = {}
    for identifier, item in inputs.items():
        snapshot, effort = item.snapshot, item.effort
        issue = observed.get(identifier)
        fact = facts[identifier]
        if (
            issue is None
            or issue.project_id != ORCHESTRATOR_PROJECT
            or issue.archived
            or issue.created_at > now
            or issue.parent_id is not None
            or issue.child_ids
            or (
                (issue.state_type in {"completed", "canceled"} or issue.state == "Done")
                and issue.identity not in verified_completed
            )
            or snapshot.mode != "autonomous"
            or snapshot.topology != "flat"
            or snapshot.risk != "low"
            or snapshot.parent_issue_id is not None
            or snapshot.child_issue_ids
            or fact.task.identity != issue.identity
            or fact.task.content_sha256 != snapshot.digest
            or set(fact.task.dependencies) != set(issue.dependencies)
            or effort.estimated_at > now
            or effort.dev_minutes * 60 > request.max_attempt_seconds
            or effort.rev_minutes * 60 > request.max_attempt_seconds
            or effort.dev_correction_minutes * 60
            > request.max_corrections * request.max_attempt_seconds
            or effort.rev_correction_minutes * 60
            > request.max_corrections * request.max_attempt_seconds
            or (
                request.max_corrections == 0
                and (effort.dev_correction_minutes or effort.rev_correction_minutes)
            )
        ):
            raise PlanningRejected("changed/unsupported issue, snapshot, estimate or routing facts")
        pending[identifier] = set()
        for dependency in issue.dependencies:
            target = observed.get(dependency.identifier)
            if (
                target is None
                or target.identity != dependency
                or target.project_id != ORCHESTRATOR_PROJECT
                or target.archived
                or target.created_at > now
            ):
                raise PlanningRejected("unresolved or out-of-project dependency")
            if dependency.identifier in inputs:
                pending[identifier].add(dependency.identifier)
            elif target.state != "Done" or target.state_type != "completed":
                raise PlanningRejected("external dependency is not completed")
        recommendation = recommend_models(
            fact, configuration.catalog, configuration.policy, configuration.preferences
        )
        require_pilot_eligible(recommendation)
        for role in recommendation.recommendations:
            profile = role.technical_best_fit
            if (
                profile is None
                or profile.provider != "codex"
                or profile.model != "gpt-6.1-sol"
                or profile.reasoning != profile.tier
                or profile.tier in {"max", "ultra"}
            ):
                raise PlanningRejected("unsupported provider/model/reasoning; no downgrade")
        recommendations[identifier] = recommendation
    effort_seconds = sum(
        (
            i.effort.dev_minutes
            + i.effort.rev_minutes
            + i.effort.dev_correction_minutes
            + i.effort.rev_correction_minutes
        )
        * 60
        for i in request.tasks
    )
    if (
        not effort_seconds
        <= request.total_time_budget_seconds
        <= (request.expires_at - request.valid_from).total_seconds()
    ):
        raise PlanningRejected("planned effort exceeds authorized budget/window")
    ordered: list[str] = []
    while pending:
        ready = sorted(k for k, dependencies in pending.items() if not dependencies)
        if not ready:
            raise PlanningRejected("dependency cycle")
        identifier = ready[0]
        ordered.append(identifier)
        del pending[identifier]
        for dependencies in pending.values():
            dependencies.discard(identifier)
    request = request.model_copy(update={"tasks": tuple(inputs[k] for k in ordered)})
    plan = SupervisorPlan(
        request=request,
        pilot_attempt_limit=pilot_attempt_limit,
        policy_reference=policy.manifest_reference,
        routing_configuration_hash=configuration.digest,
        ordered_tasks=tuple(
            PlannedTask(
                input=inputs[k],
                dependencies=tuple(sorted(d.identifier for d in observed[k].dependencies)),
                recommendation=recommendations[k],
            )
            for k in ordered
        ),
    )
    return ManifestDraft(
        batch_id=request.batch_id,
        revision=request.revision,
        project_id=ORCHESTRATOR_PROJECT,
        repository=request.repository,
        base_sha=request.base_sha,
        policy_sha256=policy.digest,
        tasks=tuple(
            IntakeTask(
                identity=observed[k].identity,
                content_sha256=acceptance_content_digest(
                    observed[k].title,
                    requirements_description(observed[k].description)
                    if issue_content_rule == REQUIREMENTS_V1
                    else observed[k].description,
                    rule=issue_content_rule,
                ),
                dependencies=tuple(sorted(observed[k].dependencies, key=lambda d: d.identifier)),
                risk="low",
                kind="ordinary",
            )
            for k in ordered
        ),
        allowed_models=("gpt-6.1-sol",),
        valid_from=request.valid_from,
        expires_at=request.expires_at,
        max_attempt_seconds=request.max_attempt_seconds,
        max_corrections=request.max_corrections,
        supervisor_plan=plan,
        issue_content_rule=issue_content_rule,
    )


def validate_supervisor_draft(
    draft: ManifestDraft,
    issues: tuple[LinearIssue, ...],
    configuration: RoutingConfiguration,
    policy: EngineeringPolicy,
    now: datetime,
    *,
    verified_completed: frozenset[IssueIdentity] = frozenset(),
) -> None:
    plan = draft.supervisor_plan
    if (
        plan is None
        or draft.reference()
        != _plan_evening(
            plan.request,
            issues,
            configuration,
            policy,
            now,
            draft.issue_content_rule,
            plan.pilot_attempt_limit,
            verified_completed,
        ).reference()
    ):
        raise PlanningRejected("proposal changed; explicit revised manifest required")


def prepare_approved_manifest(snapshot: ControlSnapshot) -> ApprovedManifest:
    """Trusted control calls only after current owner/state checks. Never persist here.

    A serialized snapshot alone is not authenticated approval. The existing
    authorization store remains the sole attempt/revocation authority.
    """
    draft, plan = snapshot.manifest, snapshot.manifest.supervisor_plan
    if (
        plan is None
        or snapshot.state != "authorized"
        or snapshot.approved_manifest != draft.reference()
        or snapshot.approved_at is None
        or snapshot.approval_id is None
    ):
        raise PlanningRejected("exact current founder approval required")
    permissions = []
    for task in plan.ordered_tasks:
        for role in task.recommendation.recommendations:
            profile = role.technical_best_fit
            if profile is None:
                raise PlanningRejected("missing approved role profile")
            permissions.append(
                TaskPermission(
                    issue_id=task.input.snapshot.issue_id,
                    role=role.role,
                    scope=task.input.snapshot.scope,
                    scope_hash=task.input.snapshot.digest,
                    models=(
                        ModelEnvelope.model_validate(
                            {
                                "model": profile.model,
                                "efforts": (profile.reasoning,),
                            }
                        ),
                    ),
                    deadline=draft.expires_at,
                    max_attempts=1 + draft.max_corrections,
                    time_budget_seconds=float(draft.max_attempt_seconds),
                )
            )
    return ApprovedManifest(
        batch_id=draft.batch_id,
        revision=draft.revision,
        base_sha=draft.base_sha,
        policy_revision=plan.policy_reference,
        routing_configuration_hash=plan.routing_configuration_hash,
        planning_hash=plan.digest,
        pilot_attempt_limit=plan.pilot_attempt_limit,
        issue_content_rule=draft.issue_content_rule,
        issue_content_snapshot_sha256=content_hash(
            {
                "rule": draft.issue_content_rule,
                "tasks": [t.model_dump(mode="json") for t in draft.tasks],
            }
        )
        if draft.issue_content_rule is not None
        else None,
        total_time_budget_seconds=plan.request.total_time_budget_seconds,
        not_before=draft.valid_from,
        expires_at=draft.expires_at,
        approval_id=snapshot.approval_id,
        approved_by="Georgi",
        approved_at=snapshot.approved_at,
        tasks=tuple(permissions),
    )


def evening_brief(draft: ManifestDraft) -> str:
    """Reviewable interaction payload for the existing plan/authorize commands."""
    plan = draft.supervisor_plan
    if plan is None:
        raise PlanningRejected("SUP proposal required")
    lines = [
        f"Evening proposal: {draft.batch_id} revision {draft.revision}",
        f"Review exact manifest {draft.reference().sha256}",
        f"Repository {draft.repository}; base {draft.base_sha}",
        f"Window {draft.valid_from.isoformat()} to {draft.expires_at.isoformat()}",
        f"Policy {plan.policy_reference}; routing {plan.routing_configuration_hash}",
        f"Time budget {plan.request.total_time_budget_seconds:g}s; "
        f"attempt cap {draft.max_attempt_seconds}s; corrections {draft.max_corrections}",
        "Funding: subscription only, API budget $0; execution remains disabled.",
    ]
    for task in plan.ordered_tasks:
        effort = task.input.effort
        lines.append(f"{task.input.snapshot.issue_id}: {task.input.snapshot.scope}")
        lines.extend(
            f"  Acceptance: {criterion}" for criterion in task.input.snapshot.acceptance_criteria
        )
        lines.append("  Dependencies: " + (", ".join(task.dependencies) or "none"))
        lines.append(
            f"  Estimate DEV {effort.dev_minutes:g}m + {effort.dev_correction_minutes:g}m "
            f"corrections; REV {effort.rev_minutes:g}m + {effort.rev_correction_minutes:g}m"
        )
        for role in task.recommendation.recommendations:
            profile = role.technical_best_fit
            assert profile is not None
            lines.append(
                f"  {role.role}: {profile.provider}/{profile.model}/{profile.reasoning}; "
                f"quality floor {role.quality_floor}; quota/credit estimates remain advisory."
            )
    lines.append("Quality gates: " + ", ".join(plan.quality_gates))
    lines.append("Exclusions: " + ", ".join(plan.mandatory_exclusions + plan.request.exclusions))
    lines.append(
        "Approve this exact reference through the owner-authenticated authorize command, "
        "revise the proposal, or decline. Silence grants no authority."
    )
    return "\n".join(lines)
