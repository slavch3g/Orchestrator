import hashlib
import json
import os
import subprocess
import sys
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from orchestrator.application.control import ControlDenied, ControlService
from orchestrator.application.supervisor import (
    PlanningRejected,
    evening_brief,
    plan_evening,
    validate_supervisor_draft,
)
from orchestrator.control.hosted import create_hosted_app
from orchestrator.domain.authorization import ApprovedManifest
from orchestrator.domain.control import ControlCommand, ManifestDraft
from orchestrator.domain.intake import REQUIREMENTS_V1, IntakeTask, IssueContentRule, LinearIssue
from orchestrator.domain.model_capabilities import (
    CapabilityCatalog,
    FounderPreferences,
    RecommendationPolicy,
    RecommendationTask,
)
from orchestrator.domain.model_routing import RoutingConfiguration
from orchestrator.domain.policy import TaskSnapshot
from orchestrator.domain.supervisor import EveningRequest, PlannedEffort, PlanningTask
from orchestrator.policies import load_policy
from tests.unit.test_control_plane import NOW, OWNER_TOKEN, Context, draft, issue
from tests.unit.test_model_recommendations import profile


def scenario() -> tuple[EveningRequest, tuple[LinearIssue, ...], RoutingConfiguration]:
    external = issue(99).model_copy(update={"state": "Done", "state_type": "completed"})
    first = issue(101).model_copy(update={"dependencies": (external.identity,)})
    second = issue(102).model_copy(update={"dependencies": (first.identity,)})
    independent = issue(103)
    tasks = tuple(
        PlanningTask(
            snapshot=TaskSnapshot(
                issue_id=i.identity.identifier,
                scope="Implement approved ordinary change",
                acceptance_criteria=("Explicit criterion", "Checks and independent review"),
                mode="autonomous",
                topology="flat",
                risk="low",
            ),
            effort=PlannedEffort(
                estimated_at=NOW - timedelta(minutes=5),
                dev_minutes=10,
                rev_minutes=4,
                dev_correction_minutes=2,
                rev_correction_minutes=1,
                assumptions="Small scoped work; CI/idle excluded",
            ),
        )
        for i in (second, independent, first)
    )
    request = EveningRequest(
        batch_id=uuid4(),
        revision=1,
        base_sha="b" * 40,
        tasks=tasks,
        valid_from=NOW - timedelta(minutes=1),
        expires_at=NOW + timedelta(hours=2),
        max_tasks=3,
        max_attempt_seconds=1800,
        max_corrections=1,
        total_time_budget_seconds=4000,
    )
    observed = (second, external, independent, first)
    inputs = {t.snapshot.issue_id: t for t in tasks}
    configuration = RoutingConfiguration(
        catalog=CapabilityCatalog(
            revision="reviewed-1",
            source="Explicit fixture, no live probe",
            models=(
                profile("sol", dev=95, rev=95).model_copy(
                    update={
                        "provider": "codex",
                        "model": "gpt-6.1-sol",
                    }
                ),
            ),
        ),
        policy=RecommendationPolicy(
            revision="quality-1", dev_quality_floor=80, rev_quality_floor=90
        ),
        preferences=FounderPreferences(revision="preferences-1"),
        tasks=tuple(
            RecommendationTask(
                task=IntakeTask(
                    identity=i.identity,
                    content_sha256=inputs[i.identity.identifier].snapshot.digest,
                    dependencies=i.dependencies,
                    risk="low",
                    kind="ordinary",
                ),
                project_id=str(i.project_id),
                repository=request.repository,
                complexity="standard",
                work_type="implementation",
            )
            for i in (first, second, independent)
        ),
    )
    return request, observed, configuration


class Configuration:
    def __init__(self, value: RoutingConfiguration) -> None:
        self.value = value

    def current(self, batch_id: UUID) -> RoutingConfiguration:
        return self.value


def prepared_control(
    *,
    base_sha: str = "b" * 40,
    two_tasks: bool = False,
    issue_content_rule: IssueContentRule | None = REQUIREMENTS_V1,
) -> tuple[Context, Configuration, ManifestDraft]:
    request, issues, configuration = scenario()
    request = request.model_copy(update={"base_sha": base_sha})
    if two_tasks:
        request = request.model_copy(
            update={
                "tasks": tuple(t for t in request.tasks if t.snapshot.issue_id != "LLM-103"),
                "max_tasks": 2,
            }
        )
        configuration = configuration.model_copy(
            update={
                "tasks": tuple(
                    t for t in configuration.tasks if t.task.identity.identifier != "LLM-103"
                )
            }
        )
        issues = tuple(i for i in issues if i.identity.identifier != "LLM-103")
    c = Context()
    c.safety.issues = {i.identity.id: i for i in issues}
    c.safety.base_sha = lambda: base_sha  # type: ignore[method-assign]
    c.safety.policy_sha256 = lambda: load_policy().digest  # type: ignore[method-assign]
    c.safety.allowed_models = lambda: frozenset({"gpt-6.1-sol"})  # type: ignore[method-assign]
    source = Configuration(configuration)
    c.service = ControlService(c.store, c.auth, c.safety, lambda: c.now, source)
    return (
        c,
        source,
        plan_evening(
            request,
            issues,
            configuration,
            load_policy(),
            NOW,
            issue_content_rule=issue_content_rule,
        ),
    )


def command(action: str, proposal: ManifestDraft, version: int = 0) -> ControlCommand:
    data = {"request_id": uuid4(), "action": action, "expected_version": version}
    data["draft" if action == "plan" else "manifest"] = (
        proposal if action == "plan" else proposal.reference()
    )
    return ControlCommand.model_validate(data)


def test_dependency_order_is_deterministic_and_complete() -> None:
    request, issues, configuration = scenario()
    result = plan_evening(request, issues, configuration, load_policy(), NOW)
    repeated = plan_evening(
        request.model_copy(update={"tasks": tuple(reversed(request.tasks))}),
        tuple(reversed(issues)),
        configuration,
        load_policy(),
        NOW,
    )
    assert result == repeated and result.reference() == repeated.reference()
    assert [t.identity.identifier for t in result.tasks] == ["LLM-101", "LLM-102", "LLM-103"]
    assert result.supervisor_plan is not None
    assert result.supervisor_plan.routing_configuration_hash == configuration.digest
    assert result.supervisor_plan.policy_reference == load_policy().manifest_reference
    assert result.supervisor_plan.request.tasks[0].effort.dev_minutes == 10
    assert not result.supervisor_plan.authorizes_execution
    brief = evening_brief(result)
    for expected in [
        result.reference().sha256,
        result.base_sha,
        "Explicit criterion",
        "DEV",
        "REV",
        "quality floor",
        "Exclusions",
        "Silence grants no authority",
    ]:
        assert expected in brief


@pytest.mark.parametrize(
    "problem", ["missing", "unfinished", "external_project", "cycle", "identity"]
)
def test_dependency_rejection(problem: str) -> None:
    request, issues, configuration = scenario()
    records = {i.identity.identifier: i for i in issues}
    if problem == "missing":
        del records["LLM-99"]
    elif problem == "unfinished":
        records["LLM-99"] = records["LLM-99"].model_copy(update={"state": "Todo"})
    elif problem == "external_project":
        records["LLM-99"] = records["LLM-99"].model_copy(update={"project_id": UUID(int=1)})
    elif problem == "identity":
        records["LLM-99"] = records["LLM-99"].model_copy(
            update={
                "identity": records["LLM-99"].identity.model_copy(update={"id": uuid4()}),
            }
        )
    else:
        target = records["LLM-101"]
        records["LLM-101"] = target.model_copy(
            update={"dependencies": (records["LLM-102"].identity,)}
        )
        configuration = configuration.model_copy(
            update={
                "tasks": tuple(
                    fact.model_copy(
                        update={
                            "task": fact.task.model_copy(
                                update={
                                    "dependencies": records[
                                        fact.task.identity.identifier
                                    ].dependencies,
                                }
                            )
                        }
                    )
                    for fact in configuration.tasks
                )
            }
        )
    with pytest.raises(ValueError):
        plan_evening(request, tuple(records.values()), configuration, load_policy(), NOW)


@pytest.mark.parametrize(
    "problem",
    [
        "parent",
        "children",
        "risk",
        "exceptional",
        "max",
        "provider",
        "acceptance",
        "future_estimate",
        "budget",
        "duration",
        "scope",
    ],
)
def test_unsupported_work_is_rejected_without_downgrade(problem: str) -> None:
    request, issues, configuration = scenario()
    if problem in {"parent", "children"}:
        issues = tuple(
            i.model_copy(
                update={
                    "parent_id" if problem == "parent" else "child_ids": UUID(int=1)
                    if problem == "parent"
                    else (UUID(int=1),),
                }
            )
            if i.identity.identifier == "LLM-101"
            else i
            for i in issues
        )
    elif problem in {"risk", "exceptional"}:
        configuration = configuration.model_copy(
            update={
                "tasks": tuple(
                    fact.model_copy(
                        update={
                            "task": fact.task.model_copy(
                                update={
                                    "risk" if problem == "risk" else "kind": "high"
                                    if problem == "risk"
                                    else "exceptional",
                                }
                            )
                        }
                    )
                    for fact in configuration.tasks
                )
            }
        )
    elif problem in {"max", "provider"}:
        configuration = configuration.model_copy(
            update={
                "catalog": configuration.catalog.model_copy(
                    update={
                        "models": tuple(
                            p.model_copy(
                                update={"tier": "max", "reasoning": "max"}
                                if problem == "max"
                                else {"provider": "paid-api"}
                            )
                            for p in configuration.catalog.models
                        ),
                    }
                )
            }
        )
    elif problem in {"acceptance", "future_estimate", "duration"}:
        item = request.tasks[0]
        changed = (
            item.model_copy(
                update={
                    "snapshot": item.snapshot.model_copy(
                        update={
                            "acceptance_criteria": ("Changed without a routing revision",),
                        }
                    )
                }
            )
            if problem == "acceptance"
            else item.model_copy(
                update={
                    "effort": item.effort.model_copy(
                        update={
                            "estimated_at": NOW + timedelta(seconds=1),
                        }
                        if problem == "future_estimate"
                        else {"dev_minutes": 31}
                    )
                }
            )
        )
        request = request.model_copy(update={"tasks": (changed, *request.tasks[1:])})
    else:
        request = request.model_copy(
            update={"total_time_budget_seconds": 1}
            if problem == "budget"
            else {"repository": "someone/other"}
        )
    with pytest.raises(ValueError):
        plan_evening(request, issues, configuration, load_policy(), NOW)


def test_exact_authenticated_approval_handoff_revision_and_revocation() -> None:
    c, source, proposal = prepared_control()
    with pytest.raises(ControlDenied):
        c.service.approved_manifest(c.owner, proposal.batch_id)
    planned = c.service.execute(c.owner, command("plan", proposal))
    assert not planned.execution_allowed
    with pytest.raises(ControlDenied):
        c.service.approved_manifest(c.owner, proposal.batch_id)
    approved = c.service.execute(c.owner, command("authorize", proposal, 1))
    manifest = c.service.approved_manifest(c.owner, proposal.batch_id)
    assert not approved.execution_allowed
    assert manifest.planning_hash == proposal.supervisor_plan.digest  # type: ignore[union-attr]
    assert manifest.approval_id == approved.snapshot.approval_id
    assert len(manifest.tasks) == 6 and all(t.max_attempts == 2 for t in manifest.tasks)
    assert all(
        t.scope_hash
        == next(
            x.input.snapshot.digest
            for x in proposal.supervisor_plan.ordered_tasks  # type: ignore[union-attr]
            if x.input.snapshot.issue_id == t.issue_id
        )
        for t in manifest.tasks
    )
    c.service.execute(c.owner, command("pause", proposal, 2))
    with pytest.raises(ControlDenied):
        c.service.approved_manifest(c.owner, proposal.batch_id)
    request = proposal.supervisor_plan.request.model_copy(update={"revision": 2})  # type: ignore[union-attr]
    request = request.model_copy(update={"exclusions": ("additional excluded task",)})
    revised = plan_evening(
        request,
        tuple(c.safety.issues.values()),
        source.value,
        load_policy(),
        NOW,
    )
    c.service.execute(c.owner, command("plan", revised, 3))
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, command("authorize", proposal, 4))
    with pytest.raises(ControlDenied):
        c.service.approved_manifest(c.owner, proposal.batch_id)
    c.service.execute(c.owner, command("authorize", revised, 4))
    refreshed = c.service.approved_manifest(c.owner, proposal.batch_id)
    assert refreshed.digest != manifest.digest and refreshed.revision == 2
    c.service.execute(c.owner, command("cancel", revised, 5))
    with pytest.raises(ControlDenied):
        c.service.approved_manifest(c.owner, proposal.batch_id)


@pytest.mark.parametrize(
    "change", ["routing", "policy", "criteria", "budget", "gates", "expired", "credential", "issue"]
)
def test_current_authority_rejects_modified_or_stale_proposals(change: str) -> None:
    c, source, proposal = prepared_control()
    c.service.execute(c.owner, command("plan", proposal))
    if change == "routing":
        source.value = source.value.model_copy(update={"optimization": "faster"})
    elif change == "policy":
        c.safety.policy_sha256 = lambda: "a" * 64  # type: ignore[method-assign]
    elif change == "expired":
        c.now = proposal.expires_at
    elif change == "credential":
        c.records = ()
    elif change == "issue":
        observed_issue = next(iter(c.safety.issues.values()))
        c.safety.issues[observed_issue.identity.id] = observed_issue.model_copy(
            update={"description": "Changed acceptance"}
        )
    else:
        assert proposal.supervisor_plan is not None
        plan = proposal.supervisor_plan
        if change == "gates":
            plan = plan.model_copy(update={"quality_gates": ()})
        elif change == "budget":
            plan = plan.model_copy(
                update={"request": plan.request.model_copy(update={"total_time_budget_seconds": 1})}
            )
        else:
            item = plan.ordered_tasks[0]
            plan = plan.model_copy(
                update={
                    "ordered_tasks": (
                        item.model_copy(
                            update={
                                "input": item.input.model_copy(
                                    update={
                                        "snapshot": item.input.snapshot.model_copy(
                                            update={"acceptance_criteria": ("weakened",)}
                                        ),
                                    }
                                )
                            }
                        ),
                        *plan.ordered_tasks[1:],
                    )
                }
            )
        proposal = proposal.model_copy(update={"supervisor_plan": plan})
    with pytest.raises(ValueError):
        c.service.execute(c.owner, command("authorize", proposal, 1))


def test_tampered_plan_cannot_be_submitted_even_for_a_new_approval() -> None:
    request, issues, config = scenario()
    result = plan_evening(request, issues, config, load_policy(), NOW)
    assert result.supervisor_plan is not None
    changed = result.model_copy(
        update={
            "supervisor_plan": result.supervisor_plan.model_copy(
                update={
                    "mandatory_exclusions": (),
                }
            )
        }
    )
    with pytest.raises(PlanningRejected):
        validate_supervisor_draft(changed, issues, config, load_policy(), NOW)


def test_requirements_version_and_every_description_byte_are_approved() -> None:
    c, source, proposal = prepared_control()
    assert proposal.issue_content_rule == REQUIREMENTS_V1
    assert proposal.supervisor_plan is not None
    issues = tuple(c.safety.issues.values())
    original = issues[0]
    annotated = original.model_copy(update={"description": original.description + " "})
    changed = plan_evening(
        proposal.supervisor_plan.request,
        (annotated, *issues[1:]),
        source.value,
        load_policy(),
        NOW,
    )
    assert changed.reference() != proposal.reference()
    assert changed.tasks[0].identity == proposal.tasks[0].identity
    with pytest.raises(ValidationError):
        ManifestDraft.model_validate(
            {**proposal.model_dump(), "issue_content_rule": "unrecognized-v2"}
        )


def test_new_sup_approval_requires_explicit_content_rule() -> None:
    c, _, historical = prepared_control(issue_content_rule=None)
    with pytest.raises(ControlDenied, match="explicit requirements content rule"):
        c.service.execute(c.owner, command("plan", historical))


def test_historical_control_draft_digest_is_unchanged() -> None:
    historical = draft().model_dump(mode="json", exclude={"supervisor_plan"})
    canonical = json.dumps(historical, sort_keys=True, separators=(",", ":"))
    restored = ManifestDraft.model_validate(historical)
    assert restored.reference().sha256 == hashlib.sha256(canonical.encode()).hexdigest()


def test_no_funding_execution_or_expanded_authority_fields() -> None:
    request, issues, config = scenario()
    proposal = plan_evening(request, issues, config, load_policy(), NOW)
    assert proposal.supervisor_plan is not None
    for field in ["purchased_credits_enabled", "paid_api_fallback", "live_dispatch_enabled"]:
        assert getattr(proposal.supervisor_plan.funding, field) is False
        bad = proposal.supervisor_plan.funding.model_dump()
        bad[field] = True
        with pytest.raises(ValidationError):
            type(proposal.supervisor_plan.funding).model_validate(bad)
    with pytest.raises(ValidationError):
        EveningRequest.model_validate({**request.model_dump(), "incremental_api_budget": 1})
    assert ApprovedManifest.model_fields["planning_hash"].default is None


def test_existing_http_interface_denies_changed_configuration_without_side_effects() -> None:
    c, source, proposal = prepared_control()
    client = TestClient(create_hosted_app(c.service, c.auth), base_url="https://control.example")
    headers = {"Authorization": "Bearer " + OWNER_TOKEN}
    planned = client.post(
        "/v1/commands", headers=headers, json=command("plan", proposal).model_dump(mode="json")
    )
    assert planned.status_code == 200 and not planned.json()["execution_allowed"]
    source.value = source.value.model_copy(update={"optimization": "faster"})
    denied = client.post(
        "/v1/commands",
        headers=headers,
        json=command("authorize", proposal, 1).model_dump(mode="json"),
    )
    assert denied.status_code == 403
    current = c.store.read(proposal.batch_id)
    assert current is not None and current.state == "planned" and current.version == 1
    assert len(c.store.evidence(proposal.batch_id)) == 1


def test_revised_model_envelope_requires_fresh_owner_approval() -> None:
    c, source, proposal = prepared_control()
    c.service.execute(c.owner, command("plan", proposal))
    c.service.execute(c.owner, command("authorize", proposal, 1))
    initial = c.service.approved_manifest(c.owner, proposal.batch_id)
    c.service.execute(c.owner, command("pause", proposal, 2))
    source.value = source.value.model_copy(
        update={
            "catalog": source.value.catalog.model_copy(
                update={
                    "models": tuple(
                        p.model_copy(update={"reasoning": "high", "tier": "high"})
                        for p in source.value.catalog.models
                    ),
                }
            )
        }
    )
    assert proposal.supervisor_plan is not None
    revised = plan_evening(
        proposal.supervisor_plan.request.model_copy(update={"revision": 2}),
        tuple(c.safety.issues.values()),
        source.value,
        load_policy(),
        NOW,
    )
    c.service.execute(c.owner, command("plan", revised, 3))
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, command("authorize", proposal, 4))
    with pytest.raises(ControlDenied):
        c.service.approved_manifest(c.owner, proposal.batch_id)
    c.service.execute(c.owner, command("authorize", revised, 4))
    refreshed = c.service.approved_manifest(c.owner, proposal.batch_id)
    assert initial.routing_configuration_hash != refreshed.routing_configuration_hash
    assert all(t.models[0].efforts == ("high",) for t in refreshed.tasks)
    assert all(t.models[0].efforts == ("xhigh",) for t in initial.tasks)


def test_control_rejects_noninitial_revision_and_missing_trusted_configuration() -> None:
    c, source, proposal = prepared_control()
    assert proposal.supervisor_plan is not None
    revised = plan_evening(
        proposal.supervisor_plan.request.model_copy(update={"revision": 2}),
        tuple(c.safety.issues.values()),
        source.value,
        load_policy(),
        NOW,
    )
    with pytest.raises(ControlDenied, match="initial SUP"):
        c.service.execute(c.owner, command("plan", revised))
    unconfigured = ControlService(c.store, c.auth, c.safety, lambda: NOW)
    with pytest.raises(ControlDenied, match="routing configuration"):
        unconfigured.execute(c.owner, command("plan", proposal))
    assert not c.store.events


def test_historical_approved_digest_with_routing_pin_is_unchanged() -> None:
    from tests.unit.test_policy_packets import prepared

    _, manifest, _, _, _ = prepared()
    historical = manifest.model_dump(
        mode="json", exclude={"planning_hash", "total_time_budget_seconds"}
    )
    canonical = json.dumps(historical, sort_keys=True, separators=(",", ":"))
    restored = ApprovedManifest.model_validate(historical)
    assert restored.digest == hashlib.sha256(canonical.encode()).hexdigest()


def test_proposal_hash_is_stable_across_json_roundtrips_and_python_hash_seeds() -> None:
    request, issues, configuration = scenario()
    proposal = plan_evening(request, issues, configuration, load_policy(), NOW)
    restored = ManifestDraft.model_validate_json(proposal.model_dump_json())
    assert restored.reference() == proposal.reference()
    validate_supervisor_draft(restored, issues, configuration, load_policy(), NOW)
    script = """
from uuid import UUID
from tests.unit.test_supervisor_planning import scenario, NOW
from orchestrator.application.supervisor import plan_evening
from orchestrator.policies import load_policy
request, issues, configuration = scenario()
request = request.model_copy(update={"batch_id": UUID(int=63)})
proposal = plan_evening(request, issues, configuration, load_policy(), NOW)
print(proposal.reference().sha256)
"""
    digests = set()
    for seed in ("1", "2", "3", "7", "99"):
        result = subprocess.run(
            [sys.executable, "-c", script],
            env={**os.environ, "PYTHONHASHSEED": seed},
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
        digests.add(result.stdout.strip())
    assert len(digests) == 1


@pytest.mark.parametrize("role", ["dev_correction_minutes", "rev_correction_minutes"])
@pytest.mark.parametrize("cap_seconds", [60, 1800])
@pytest.mark.parametrize("rounds", [0, 1, 2, 3])
@pytest.mark.parametrize("excess_seconds", [0, 1])
def test_aggregate_correction_estimates_fit_authorized_attempt_count_and_cap(
    role: str,
    cap_seconds: int,
    rounds: int,
    excess_seconds: int,
) -> None:
    request, issues, configuration = scenario()
    item = next(t for t in request.tasks if t.snapshot.issue_id == "LLM-103")
    effort = item.effort.model_copy(
        update={
            "dev_minutes": 0.5,
            "rev_minutes": 0.5,
            "dev_correction_minutes": 0,
            "rev_correction_minutes": 0,
            role: (rounds * cap_seconds + excess_seconds) / 60,
        }
    )
    request = request.model_copy(
        update={
            "tasks": (item.model_copy(update={"effort": effort}),),
            "max_tasks": 1,
            "max_corrections": rounds,
            "max_attempt_seconds": cap_seconds,
            "expires_at": NOW + timedelta(days=1),
            "total_time_budget_seconds": 50000,
        }
    )
    configuration = configuration.model_copy(
        update={
            "tasks": tuple(
                fact for fact in configuration.tasks if fact.task.identity.identifier == "LLM-103"
            )
        }
    )
    if excess_seconds:
        with pytest.raises(PlanningRejected):
            plan_evening(
                request, issues, configuration, load_policy(), NOW, pilot_attempt_limit=None
            )
    else:
        # With multiple rounds, aggregate correction effort can exceed ONE cap.
        assert plan_evening(
            request, issues, configuration, load_policy(), NOW, pilot_attempt_limit=None
        ).supervisor_plan


def test_approved_budget_is_hash_bound_and_pre_budget_SUP_hash_is_preserved() -> None:
    c, _, proposal = prepared_control()
    c.service.execute(c.owner, command("plan", proposal))
    c.service.execute(c.owner, command("authorize", proposal, 1))
    manifest = c.service.approved_manifest(c.owner, proposal.batch_id)
    assert manifest.total_time_budget_seconds == 4000
    increased = manifest.model_copy(update={"total_time_budget_seconds": 4001.0})
    assert increased.digest != manifest.digest
    historical = manifest.model_dump(mode="json", exclude={"total_time_budget_seconds"})
    canonical = json.dumps(historical, sort_keys=True, separators=(",", ":"))
    restored = ApprovedManifest.model_validate(historical)
    assert restored.total_time_budget_seconds is None
    assert restored.planning_hash == manifest.planning_hash
    assert restored.digest == hashlib.sha256(canonical.encode()).hexdigest()
