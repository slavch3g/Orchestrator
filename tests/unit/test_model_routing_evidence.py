from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import ValidationError

from orchestrator.application.model_routing import RoutingDenied
from orchestrator.application.routing_evidence import execution_evidence
from orchestrator.application.scheduler import request_hash
from orchestrator.domain.jobs import JobRecord, LeaseIdentity
from orchestrator.domain.model_routing import RoutingDecision, RoutingExecutionEvidence
from orchestrator.domain.runner import ExecutionRequest
from orchestrator.domain.scheduler import SchedulerEvent
from tests.unit.test_model_routing import NOW, router


def audited() -> tuple[RoutingDecision, JobRecord, ExecutionRequest, SchedulerEvent]:
    service, _, _, resources, request = router()
    resources.used = 92.0  # planned Extra High, constrained Medium; still no live dispatch.
    decision = service.route(request)
    selected = decision.constrained_candidate
    assert selected is not None
    job = JobRecord(
        idempotency_key="fixture-route",
        job_id=uuid4(),
        issue_id=request.identity.identifier,
        batch_id=request.batch_id,
        manifest_revision=request.manifest_revision,
        manifest_hash=request.manifest_hash,
        scope_hash=request.scope_hash,
        policy_revision=request.engineering_policy_reference,
        base_sha=request.base_sha,
        role=request.role,
        model=selected.model,
        reasoning=selected.reasoning,
        available_at=NOW,
        expires_at=request.deadline,
        time_budget_seconds=request.time_budget_seconds,
        state="leased",
        created_at=NOW,
    )
    execution = ExecutionRequest(
        attempt_id=request.attempt_id,
        role=request.role,
        issue_id=job.issue_id,
        base_sha=job.base_sha,
        worktree=Path("/tmp/routing-evidence"),
        instructions="mocked only; never executed",
        model=selected.model,
        reasoning=selected.reasoning,
        deadline=request.deadline,
        time_budget_seconds=request.time_budget_seconds,
    )
    event = SchedulerEvent(
        event_id=uuid4(),
        identity=LeaseIdentity(
            attempt_id=request.attempt_id,
            lease_id=uuid4(),
            worker_id="fixture",
            fencing_token=1,
        ),
        job_id=job.job_id,
        issue_id=job.issue_id,
        operation="dispatch",
        request_hash=request_hash(execution),
        evaluated_at=NOW,
        deadline=request.deadline,
        elapsed_seconds=123.0,
        action="blocked",
        reasons=("funding_capability_gap",),
        role=request.role,
        requested_model=selected.model,
        requested_reasoning=selected.reasoning,
        funding_mode="subscription",
    )
    return decision, job, execution, event


def test_planned_selected_and_reported_remain_distinct_with_unknown_consumption() -> None:
    decision, job, execution, event = audited()
    record = execution_evidence(decision, job, execution, event)
    assert record.planned_reasoning == "xhigh" and record.job_selected_reasoning == "medium"
    assert record.execution_status == "blocked"
    assert record.executed_model is None and record.executed_reasoning is None
    assert record.reported_reasoning is None and record.actual_consumption is None
    assert not record.authorizes_execution
    reported = event.model_copy(
        update={"reported_model": "runner-reported", "reported_reasoning": "medium"}
    )
    assert (
        execution_evidence(decision, job, execution, reported).reported_model == "runner-reported"
    )
    assert execution_evidence(decision, job, execution, reported).actual_consumption is None


def test_completed_status_and_runner_report_do_not_prove_executed_model() -> None:
    decision, job, execution, event = audited()
    event = event.model_copy(
        update={
            "action": "completed",
            "reported_model": "runner-reported",
            "reported_reasoning": "medium",
        }
    )
    record = execution_evidence(decision, job, execution, event)
    assert record.job_selected_model == execution.model
    assert record.reported_model == "runner-reported"
    assert record.execution_status == "unverified"
    assert record.executed_model is None and record.executed_reasoning is None
    assert record.actual_consumption is None
    assert "selected_model" not in record.model_dump()


@pytest.mark.parametrize("field", ["executed_model", "executed_reasoning"])
def test_job_selection_cannot_be_deserialized_as_verified_execution(field: str) -> None:
    decision, job, execution, event = audited()
    record = execution_evidence(decision, job, execution, event)
    with pytest.raises(ValidationError):
        RoutingExecutionEvidence.model_validate(dict(record.model_dump(), **{field: "claimed"}))


@pytest.mark.parametrize(
    "field,value",
    [
        ("request_hash", "b" * 64),
        ("job_id", uuid4()),
        ("role", "REV"),
        ("requested_reasoning", "ultra"),
    ],
)
def test_unrelated_scheduler_evidence_cannot_be_joined(field: str, value: str) -> None:
    decision, job, execution, event = audited()
    with pytest.raises(RoutingDenied):
        execution_evidence(decision, job, execution, event.model_copy(update={field: value}))


def test_scope_and_request_changes_invalidate_exact_candidate_evidence() -> None:
    decision, job, execution, event = audited()
    with pytest.raises(RoutingDenied):
        execution_evidence(
            decision, job.model_copy(update={"scope_hash": "b" * 64}), execution, event
        )
    with pytest.raises(RoutingDenied):
        execution_evidence(
            decision, job, execution.model_copy(update={"instructions": "changed"}), event
        )


@pytest.mark.parametrize(
    "pin_field", ["policy_hash", "routing_configuration_hash", "manifest_hash"]
)
def test_evidence_rejects_substituted_composed_pins(pin_field: str) -> None:
    decision, job, execution, event = audited()
    changed = decision.model_copy(
        update={"policy_pin": decision.policy_pin.model_copy(update={pin_field: "f" * 64})}
    )
    with pytest.raises(RoutingDenied):
        execution_evidence(changed, job, execution, event)
