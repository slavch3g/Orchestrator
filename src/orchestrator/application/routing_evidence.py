"""Read-only planned/selected/reported comparison using existing durable audits."""

from orchestrator.application.model_routing import RoutingDenied
from orchestrator.application.scheduler import request_hash
from orchestrator.domain.jobs import JobRecord
from orchestrator.domain.model_routing import RoutingDecision, RoutingExecutionEvidence
from orchestrator.domain.runner import ExecutionRequest
from orchestrator.domain.scheduler import SchedulerEvent


def execution_evidence(
    decision: RoutingDecision,
    job: JobRecord,
    execution: ExecutionRequest,
    event: SchedulerEvent,
) -> RoutingExecutionEvidence:
    """Caller reads job/event from trusted stores; this function grants nothing.

    Existing scheduler journal remains the durable source. No parallel ledger,
    settlement, model report or elapsed-time consumption inference is introduced.
    """
    decision = RoutingDecision.model_validate(decision.model_dump())
    job = JobRecord.model_validate(job.model_dump())
    execution = ExecutionRequest.model_validate(execution.model_dump())
    event = SchedulerEvent.model_validate(event.model_dump())
    request = decision.request
    pin = decision.policy_pin
    candidate = decision.constrained_candidate
    if (
        candidate is None
        or (pin.batch_id, pin.manifest_revision, pin.manifest_hash)
        != (request.batch_id, request.manifest_revision, request.manifest_hash)
        or pin.routing_configuration_hash != request.configuration_hash
        or f"{pin.policy_revision}@{pin.policy_hash}" != request.engineering_policy_reference
        or job.policy_revision != request.engineering_policy_reference
        or (job.batch_id, job.manifest_revision, job.manifest_hash, job.scope_hash)
        != (request.batch_id, request.manifest_revision, request.manifest_hash, request.scope_hash)
        or (job.issue_id, job.role, job.base_sha, job.repository)
        != (request.identity.identifier, request.role, request.base_sha, execution.repository)
        or (execution.attempt_id, event.identity.attempt_id)
        != (request.attempt_id, request.attempt_id)
        or (event.job_id, event.issue_id, event.role) != (job.job_id, job.issue_id, job.role)
        or (execution.issue_id, execution.role, execution.base_sha)
        != (job.issue_id, job.role, job.base_sha)
        or (execution.model, execution.reasoning) != (candidate.model, candidate.reasoning)
        or (job.model, job.reasoning) != (execution.model, execution.reasoning)
        or (event.requested_model, event.requested_reasoning)
        != (execution.model, execution.reasoning)
        or event.request_hash != request_hash(execution)
        or event.evaluated_at < decision.evaluated_at
        or execution.deadline > request.deadline
        or job.expires_at > request.deadline
        or event.deadline > request.deadline
        or execution.time_budget_seconds > request.time_budget_seconds
        or (execution.funding_mode, event.funding_mode)
        != (request.funding_mode, request.funding_mode)
    ):
        raise RoutingDenied("scheduler evidence does not bind exact routing candidate/request")
    planned = decision.planned_profile
    return RoutingExecutionEvidence(
        policy_pin=pin,
        scheduler_event_id=event.event_id,
        attempt_id=request.attempt_id,
        planned_model=planned.model if planned else None,
        planned_reasoning=planned.reasoning if planned else None,
        job_selected_model=execution.model,
        job_selected_reasoning=execution.reasoning,
        reported_model=event.reported_model,
        reported_reasoning=event.reported_reasoning,
        execution_status="blocked" if event.action == "blocked" else "unverified",
        reasons=event.reasons,
    )
