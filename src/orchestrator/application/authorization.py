"""Deterministic gates; no provider dispatch, funding or quota policy."""

from datetime import datetime

from pydantic import ValidationError

from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDecision,
    AuthorizationDenied,
    DispatchBaseProof,
    ExceptionalApproval,
)
from orchestrator.domain.jobs import AttemptRecord, JobRecord
from orchestrator.policies import APPROVED_POLICY_HASH


def require_manifest_policy(manifest: ApprovedManifest) -> str:
    """Current immutable composition, never an upgrade of historical approval."""
    if (
        manifest.policy_revision != f"playbook-6@{APPROVED_POLICY_HASH}"
        or manifest.routing_configuration_hash is None
    ):
        raise AuthorizationDenied("missing_or_incompatible_manifest_policy_pins")
    return manifest.routing_configuration_hash


def evaluate_authorization(
    manifest: ApprovedManifest,
    job: JobRecord,
    attempt: AttemptRecord,
    now: datetime,
    exceptional: ExceptionalApproval | None = None,
    *,
    integration_base: DispatchBaseProof | None = None,
) -> AuthorizationDecision:
    """Pure policy after authoritative current-revision/revocation lookup.

    Revalidate even constructed/copied Pydantic objects. No parent/task inheritance.
    Caller must recheck current persisted authority for every attempt/continuation.
    """
    try:
        manifest = ApprovedManifest.model_validate(manifest)
        require_manifest_policy(manifest)
        job = JobRecord.model_validate(job.model_dump())
        attempt = AttemptRecord.model_validate(attempt.model_dump())
        if exceptional is not None:
            exceptional = ExceptionalApproval.model_validate(exceptional)
        return _evaluate(manifest, job, attempt, now, exceptional, integration_base)
    except (ValidationError, TypeError, ValueError, AttributeError):
        raise AuthorizationDenied("invalid_authorization_input") from None


def _evaluate(
    m: ApprovedManifest,
    j: JobRecord,
    a: AttemptRecord,
    now: datetime,
    e: ExceptionalApproval | None,
    integration_base: DispatchBaseProof | None,
) -> AuthorizationDecision:
    def require(condition: bool, reason: str) -> None:
        if not condition:
            raise AuthorizationDenied(reason)

    require(now.tzinfo is not None, "naive_clock")
    require(m.approved_at <= now and m.not_before <= now < m.expires_at, "batch_window")
    require(
        (
            j.batch_id,
            j.manifest_revision,
            j.manifest_hash,
            j.project_id,
            j.repository,
            j.base_sha,
            j.policy_revision,
        )
        == (
            m.batch_id,
            m.revision,
            m.digest,
            m.project_id,
            m.repository,
            dispatch_base(m, integration_base, j.issue_id),
            m.policy_revision,
        ),
        "manifest_binding",
    )
    task = next((t for t in m.tasks if (t.issue_id, t.role) == (j.issue_id, j.role)), None)
    require(task is not None, "task_not_explicitly_approved")
    assert task is not None
    require(j.scope_hash == task.scope_hash, "scope_mismatch")
    require(
        any(j.model == x.model and j.reasoning in x.efforts for x in task.models),
        "model_effort_outside_envelope",
    )
    require(
        a.job_id == j.job_id
        and (a.role, a.provider, a.model, a.reasoning)
        == (j.role, j.provider, j.model, j.reasoning),
        "attempt_binding",
    )
    require(
        a.state in {"leased", "running"} and j.state in {"leased", "running"},
        "attempt_not_executable",
    )
    require(j.available_at >= m.not_before and j.available_at <= now < j.expires_at, "job_window")
    require(
        j.expires_at <= task.deadline and a.deadline <= task.deadline, "deadline_outside_allowance"
    )
    require(
        j.time_budget_seconds <= task.time_budget_seconds
        and (a.deadline - a.claimed_at).total_seconds() <= task.time_budget_seconds,
        "budget_outside_allowance",
    )
    require(a.claimed_at <= now < min(a.deadline, a.lease_expires_at), "attempt_expired")
    require(a.attempt_number <= j.max_attempts <= task.max_attempts, "retry_allowance")
    until = min(m.expires_at, task.deadline, a.deadline, a.lease_expires_at)
    exceptional_id = None
    if j.reasoning in {"max", "ultra"}:
        require(e is not None, "exceptional_approval_required")
        assert e is not None
        require(
            (
                e.batch_id,
                e.manifest_revision,
                e.manifest_hash,
                e.attempt_id,
                e.attempt_number,
                e.issue_id,
                e.role,
                e.scope_hash,
                e.model,
                e.reasoning,
            )
            == (
                m.batch_id,
                m.revision,
                m.digest,
                a.attempt_id,
                a.attempt_number,
                j.issue_id,
                j.role,
                j.scope_hash,
                j.model,
                j.reasoning,
            ),
            "exceptional_binding",
        )
        require(
            m.approved_at <= e.approved_at <= now and e.not_before <= now < e.expires_at,
            "exceptional_window",
        )
        require(
            a.deadline <= e.deadline and j.time_budget_seconds <= e.time_budget_seconds,
            "exceptional_budget",
        )
        until = min(until, e.expires_at, e.deadline)
        exceptional_id = e.approval_id
    return AuthorizationDecision(
        attempt_id=a.attempt_id,
        batch_id=m.batch_id,
        manifest_revision=m.revision,
        manifest_hash=m.digest,
        approval_id=m.approval_id,
        exceptional_approval_id=exceptional_id,
        evaluated_at=now,
        valid_until=until,
        integration_base=integration_base,
    )


def dispatch_base(
    manifest: ApprovedManifest, proof: DispatchBaseProof | None, issue_id: str
) -> str:
    """Pure binding only; trusted persistence must independently establish the proof."""
    if proof is None:
        return manifest.base_sha
    proof = DispatchBaseProof.model_validate(proof.model_dump())
    if (
        (
            proof.batch_id,
            proof.manifest_revision,
            proof.manifest_hash,
            proof.anchor_sha,
            proof.issue_id,
        )
        != (manifest.batch_id, manifest.revision, manifest.digest, manifest.base_sha, issue_id)
        or proof.branch != f"batch/{manifest.batch_id}"
        or proof.head_sha == proof.anchor_sha
        or len(set(proof.operations)) != len(proof.operations)
    ):
        raise AuthorizationDenied("unproven_batch_integration_base")
    return proof.head_sha
