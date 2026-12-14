"""Transactional reads for reserving a PR for the entire settled batch."""

from datetime import datetime
from typing import Protocol
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Connection, select

from orchestrator.application.policy_packets import pin_batch
from orchestrator.domain.authorization import ApprovedManifest
from orchestrator.domain.batch import BatchRejected, BatchRun
from orchestrator.domain.batch_pr import (
    BatchPRBinding,
    BatchPRConfirmation,
    BatchPREvidence,
    BatchPRReceipt,
    BatchPRRequest,
)
from orchestrator.domain.jobs import AttemptRecord, has_exact_terminal_stop
from orchestrator.domain.policy import content_hash
from orchestrator.domain.supervisor import SupervisorPlan
from orchestrator.persistence.authorization_tables import authorized_attempts
from orchestrator.persistence.batch_authority import verified_chain
from orchestrator.persistence.batch_tables import batch_attempts
from orchestrator.persistence.lifecycle_tables import lifecycles, preparation_intents
from orchestrator.persistence.queue_tables import attempts, jobs
from orchestrator.policies import load_policy


class BatchPRRecords(Protocol):
    """Trusted local control records read in the caller's transaction.

    Implementations read authenticated records for the current run, holding
    locks against conflicting updates through commit. They return None for
    missing, revoked or superseded data. Neither method performs transport
    operations or accepts evidence authored by an agent.
    """

    def current_evidence(self, c: Connection, batch_id: UUID) -> BatchPREvidence | None:
        """Read current owned refs, integrated diff, results and open permission."""
        ...

    def verified_confirmation(
        self, c: Connection, request: BatchPRRequest, proof_id: UUID
    ) -> BatchPRConfirmation | None:
        """Read authenticated creation proof and verified current PR eligibility."""
        ...


def verified_final_binding(
    c: Connection,
    manifest: ApprovedManifest,
    plan: SupervisorPlan,
    run: BatchRun,
    active_attempt_id: UUID | None,
) -> tuple[BatchPRBinding, datetime]:
    expected = tuple(task.input.snapshot.issue_id for task in plan.ordered_tasks)
    if (
        run.state != "FINAL_CHECKS"
        or run.active_issue is not None
        or run.sync_pending is not None
        or run.unbound_claim is not None
        or run.failures
        or not expected
        or run.completed != expected
        or run.head_ci is None
    ):
        raise BatchRejected("complete synchronized batch required in approved task order")
    records = verified_chain(c, manifest, run, plan)
    _require_settled_execution(c, manifest, expected, active_attempt_id)
    heads = {run.anchor_sha}
    last_fact = run.head_ci.observed_at
    receipts = []
    for record in records:
        assert record.merge is not None and record.cleanup is not None
        if record.merge.merge_sha in heads:
            raise BatchRejected("receipt chain must strictly advance from the batch anchor")
        heads.add(record.merge.merge_sha)
        last_fact = max(last_fact, record.merge.observed_at, record.cleanup.observed_at)
        receipts.append(
            BatchPRReceipt(
                operation_id=record.plan.operation_id,
                receipt_sha256=content_hash(record.model_dump(mode="json")),
            )
        )
    return (
        BatchPRBinding(
            policy=pin_batch(manifest, load_policy()),
            approval_id=manifest.approval_id,
            task_ids=expected,
            receipts=tuple(receipts),
            anchor_sha=run.anchor_sha,
            head_sha=run.head_sha,
        ),
        last_fact,
    )


def _require_settled_execution(
    c: Connection,
    manifest: ApprovedManifest,
    task_ids: tuple[str, ...],
    active_attempt_id: UUID | None,
) -> None:
    batch_id = manifest.batch_id
    if (
        c.scalar(
            select(jobs.c.job_id)
            .where(
                jobs.c.batch_id == batch_id,
                jobs.c.state.not_in(("succeeded", "failed", "cancelled", "expired")),
            )
            .limit(1)
        )
        is not None
    ):
        raise BatchRejected("batch has an outstanding job")
    if (
        c.scalar(
            select(lifecycles.c.lifecycle_id)
            .where(
                lifecycles.c.batch_id == batch_id,
                (lifecycles.c.payload["phase"].astext.is_distinct_from("VALIDATED"))
                | (lifecycles.c.issue_id.not_in(task_ids)),
            )
            .limit(1)
        )
        is not None
    ):
        raise BatchRejected("batch has an unsettled issue lifecycle")
    if (
        c.scalar(
            select(preparation_intents.c.attempt_id)
            .where(
                preparation_intents.c.batch_id == batch_id,
                (preparation_intents.c.phase != "resolved")
                | (preparation_intents.c.issue_id.not_in(task_ids)),
            )
            .limit(1)
        )
        is not None
    ):
        raise BatchRejected("batch has an outstanding preparation")

    histories = c.execute(
        select(
            *attempts.c,
            jobs.c.batch_id.label("job_batch"),
            jobs.c.manifest_revision,
            jobs.c.manifest_hash,
            jobs.c.issue_id,
            jobs.c.role.label("job_role"),
            authorized_attempts.c.batch_id.label("authorized_batch"),
            authorized_attempts.c.revision.label("authorized_revision"),
            authorized_attempts.c.issue_id.label("authorized_issue"),
            authorized_attempts.c.role.label("authorized_role"),
            preparation_intents.c.batch_id.label("prepared_batch"),
            preparation_intents.c.issue_id.label("prepared_issue"),
            preparation_intents.c.phase.label("preparation_phase"),
            batch_attempts.c.batch_id.label("reserved_batch"),
        )
        .join(jobs, jobs.c.job_id == attempts.c.job_id)
        .outerjoin(authorized_attempts, authorized_attempts.c.attempt_id == attempts.c.attempt_id)
        .outerjoin(preparation_intents, preparation_intents.c.attempt_id == attempts.c.attempt_id)
        .outerjoin(batch_attempts, batch_attempts.c.attempt_id == attempts.c.attempt_id)
        .where(
            (jobs.c.batch_id == batch_id)
            | (authorized_attempts.c.batch_id == batch_id)
            | (preparation_intents.c.batch_id == batch_id)
            | (batch_attempts.c.batch_id == batch_id)
        )
    ).mappings()
    for row in histories:
        attempt = AttemptRecord.model_validate({col.name: row[col.name] for col in attempts.c})
        if (
            attempt.attempt_id == active_attempt_id
            or row["job_batch"] != batch_id
            or row["manifest_revision"] != manifest.revision
            or row["manifest_hash"] != manifest.digest
            or row["issue_id"] not in task_ids
            or row["authorized_batch"] != batch_id
            or row["authorized_revision"] != manifest.revision
            or row["authorized_issue"] != row["issue_id"]
            or row["authorized_role"] != attempt.role
            or row["job_role"] != attempt.role
            or row["prepared_batch"] != batch_id
            or row["prepared_issue"] != row["issue_id"]
            or row["preparation_phase"] != "resolved"
            or row["reserved_batch"] not in {None, batch_id}
            or not has_exact_terminal_stop(attempt)
        ):
            raise BatchRejected("batch retains an unbound or unresolved execution claim")


def require_current_evidence(
    raw: BatchPREvidence | None, binding: BatchPRBinding, finalized_at: datetime, now: datetime
) -> BatchPREvidence:
    if raw is None:
        raise BatchRejected("current trusted whole-batch PR evidence required")
    try:
        evidence = BatchPREvidence.model_validate(raw.model_dump())
    except ValidationError:
        raise BatchRejected("invalid trusted batch PR evidence") from None
    scope = evidence.scope
    if (
        scope.binding != binding
        or scope.develop_base_sha == binding.head_sha
        or not finalized_at <= evidence.refs_observed_at <= now < evidence.refs_expires_at
    ):
        raise BatchRejected("current full diff and exact owned refs required")
    digest = scope.digest
    passed = (evidence.regression, evidence.review)
    contributor_principals = {identity.principal_id for identity in scope.contributors}
    contributor_sessions = {identity.session_id for identity in scope.contributors}
    if (
        (evidence.regression.kind, evidence.review.kind)
        != ("full_regression", "independent_review")
        or len(
            {
                evidence.regression.evidence_id,
                evidence.review.evidence_id,
                evidence.permit.permission_id,
            }
        )
        != 3
        or any(
            check.scope_sha256 != digest
            or check.verdict != "PASS"
            or not finalized_at <= check.completed_at <= check.observed_at <= now < check.expires_at
            or check.identity.principal_id in contributor_principals
            or check.identity.session_id in contributor_sessions
            for check in passed
        )
    ):
        raise BatchRejected("fresh independent full-regression and review evidence required")
    if evidence.permit.scope_sha256 != digest or not (
        evidence.permit.valid_from <= now < evidence.permit.expires_at
    ):
        raise BatchRejected("current scope-bound permission to open the PR required")
    return evidence
