"""Current approved anchor and proven integration advances; internal SQL reads only."""

from uuid import UUID

from sqlalchemy import Connection, select, text

from orchestrator.application.authorization import require_manifest_policy
from orchestrator.application.github import REQUIRED_JOBS
from orchestrator.application.policy_packets import pin_batch
from orchestrator.application.supervisor import prepare_approved_manifest
from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDenied,
    DispatchBaseProof,
)
from orchestrator.domain.batch import BatchRejected, BatchRun
from orchestrator.domain.control import ControlEvent
from orchestrator.domain.integration_completion import IntegrationRecord
from orchestrator.domain.lifecycle import Lifecycle, next_attempt_role
from orchestrator.domain.supervisor import SupervisorPlan
from orchestrator.persistence.authorization_tables import batches, manifests
from orchestrator.persistence.batch_tables import batch_attempts, batch_runs
from orchestrator.persistence.completion_tables import integrations
from orchestrator.persistence.control_events import control_events
from orchestrator.persistence.lifecycle_tables import lifecycles
from orchestrator.persistence.transactions import database_now
from orchestrator.policies import load_policy


def selected_attempt_role(connection: Connection, batch_id: UUID, issue_id: str) -> str | None:
    raw = connection.scalar(
        select(lifecycles.c.payload).where(
            lifecycles.c.batch_id == batch_id, lifecycles.c.issue_id == issue_id
        )
    )
    return next_attempt_role(Lifecycle.model_validate(raw).phase if raw is not None else None)


def approved_plan(connection: Connection, manifest: ApprovedManifest) -> SupervisorPlan:
    raw = connection.scalar(
        select(control_events.c.event)
        .where(control_events.c.batch_id == manifest.batch_id)
        .order_by(control_events.c.sequence.desc())
        .limit(1)
    )
    if raw is None or manifest.total_time_budget_seconds is None:
        raise BatchRejected("missing current SUP approval or aggregate budget")
    snapshot = ControlEvent.model_validate(raw).snapshot
    if prepare_approved_manifest(snapshot).digest != manifest.digest:
        raise BatchRejected("current exact SUP approval changed")
    assert snapshot.manifest.supervisor_plan is not None
    return snapshot.manifest.supervisor_plan


def current_manifest(connection: Connection, batch_id: UUID) -> ApprovedManifest | None:
    revision = connection.scalar(
        select(batches.c.current_revision).where(batches.c.batch_id == batch_id).with_for_update()
    )
    row = (
        connection.execute(
            select(manifests)
            .where(manifests.c.batch_id == batch_id, manifests.c.revision == revision)
            .with_for_update()
        )
        .mappings()
        .one_or_none()
    )
    if row is None or row["revoked_at"] is not None:
        return None
    manifest = ApprovedManifest.model_validate(row["payload"])
    require_manifest_policy(manifest)
    now = database_now(connection)
    if (
        manifest.batch_id != batch_id
        or manifest.revision != revision
        or manifest.digest != row["manifest_hash"]
        or manifest.approval_id != row["approval_id"]
        or not manifest.approved_at <= now
        or not manifest.not_before <= now < manifest.expires_at
    ):
        return None
    return manifest


def run_base(
    connection: Connection, manifest: ApprovedManifest, issue_id: str
) -> DispatchBaseProof | None:
    if connection.scalar(text("SELECT to_regclass('orchestration.supervisor_batches')")) is None:
        if manifest.planning_hash is not None:
            raise AuthorizationDenied("SUP batch schema unavailable")
        return None  # Explicit old-schema migration compatibility; exact anchor only.
    raw = connection.scalar(
        select(batch_runs.c.payload)
        .where(batch_runs.c.batch_id == manifest.batch_id)
        .with_for_update()
    )
    if raw is None:
        return None  # Historical non-batch callers retain their exact anchor gate.
    run = BatchRun.model_validate(raw)
    approved_plan(connection, manifest)
    if (
        run.reference.revision != manifest.revision
        or run.reference.sha256 != manifest.digest
        or run.anchor_sha != manifest.base_sha
        or run.total_seconds != manifest.total_time_budget_seconds
        or run.state != "ACTIVE"
        or run.active_issue != issue_id
    ):
        raise AuthorizationDenied("batch_not_current_selected_active_issue")
    head = validate_chain(connection, manifest, run)
    if not run.operations:
        return None
    return DispatchBaseProof(
        batch_id=manifest.batch_id,
        manifest_revision=manifest.revision,
        manifest_hash=manifest.digest,
        issue_id=issue_id,
        branch=run.branch,
        anchor_sha=run.anchor_sha,
        head_sha=head,
        operations=run.operations,
    )


def reservation(
    connection: Connection, batch_id: UUID, attempt_id: UUID
) -> tuple[bool | None, float | None]:
    if connection.scalar(text("SELECT to_regclass('orchestration.supervisor_batches')")) is None:
        return None, None
    if (
        connection.scalar(select(batch_runs.c.batch_id).where(batch_runs.c.batch_id == batch_id))
        is None
    ):
        return None, None
    seconds = connection.scalar(
        select(batch_attempts.c.seconds).where(
            batch_attempts.c.batch_id == batch_id, batch_attempts.c.attempt_id == attempt_id
        )
    )
    return seconds is not None, float(seconds) if seconds is not None else None


def validate_chain(connection: Connection, manifest: ApprovedManifest, run: BatchRun) -> str:
    head = run.anchor_sha
    previous = head
    allowed = {t.input.snapshot.issue_id for t in approved_plan(connection, manifest).ordered_tasks}
    if not (set(run.completed) | {f.issue_id for f in run.failures}) <= allowed:
        raise AuthorizationDenied("unapproved completed issue")
    for index, (identifier, operation) in enumerate(
        zip(run.completed, run.operations, strict=True)
    ):
        payload = connection.scalar(
            select(integrations.c.payload).where(integrations.c.operation_id == operation)
        )
        if payload is None:
            raise BatchRejected("missing trusted integration receipt")
        record = IntegrationRecord.model_validate(payload)
        pin = record.plan.policy_pin
        proof = (
            DispatchBaseProof(
                batch_id=manifest.batch_id,
                manifest_revision=manifest.revision,
                manifest_hash=manifest.digest,
                issue_id=identifier,
                branch=run.branch,
                anchor_sha=run.anchor_sha,
                head_sha=head,
                operations=run.operations[:index],
            )
            if index
            else None
        )
        if (
            record.phase != "done"
            or record.plan.kind != "issue"
            or pin != pin_batch(manifest, load_policy(), proof)
            or record.merge is None
            or record.cleanup is None
            or not all(
                (
                    record.cleanup.remote_absent,
                    record.cleanup.local_absent,
                    record.cleanup.tracking_absent,
                    record.cleanup.target_preserved,
                )
            )
            or (pin.batch_id, pin.manifest_revision, pin.manifest_hash)
            != (manifest.batch_id, manifest.revision, manifest.digest)
            or record.plan.issue_id != identifier
            or record.plan.target != run.branch
            or record.plan.base != head
            or record.merge.merge_parent != head
            or record.merge.head_tree != record.merge.merge_tree
            or not record.merge.target_contains_merge
        ):
            raise AuthorizationDenied("invalid completed batch integration chain")
        previous, head = head, record.merge.merge_sha
    if head != run.head_sha or (
        run.operations
        and (
            run.head_ci is None
            or run.head_ci.head_sha != head
            or run.head_ci.base_sha != previous
            or set(run.head_ci.checks) != REQUIRED_JOBS
            or not run.head_ci.checks
            or any(v != "success" for v in run.head_ci.checks.values())
        )
    ):
        raise AuthorizationDenied("unvalidated batch head")
    return head
