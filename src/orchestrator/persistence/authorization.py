"""Trusted internal approval store; never expose approval writes to agents.

Authentication/HTTP and dispatch integration are deliberately not implemented.
A queue reservation is not approval; check_attempt must precede any future action.
"""

from datetime import datetime
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Connection, Engine, func, select, update
from sqlalchemy.dialects.postgresql import insert

from orchestrator.application.authorization import evaluate_authorization, require_manifest_policy
from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDecision,
    AuthorizationDenied,
    AuthorizationUnavailable,
    ExceptionalApproval,
)
from orchestrator.domain.jobs import AttemptRecord, JobRecord, LeaseIdentity, QueueUnavailable
from orchestrator.persistence.authorization_tables import (
    authorized_attempts,
    batches,
    exceptional_approvals,
    manifests,
)
from orchestrator.persistence.batch_authority import reservation, run_base, selected_attempt_role
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.transactions import database_now, queue_transaction


def task_attempt_counts(
    connection: Connection, manifest: ApprovedManifest, issue_id: str
) -> dict[str, int]:
    rows = connection.execute(
        select(authorized_attempts.c.role, func.count())
        .where(
            authorized_attempts.c.batch_id == manifest.batch_id,
            authorized_attempts.c.revision == manifest.revision,
            authorized_attempts.c.issue_id == issue_id,
        )
        .group_by(authorized_attempts.c.role)
    )
    return {role: count for role, count in rows}


def role_attempt_available(
    connection: Connection, manifest: ApprovedManifest, issue_id: str, role: str
) -> bool:
    permission = next(
        (task for task in manifest.tasks if task.issue_id == issue_id and task.role == role), None
    )
    if permission is None or database_now(connection) >= permission.deadline:
        return False
    used = task_attempt_counts(connection, manifest, issue_id)
    return used.get(role, 0) < permission.max_attempts and (
        manifest.pilot_attempt_limit is None or sum(used.values()) < manifest.pilot_attempt_limit
    )


class PostgresAuthorizationStore:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def current_time(self) -> datetime:
        """Authoritative persisted time domain; unavailable never falls back to host."""
        try:
            with queue_transaction(self._engine) as connection:
                return database_now(connection)
        except QueueUnavailable:
            raise AuthorizationUnavailable("authorization_clock_unavailable") from None

    def approve_manifest(self, manifest: ApprovedManifest) -> str:
        # Provenance must come from an authenticated founder command in future
        # control integration. A Literal is data validation, not authentication.
        manifest = ApprovedManifest.model_validate(manifest)
        require_manifest_policy(manifest)
        try:
            with queue_transaction(self._engine) as c:
                c.execute(
                    insert(batches)
                    .values(batch_id=manifest.batch_id, current_revision=0)
                    .on_conflict_do_nothing()
                )
                current = c.execute(
                    select(batches.c.current_revision)
                    .where(batches.c.batch_id == manifest.batch_id)
                    .with_for_update()
                ).scalar_one()
                if manifest.revision != current + 1:
                    raise AuthorizationDenied("revision_must_advance_exactly_once")
                now = database_now(c)
                if manifest.approved_at > now or manifest.expires_at <= now:
                    raise AuthorizationDenied("invalid_approval_time")
                c.execute(
                    insert(manifests).values(
                        batch_id=manifest.batch_id,
                        revision=manifest.revision,
                        manifest_hash=manifest.digest,
                        approval_id=manifest.approval_id,
                        payload=manifest.model_dump(mode="json"),
                    )
                )
                c.execute(
                    update(batches)
                    .where(batches.c.batch_id == manifest.batch_id)
                    .values(current_revision=manifest.revision)
                )
            return manifest.digest
        except QueueUnavailable:
            raise AuthorizationUnavailable("approval_write_outcome_unknown") from None

    def approve_exception(self, approval: ExceptionalApproval) -> None:
        approval = ExceptionalApproval.model_validate(approval)
        try:
            with queue_transaction(self._engine) as c:
                current = c.execute(
                    select(batches.c.current_revision)
                    .where(batches.c.batch_id == approval.batch_id)
                    .with_for_update()
                ).scalar_one_or_none()
                m = (
                    c.execute(
                        select(manifests).where(
                            manifests.c.batch_id == approval.batch_id,
                            manifests.c.revision == approval.manifest_revision,
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                now = database_now(c)
                if (
                    current != approval.manifest_revision
                    or m is None
                    or m["revoked_at"] is not None
                    or m["manifest_hash"] != approval.manifest_hash
                    or approval.approved_at > now
                    or approval.expires_at <= now
                ):
                    raise AuthorizationDenied("exceptional_approval_not_current")
                c.execute(
                    insert(exceptional_approvals).values(
                        approval_id=approval.approval_id,
                        attempt_id=approval.attempt_id,
                        batch_id=approval.batch_id,
                        revision=approval.manifest_revision,
                        payload=approval.model_dump(mode="json"),
                    )
                )
        except QueueUnavailable:
            raise AuthorizationUnavailable("approval_write_outcome_unknown") from None

    def revoke(self, approval_id: UUID) -> None:
        if not isinstance(approval_id, UUID):
            raise AuthorizationDenied("invalid_approval_id")
        try:
            with queue_transaction(self._engine) as c:
                # Monotonic revocation, never a restore; unknown IDs are denied.
                found = False
                for table in (manifests, exceptional_approvals):
                    row = c.execute(
                        select(table.c.approval_id)
                        .where(table.c.approval_id == approval_id)
                        .with_for_update()
                    ).first()
                    if row is not None:
                        c.execute(
                            update(table)
                            .where(table.c.approval_id == approval_id, table.c.revoked_at.is_(None))
                            .values(revoked_at=database_now(c))
                        )
                        found = True
                if not found:
                    raise AuthorizationDenied("approval_not_found")
        except QueueUnavailable:
            raise AuthorizationUnavailable("revocation_outcome_unknown") from None

    def check_attempt(self, identity: LeaseIdentity) -> AuthorizationDecision:
        try:
            identity = LeaseIdentity.model_validate(identity.model_dump())
            with queue_transaction(self._engine) as c:
                # Same first lock as queue/leases; never release the reservation.
                slot = (
                    c.execute(
                        select(execution_slot)
                        .where(execution_slot.c.slot_id == 1)
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                if slot is None or slot["active_attempt_id"] != identity.attempt_id:
                    raise AuthorizationDenied("not_active_attempt")
                row = (
                    c.execute(select(attempts).where(attempts.c.attempt_id == identity.attempt_id))
                    .mappings()
                    .one_or_none()
                )
                if row is None:
                    raise AuthorizationDenied("attempt_not_found")
                attempt = AttemptRecord.model_validate(row)
                if attempt.identity != identity or slot["fencing_token"] != identity.fencing_token:
                    raise AuthorizationDenied("stale_owner")
                job = JobRecord.model_validate(
                    c.execute(select(jobs).where(jobs.c.job_id == attempt.job_id)).mappings().one()
                )
                current = c.execute(
                    select(batches.c.current_revision)
                    .where(batches.c.batch_id == job.batch_id)
                    .with_for_update()
                ).scalar_one_or_none()
                if current != job.manifest_revision:
                    raise AuthorizationDenied("missing_or_superseded_manifest")
                m = (
                    c.execute(
                        select(manifests)
                        .where(
                            manifests.c.batch_id == job.batch_id, manifests.c.revision == current
                        )
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                if m is None or m["revoked_at"] is not None:
                    raise AuthorizationDenied("missing_or_revoked_manifest")
                manifest = ApprovedManifest.model_validate(m["payload"])
                if manifest.digest != m["manifest_hash"]:
                    raise AuthorizationDenied("manifest_integrity")
                e = (
                    c.execute(
                        select(exceptional_approvals)
                        .where(exceptional_approvals.c.attempt_id == identity.attempt_id)
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                if e is not None and e["revoked_at"] is not None:
                    raise AuthorizationDenied("revoked_exceptional_approval")
                exceptional = ExceptionalApproval.model_validate(e["payload"]) if e else None
                if (
                    exceptional is not None
                    and e is not None
                    and (
                        exceptional.approval_id != e["approval_id"]
                        or exceptional.attempt_id != e["attempt_id"]
                        or exceptional.batch_id != e["batch_id"]
                        or exceptional.manifest_revision != e["revision"]
                    )
                ):
                    raise AuthorizationDenied("exceptional_record_integrity")
                decision = evaluate_authorization(
                    manifest,
                    job,
                    attempt,
                    database_now(c),
                    exceptional,
                    integration_base=run_base(c, manifest, job.issue_id),
                )
                # Count distinct authorized attempts across ALL jobs for this
                # task/role/revision. Re-enqueueing cannot reset retry allowance.
                existing = (
                    c.execute(
                        select(authorized_attempts).where(
                            authorized_attempts.c.attempt_id == attempt.attempt_id
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                if existing is None:
                    if manifest.planning_hash is not None and job.role != selected_attempt_role(
                        c, job.batch_id, job.issue_id
                    ):
                        raise AuthorizationDenied("role_not_eligible_for_selected_lifecycle")
                    used = task_attempt_counts(c, manifest, job.issue_id)
                    permission = next(
                        t
                        for t in manifest.tasks
                        if (t.issue_id, t.role) == (job.issue_id, job.role)
                    )
                    if used.get(job.role, 0) >= permission.max_attempts or (
                        manifest.pilot_attempt_limit is not None
                        and sum(used.values()) >= manifest.pilot_attempt_limit
                    ):
                        raise AuthorizationDenied("task_attempt_allowance_exhausted")
                    c.execute(
                        insert(authorized_attempts).values(
                            attempt_id=attempt.attempt_id,
                            batch_id=job.batch_id,
                            revision=job.manifest_revision,
                            issue_id=job.issue_id,
                            role=job.role,
                            authorized_at=decision.evaluated_at,
                        )
                    )
                elif (
                    existing["batch_id"],
                    existing["revision"],
                    existing["issue_id"],
                    existing["role"],
                ) != (job.batch_id, job.manifest_revision, job.issue_id, job.role):
                    raise AuthorizationDenied("attempt_allowance_binding")
                # Ledger work may wait. Recheck authoritative time immediately
                # before commit; a late decision rolls the allowance back.
                decision = evaluate_authorization(
                    manifest,
                    job,
                    attempt,
                    database_now(c),
                    exceptional,
                    integration_base=run_base(c, manifest, job.issue_id),
                )
                reserved, allowance = reservation(c, job.batch_id, identity.attempt_id)
                if manifest.planning_hash is not None and reserved is None:
                    reserved = False
                decision = decision.model_copy(
                    update={
                        "batch_reserved": reserved,
                        "batch_time_allowance": allowance,
                    }
                )
            # Commit ACK loss raises unavailable, never returns authority.
            return decision
        except QueueUnavailable:
            raise AuthorizationUnavailable("authorization_data_unavailable") from None
        except (ValidationError, TypeError, ValueError, AttributeError):
            raise AuthorizationDenied("invalid_authorization_data") from None
