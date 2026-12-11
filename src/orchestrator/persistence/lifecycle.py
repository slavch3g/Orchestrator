"""Transactional issue projection/journal. Trusted internal control writes only."""

from uuid import UUID

from sqlalchemy import Connection, Engine, insert, select, update

from orchestrator.application.authorization import evaluate_authorization
from orchestrator.domain.authorization import ApprovedManifest
from orchestrator.domain.jobs import AttemptRecord, IdempotencyConflict, JobRecord
from orchestrator.domain.lifecycle import Lifecycle, LifecycleRejected
from orchestrator.persistence.authorization_tables import authorized_attempts, batches, manifests
from orchestrator.persistence.lifecycle_tables import lifecycle_events, lifecycles
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.transactions import database_now, queue_transaction


class PostgresLifecycleStore:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def get(self, lifecycle_id: UUID) -> Lifecycle:
        with queue_transaction(self.engine) as c:
            value = c.scalar(
                select(lifecycles.c.payload).where(lifecycles.c.lifecycle_id == lifecycle_id)
            )
            if value is None:
                raise LifecycleRejected("lifecycle_missing")
            return Lifecycle.model_validate(value)

    def find(self, batch_id: UUID, issue_id: str) -> Lifecycle | None:
        with queue_transaction(self.engine) as c:
            value = c.scalar(
                select(lifecycles.c.payload).where(
                    lifecycles.c.batch_id == batch_id, lifecycles.c.issue_id == issue_id
                )
            )
            return Lifecycle.model_validate(value) if value is not None else None

    @staticmethod
    def _authority(c: Connection, value: Lifecycle, *, active: bool) -> AttemptRecord:
        session = value.session
        packet = session.packet
        if (
            packet.attempt.attempt_id != session.lease_identity.attempt_id
            or session.worktree.attempt_id != packet.attempt.attempt_id
            or session.worktree.session_id != packet.attempt.session_id
            or session.worktree.packet_hash != packet.digest
            or session.worktree.authorized_base_sha != packet.base_sha
        ):
            raise LifecycleRejected("session_packet_ownership_mismatch")
        pin = packet.attempt.policy_pin
        current = c.scalar(
            select(batches.c.current_revision)
            .where(batches.c.batch_id == pin.batch_id)
            .with_for_update()
        )
        row = (
            c.execute(
                select(manifests)
                .where(
                    manifests.c.batch_id == pin.batch_id,
                    manifests.c.revision == pin.manifest_revision,
                )
                .with_for_update()
            )
            .mappings()
            .one_or_none()
        )
        now = database_now(c)
        if current != pin.manifest_revision or row is None or row["revoked_at"] is not None:
            raise LifecycleRejected("authority_missing_revoked_or_superseded")
        manifest = ApprovedManifest.model_validate(row["payload"])
        if (
            manifest.digest != pin.manifest_hash
            or row["manifest_hash"] != manifest.digest
            or manifest.policy_revision != f"{pin.policy_revision}@{pin.policy_hash}"
            or manifest.base_sha != packet.base_sha
            or not manifest.not_before <= now < manifest.expires_at
        ):
            raise LifecycleRejected("authority_pin_base_or_expiry")
        task = packet.task_data
        if task.mode == "autonomous" and (
            task.topology != "flat" or task.risk != "low" or task.child_issue_ids
        ):
            raise LifecycleRejected("unsupported_autonomous_task")
        data = (
            c.execute(
                select(attempts).where(attempts.c.attempt_id == session.lease_identity.attempt_id)
            )
            .mappings()
            .one_or_none()
        )
        if data is None:
            raise LifecycleRejected("attempt_missing")
        attempt = AttemptRecord.model_validate(data)
        job = JobRecord.model_validate(
            c.execute(select(jobs).where(jobs.c.job_id == attempt.job_id)).mappings().one()
        )
        if (
            attempt.identity != session.lease_identity
            or job.issue_id != task.issue_id
            or job.batch_id != pin.batch_id
            or job.manifest_hash != pin.manifest_hash
            or job.scope_hash != task.digest
            or job.base_sha != packet.base_sha
            or attempt.role != packet.attempt.role
            or attempt.deadline != packet.attempt.deadline
        ):
            raise LifecycleRejected("attempt_packet_binding")
        if active:
            slot = (
                c.execute(select(execution_slot).where(execution_slot.c.slot_id == 1))
                .mappings()
                .one()
            )
            if (
                slot["active_attempt_id"] != attempt.attempt_id
                or slot["fencing_token"] != attempt.fencing_token
                or attempt.state != "running"
                or attempt.execution_ref != "codex/" + str(attempt.attempt_id)
                or not c.scalar(
                    select(authorized_attempts.c.attempt_id).where(
                        authorized_attempts.c.attempt_id == attempt.attempt_id
                    )
                )
            ):
                raise LifecycleRejected("active_fenced_authorized_runner_required")
            evaluate_authorization(manifest, job, attempt, now)
        return attempt

    @staticmethod
    def _stopped(attempt: AttemptRecord, outcome: str | None = None) -> None:
        proof = attempt.stop_verification
        if (
            attempt.state not in {"succeeded", "failed", "timed_out", "interrupted", "cancelled"}
            or attempt.verification_id is None
            or proof is None
            or proof.identity != attempt.identity
            or proof.verification_id != attempt.verification_id
            or proof.execution_ref != attempt.execution_ref
            or proof.process_stopped is not True
            or proof.worktree_reconciled is not True
            or attempt.reconciled_retry is not False
            or (outcome is not None and attempt.state != outcome)
        ):
            raise LifecycleRejected("exact_attempt_stop_not_reconciled")

    def save(
        self, value: Lifecycle, expected_version: int, event_id: UUID, command_hash: str
    ) -> Lifecycle:
        value = Lifecycle.model_validate(value.model_dump())
        with queue_transaction(self.engine) as c:
            # Global order: execution slot -> issue -> authorization batch/manifest.
            # No provider/Git/verifier call or second DB transaction while these locks are held.
            c.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            ).one()
            old_data = c.scalar(
                select(lifecycles.c.payload)
                .where(lifecycles.c.lifecycle_id == value.lifecycle_id)
                .with_for_update()
            )
            old = Lifecycle.model_validate(old_data) if old_data is not None else None
            replay = (
                c.execute(select(lifecycle_events).where(lifecycle_events.c.event_id == event_id))
                .mappings()
                .one_or_none()
            )
            if replay is not None:
                if (
                    replay["lifecycle_id"] != value.lifecycle_id
                    or replay["command_hash"] != command_hash
                ):
                    raise IdempotencyConflict("lifecycle_event_reused")
                assert old is not None
                return old  # Current inspection state only, never dispatch authority.
            if (
                old.version if old else 0
            ) != expected_version or value.version != expected_version + 1:
                raise LifecycleRejected("lifecycle_version_conflict")
            active = value.phase in {"DEV", "REV", "RECONCILING"}
            if old is None:
                if value.phase != "DEV" or value.corrections != 0:
                    raise LifecycleRejected("initial_DEV_required")
            else:
                a, b = old.session.packet, value.session.packet
                if (
                    a.task_data != b.task_data
                    or a.base_sha != b.base_sha
                    or a.attempt.policy_pin != b.attempt.policy_pin
                ):
                    raise LifecycleRejected("lifecycle_scope_or_pin_changed")
                routes = {
                    "DEV": {"RECONCILING"},
                    "REV": {"RECONCILING"},
                    "RECONCILING": {"CI", "CORRECTION", "VALIDATED", "FAILED"},
                    "CI": {"READY_REV", "CORRECTION", "FAILED"},
                    "READY_REV": {"REV", "FAILED"},
                    "CORRECTION": {"DEV", "FAILED"},
                    "VALIDATED": {"FAILED"},
                    "FAILED": set(),
                }
                if value.phase not in routes[old.phase]:
                    raise LifecycleRejected("invalid_lifecycle_transition")
                if value.corrections not in {old.corrections, old.corrections + 1}:
                    raise LifecycleRejected("combined_correction_limit")
                if value.corrections != old.corrections + (1 if value.phase == "CORRECTION" else 0):
                    raise LifecycleRejected("correction_round_must_advance_exactly_once")
                expected_attempts = (
                    (*old.used_attempts, value.session.lease_identity.attempt_id)
                    if value.phase in {"DEV", "REV"}
                    else old.used_attempts
                )
                if value.used_attempts != expected_attempts:
                    raise LifecycleRejected("attempt_history_must_be_append_only")
                if old.phase == "RECONCILING":
                    # Completion after authority loss/expiry must remain blocked, but stop
                    # reconciliation itself belongs to the existing lease service.
                    active = False
                    self._stopped(self._authority(c, old, active=False), old.pending_outcome)
                elif value.phase in {"DEV", "REV"}:
                    self._stopped(self._authority(c, old, active=False))
                elif old.phase in {"CI", "READY_REV", "VALIDATED"}:
                    self._stopped(self._authority(c, old, active=False))
            # RECONCILING can also be recorded after a lease expires or authority
            # is revoked: this is retention, not successful progression.
            if value.phase == "RECONCILING":
                if old is None or old.session != value.session:
                    raise LifecycleRejected("reconciliation_session_changed")
            else:
                self._authority(c, value, active=active)
            pin = value.session.packet.attempt.policy_pin
            values = dict(
                version=value.version,
                corrections=value.corrections,
                payload=value.model_dump(mode="json"),
            )
            if old is None:
                c.execute(
                    insert(lifecycles).values(
                        lifecycle_id=value.lifecycle_id,
                        batch_id=pin.batch_id,
                        issue_id=value.session.packet.task_data.issue_id,
                        **values,
                    )
                )
            else:
                c.execute(
                    update(lifecycles)
                    .where(
                        lifecycles.c.lifecycle_id == value.lifecycle_id,
                        lifecycles.c.version == expected_version,
                    )
                    .values(**values)
                )
            c.execute(
                insert(lifecycle_events).values(
                    event_id=event_id,
                    lifecycle_id=value.lifecycle_id,
                    version=value.version,
                    command_hash=command_hash,
                    payload=value.model_dump(mode="json"),
                )
            )
            if value.phase != "RECONCILING":
                self._authority(c, value, active=active)  # Recheck expiry after journal writes.
            return value
