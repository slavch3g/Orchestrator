"""Transactional issue projection/journal. Trusted internal control writes only."""

from uuid import UUID, uuid4

from sqlalchemy import Connection, Engine, insert, select, update

from orchestrator.application.authorization import dispatch_base, evaluate_authorization
from orchestrator.domain.authorization import ApprovedManifest
from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.jobs import (
    AttemptRecord,
    IdempotencyConflict,
    JobRecord,
    has_exact_terminal_stop,
)
from orchestrator.domain.lifecycle import Lifecycle, LifecycleRejected, PreparationIntent
from orchestrator.domain.policy import TaskPacket
from orchestrator.domain.scheduler import SchedulerEvent, is_quota_pause
from orchestrator.integrations.git_batch import GitBatchStartup
from orchestrator.persistence.authorization import role_attempt_available, task_attempt_counts
from orchestrator.persistence.authorization_tables import authorized_attempts, batches, manifests
from orchestrator.persistence.batch_authority import current_manifest, run_base
from orchestrator.persistence.lifecycle_tables import (
    lifecycle_events,
    lifecycles,
    preparation_events,
    preparation_intents,
)
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.scheduler_tables import scheduler_events
from orchestrator.persistence.transactions import database_now, queue_transaction


class PostgresLifecycleStore:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def correction_limit(self, state: Lifecycle) -> int:
        with queue_transaction(self.engine) as c:
            return self._correction_limit(c, state)

    def attempt_available(self, packet: TaskPacket, role: str) -> bool | None:
        with queue_transaction(self.engine) as c:
            return self._attempt_available(c, packet, role)

    @staticmethod
    def _attempt_available(c: Connection, packet: TaskPacket, role: str) -> bool | None:
        pin = packet.attempt.policy_pin
        manifest = current_manifest(c, pin.batch_id)
        if manifest is None or (manifest.revision, manifest.digest) != (
            pin.manifest_revision,
            pin.manifest_hash,
        ):
            return None
        return role_attempt_available(c, manifest, packet.task_data.issue_id, role)

    @staticmethod
    def _correction_limit(c: Connection, state: Lifecycle) -> int:
        packet = state.session.packet
        pin = packet.attempt.policy_pin
        row = c.execute(
            select(manifests.c.payload, manifests.c.revoked_at, batches.c.current_revision)
            .join(batches, batches.c.batch_id == manifests.c.batch_id)
            .where(
                manifests.c.batch_id == pin.batch_id,
                manifests.c.revision == pin.manifest_revision,
                manifests.c.manifest_hash == pin.manifest_hash,
            )
        ).one_or_none()
        if row is None:
            raise LifecycleRejected("correction_approval_missing")
        payload, revoked_at, revision = row
        manifest = ApprovedManifest.model_validate(payload)
        if manifest.digest != pin.manifest_hash:
            raise LifecycleRejected("correction_approval_changed")
        if (
            revoked_at is not None
            or revision != pin.manifest_revision
            or not (manifest.not_before <= database_now(c) < manifest.expires_at)
        ):
            return 0
        issue_id = packet.task_data.issue_id
        used = task_attempt_counts(c, manifest, issue_id)
        allowances = {
            task.role: task.max_attempts for task in manifest.tasks if task.issue_id == issue_id
        }
        dev_limit = allowances.get("DEV", 0)
        if any(used.get(role, 0) >= limit for role, limit in allowances.items()) or (
            manifest.pilot_attempt_limit is not None
            and sum(used.values()) >= manifest.pilot_attempt_limit
        ):
            return 0
        return min(3, dev_limit - 1, (manifest.pilot_attempt_limit or 4) - 1)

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
    def _authority(
        c: Connection, value: Lifecycle, *, active: bool, reducing: bool = False
    ) -> AttemptRecord:
        return PostgresLifecycleStore._binding(c, value.session, active=active, reducing=reducing)

    @staticmethod
    def _binding(
        c: Connection,
        session: object,
        *,
        active: bool,
        reducing: bool = False,
        preparing: bool = False,
    ) -> AttemptRecord:
        from orchestrator.domain.handoffs import SessionRecord

        assert isinstance(session, (SessionRecord, PreparationIntent))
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
        if row is None or (
            not reducing and (current != pin.manifest_revision or row["revoked_at"] is not None)
        ):
            raise LifecycleRejected("authority_missing_revoked_or_superseded")
        manifest = ApprovedManifest.model_validate(row["payload"])
        proof = (
            run_base(c, manifest, packet.task_data.issue_id)
            if not reducing
            else packet.attempt.policy_pin.integration_base
        )
        if (
            manifest.digest != pin.manifest_hash
            or row["manifest_hash"] != manifest.digest
            or manifest.policy_revision != f"{pin.policy_revision}@{pin.policy_hash}"
            or dispatch_base(manifest, proof, packet.task_data.issue_id) != packet.base_sha
            or proof != packet.attempt.policy_pin.integration_base
            or (not reducing and not manifest.not_before <= now < manifest.expires_at)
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
                or attempt.state != ("leased" if preparing else "running")
                or (
                    attempt.execution_ref is not None
                    if preparing
                    else attempt.execution_ref != "codex/" + str(attempt.attempt_id)
                )
                or not c.scalar(
                    select(authorized_attempts.c.attempt_id).where(
                        authorized_attempts.c.attempt_id == attempt.attempt_id
                    )
                )
            ):
                raise LifecycleRejected("active_fenced_authorized_runner_required")
            evaluate_authorization(manifest, job, attempt, now, integration_base=proof)
        return attempt

    @staticmethod
    def _preparation(c: Connection, attempt_id: UUID) -> PreparationIntent:
        row = (
            c.execute(
                select(preparation_intents)
                .where(preparation_intents.c.attempt_id == attempt_id)
                .with_for_update()
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise LifecycleRejected("durable_preparation_required")
        return PreparationIntent.model_validate({**row["payload"], "phase": row["phase"]})

    def get_preparation(self, attempt_id: UUID) -> PreparationIntent:
        with queue_transaction(self.engine) as c:
            return self._preparation(c, attempt_id)

    @staticmethod
    def _phase(c: Connection, attempt_id: UUID, phase: str) -> None:
        old = PostgresLifecycleStore._preparation(c, attempt_id)
        if old.phase == phase:
            return
        c.execute(
            update(preparation_intents)
            .where(preparation_intents.c.attempt_id == attempt_id)
            .values(phase=phase)
        )
        c.execute(
            insert(preparation_events).values(event_id=uuid4(), attempt_id=attempt_id, phase=phase)
        )

    @staticmethod
    def _require_retryable_preparation(
        c: Connection, previous: PreparationIntent, intent: PreparationIntent
    ) -> None:
        if (
            previous.phase != "resolved"
            or previous.lifecycle_id != intent.lifecycle_id
            or previous.packet.attempt.policy_pin != intent.packet.attempt.policy_pin
            or previous.packet.task_data != intent.packet.task_data
            or previous.packet.base_sha != intent.packet.base_sha
            or previous.packet.attempt.role != intent.packet.attempt.role
        ):
            raise LifecycleRejected("previous_preparation_not_retryable")
        stopped = PostgresLifecycleStore._binding(c, previous, active=False)
        PostgresLifecycleStore._stopped(stopped)
        raw = c.scalar(
            select(scheduler_events.c.payload).where(
                scheduler_events.c.attempt_id == stopped.attempt_id,
                scheduler_events.c.operation == "dispatch",
            )
        )
        if raw is None or stopped.execution_ref is not None:
            raise LifecycleRejected("previous_startup_outcome_not_a_quota_pause")
        observation = SchedulerEvent.model_validate(raw)
        if observation.identity != stopped.identity or not is_quota_pause(observation):
            raise LifecycleRejected("previous_startup_outcome_not_a_quota_pause")

    @staticmethod
    def _eligible(c: Connection, intent: PreparationIntent) -> None:
        pin = intent.packet.attempt.policy_pin
        data = c.scalar(
            select(lifecycles.c.payload)
            .where(
                lifecycles.c.batch_id == pin.batch_id,
                lifecycles.c.issue_id == intent.packet.task_data.issue_id,
            )
            .with_for_update()
        )
        old = Lifecycle.model_validate(data) if data is not None else None
        if (old.version if old else 0) != intent.lifecycle_version or (
            old and old.lifecycle_id != intent.lifecycle_id
        ):
            raise LifecycleRejected("preparation_version_changed")
        prior = c.scalars(
            select(preparation_intents.c.attempt_id).where(
                preparation_intents.c.batch_id == pin.batch_id,
                preparation_intents.c.issue_id == intent.packet.task_data.issue_id,
                preparation_intents.c.lifecycle_version == intent.lifecycle_version,
                preparation_intents.c.attempt_id != intent.lease_identity.attempt_id,
            )
        ).all()
        for attempt_id in prior:
            PostgresLifecycleStore._require_retryable_preparation(
                c, PostgresLifecycleStore._preparation(c, attempt_id), intent
            )
        if old is None:
            if intent.packet.attempt.role != "DEV" or intent.packet.attempt.correction_round != 0:
                raise LifecycleRejected("initial_preparation_not_eligible")
        else:
            if (
                old.phase != ("CORRECTION" if intent.packet.attempt.role == "DEV" else "READY_REV")
                or old.corrections != intent.packet.attempt.correction_round
                or old.session.packet.attempt.policy_pin != pin
                or old.session.packet.task_data != intent.packet.task_data
                or old.session.packet.base_sha != intent.packet.base_sha
            ):
                raise LifecycleRejected("preparation_scope_round_or_phase_changed")
            if intent.packet.attempt.role == "REV":
                target = intent.packet.attempt.review_target
                if (
                    target is None
                    or target.head_sha != old.candidate_sha
                    or target.base_sha != old.session.packet.base_sha
                    or target.implementation_attempt_id != old.session.lease_identity.attempt_id
                ):
                    raise LifecycleRejected("prepared_review_target_changed")

    def prepare(self, intent: PreparationIntent) -> None:
        intent = PreparationIntent.model_validate(intent.model_dump())
        if intent.phase != "prepared" or intent.deadline != intent.packet.attempt.deadline:
            raise LifecycleRejected("immutable_original_preparation_required")
        with queue_transaction(self.engine) as c:
            c.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            ).one()
            self._eligible(c, intent)
            self._binding(c, intent, active=True, preparing=True)
            pin = intent.packet.attempt.policy_pin
            c.execute(
                insert(preparation_intents).values(
                    attempt_id=intent.lease_identity.attempt_id,
                    lifecycle_id=intent.lifecycle_id,
                    batch_id=pin.batch_id,
                    issue_id=intent.packet.task_data.issue_id,
                    lifecycle_version=intent.lifecycle_version,
                    phase="prepared",
                    payload=intent.model_dump(mode="json"),
                )
            )
            c.execute(
                insert(preparation_events).values(
                    event_id=uuid4(), attempt_id=intent.lease_identity.attempt_id, phase="prepared"
                )
            )
            self._binding(c, intent, active=True, preparing=True)

    @staticmethod
    def _require_startup(intent: PreparationIntent, startup: GitBatchStartup | None) -> None:
        packet = intent.packet
        if packet.task_data.mode != "autonomous":
            if startup is not None:
                raise LifecycleRejected("unexpected_batch_target_guard")
            return
        if type(startup) is not GitBatchStartup:
            raise LifecycleRejected("batch_target_guard_required_at_dispatch")
        try:
            startup.verify(
                packet.attempt.policy_pin.batch_id,
                packet.base_sha,
                intent.lease_identity.attempt_id,
            )
            startup.require_reservation()
        except BatchRejected as exc:
            raise LifecycleRejected(str(exc)) from exc

    def consume_preparation(
        self, intent: PreparationIntent, *, startup: GitBatchStartup | None = None
    ) -> None:
        with queue_transaction(self.engine) as c:
            c.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            ).one()
            self._eligible(c, intent)
            saved = self._preparation(c, intent.lease_identity.attempt_id)
            if saved != intent or saved.phase != "prepared":
                raise LifecycleRejected("preparation_already_consumed_or_changed")
            self._binding(c, intent, active=True, preparing=True)
            self._phase(c, intent.lease_identity.attempt_id, "dispatching")
            self._binding(c, intent, active=True, preparing=True)
            self._require_startup(intent, startup)

    def quarantine_preparation(self, attempt_id: UUID) -> None:
        with queue_transaction(self.engine) as c:
            c.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            ).one()
            intent = self._preparation(c, attempt_id)
            if intent.phase != "resolved":
                self._phase(c, attempt_id, "reconciling")

    def validate_dispatch(self, intent: PreparationIntent) -> None:
        with queue_transaction(self.engine) as c:
            c.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            ).one()
            self._eligible(c, intent)
            saved = self._preparation(c, intent.lease_identity.attempt_id)
            if saved != intent or saved.phase != "dispatching":
                raise LifecycleRejected("dispatch_preparation_invalidated")
            state = c.scalar(
                select(attempts.c.state).where(
                    attempts.c.attempt_id == intent.lease_identity.attempt_id
                )
            )
            self._binding(c, saved, active=True, preparing=state == "leased")

    def resolve_preparation(self, attempt_id: UUID) -> None:
        with queue_transaction(self.engine) as c:
            c.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            ).one()
            intent = self._preparation(c, attempt_id)
            self._stopped(self._binding(c, intent, active=False, reducing=True))
            self._phase(c, attempt_id, "resolved")

    @staticmethod
    def _stopped(attempt: AttemptRecord, outcome: str | None = None) -> None:
        if not has_exact_terminal_stop(attempt) or (
            outcome is not None and attempt.state != outcome
        ):
            raise LifecycleRejected("exact_attempt_stop_not_reconciled")

    def save(
        self,
        value: Lifecycle,
        expected_version: int,
        event_id: UUID,
        command_hash: str,
        *,
        startup: GitBatchStartup | None = None,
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
            reducing = value.phase == "FAILED" and old is not None
            interrupted_success = value.interrupted_success_verification_id
            if interrupted_success is not None and (
                not reducing or old is None or not old.has_positive_receipt
            ):
                raise LifecycleRejected("matching_positive_receipt_required")
            if (
                reducing
                and old is not None
                and (
                    value.session != old.session
                    or value.used_attempts != old.used_attempts
                    or value.corrections != old.corrections
                    or value.ci is not None
                    or value.rev_record_id is not None
                    or value.candidate_sha != old.candidate_sha
                    or value.dev_record_id != old.dev_record_id
                    or value.dev_digest != old.dev_digest
                )
            ):
                raise LifecycleRejected("invalidation_must_only_reduce_permission")
            if value.phase in {"DEV", "REV"}:
                intent = self._preparation(c, value.session.lease_identity.attempt_id)
                if (
                    intent.phase != "dispatching"
                    or intent.lifecycle_id != value.lifecycle_id
                    or intent.lifecycle_version != expected_version
                    or intent.packet != value.session.packet
                    or intent.worktree != value.session.worktree
                    or intent.request_hash != value.session.request_hash
                ):
                    raise LifecycleRejected("exact_consumed_preparation_required")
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
                    "DEV": {"RECONCILING", "FAILED"},
                    "REV": {"RECONCILING", "FAILED"},
                    "RECONCILING": {"CI", "CORRECTION", "VALIDATED", "FAILED"},
                    "CI": {"READY_REV", "CORRECTION", "FAILED"},
                    "READY_REV": {"REV", "FAILED"},
                    "CORRECTION": {"DEV", "FAILED"},
                    "VALIDATED": {"FAILED"},
                    "FAILED": set(),
                }
                if value.phase not in routes[old.phase]:
                    raise LifecycleRejected("invalid_lifecycle_transition")
                if value.phase == "READY_REV" and not self._attempt_available(
                    c, old.session.packet, "REV"
                ):
                    raise LifecycleRejected("independent_review_allowance_exhausted")
                if value.phase == "CORRECTION" and old.corrections >= self._correction_limit(
                    c, old
                ):
                    raise LifecycleRejected("approved_correction_allowance_exhausted")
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
                    stopped = self._authority(c, old, active=False, reducing=reducing)
                    self._stopped(stopped, None if reducing else old.pending_outcome)
                    if reducing and old.has_positive_receipt:
                        if interrupted_success is None:
                            if (
                                stopped.state != "succeeded"
                                or stopped.reported_outcome != "succeeded"
                            ):
                                raise LifecycleRejected(
                                    "positive_receipt_stop_requires_exact_disposition"
                                )
                        elif (
                            stopped.state != "interrupted"
                            or stopped.reported_outcome is not None
                            or stopped.verification_id != interrupted_success
                        ):
                            raise LifecycleRejected("positive_receipt_interruption_proof_mismatch")
                elif value.phase in {"DEV", "REV"}:
                    self._stopped(self._authority(c, old, active=False, reducing=reducing))
                elif old.phase in {"CI", "READY_REV", "VALIDATED"}:
                    self._stopped(self._authority(c, old, active=False, reducing=reducing))
                elif reducing:
                    self._stopped(self._authority(c, old, active=False, reducing=True))
            # RECONCILING can also be recorded after a lease expires or authority
            # is revoked: this is retention, not successful progression.
            if value.phase == "RECONCILING":
                if old is None or old.session != value.session:
                    raise LifecycleRejected("reconciliation_session_changed")
            else:
                self._authority(c, value, active=active, reducing=reducing)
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
                self._authority(c, value, active=active, reducing=reducing)
            if value.phase in {"DEV", "REV"}:
                self._phase(c, value.session.lease_identity.attempt_id, "registered")
            elif value.phase == "RECONCILING":
                self._phase(c, value.session.lease_identity.attempt_id, "reconciling")
            elif old is not None and old.phase == "RECONCILING":
                self._phase(c, old.session.lease_identity.attempt_id, "resolved")
            if reducing:
                # Same transaction/slot lock as the version change. Keep exact
                # attempt tracking and the reservation; revoke unused permission.
                pending = c.scalars(
                    select(preparation_intents.c.attempt_id).where(
                        preparation_intents.c.lifecycle_id == value.lifecycle_id,
                        preparation_intents.c.phase.in_({"prepared", "dispatching"}),
                    )
                ).all()
                for attempt_id in pending:
                    self._phase(c, attempt_id, "reconciling")
            if value.phase in {"DEV", "REV"}:
                self._require_startup(intent, startup)
            return value
