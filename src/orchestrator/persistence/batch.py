"""Atomic batch selection, time reservations and guarded completion."""

from contextlib import ExitStack
from uuid import UUID, uuid4

from sqlalchemy import Connection, Engine, insert, select, text, update

from orchestrator.application.github import REQUIRED_JOBS
from orchestrator.application.policy_packets import pin_batch
from orchestrator.domain.authorization import ApprovedManifest
from orchestrator.domain.batch import (
    BatchFailure,
    BatchNotFound,
    BatchRejected,
    BatchRun,
    BatchTargetGuard,
)
from orchestrator.domain.intake import ManifestReference
from orchestrator.domain.integration_completion import IntegrationRecord
from orchestrator.domain.jobs import CheckpointSpec, JobRecord, JobSpec, QueueUnavailable
from orchestrator.domain.lifecycle import CIEvidence, Lifecycle, PreparationIntent
from orchestrator.domain.supervisor import SupervisorPlan
from orchestrator.integrations.git_batch import GitBatchStartup
from orchestrator.persistence.authorization import task_attempt_counts
from orchestrator.persistence.batch_authority import (
    approved_plan,
    current_manifest,
    run_base,
    validate_chain,
)
from orchestrator.persistence.batch_tables import batch_attempts, batch_events, batch_runs
from orchestrator.persistence.completion_tables import integrations
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.lifecycle_tables import lifecycles
from orchestrator.persistence.queue_tables import execution_slot, jobs
from orchestrator.persistence.transactions import database_now, queue_transaction
from orchestrator.policies import load_policy


class PostgresBatchStore:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    @staticmethod
    def _lock_control(c: Connection, batch_id: UUID) -> None:
        # Same aggregate lock as existing control metadata writes, before
        # authority/selection rows.
        c.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": batch_id.int % (2**63)})

    @staticmethod
    def _authority(c: Connection, batch_id: UUID) -> tuple[ApprovedManifest, SupervisorPlan]:
        manifest = current_manifest(c, batch_id)
        if manifest is None:
            raise BatchRejected("current unrevoked unexpired authority required")
        return manifest, approved_plan(c, manifest)

    @staticmethod
    def _get(c: Connection, batch_id: UUID) -> BatchRun:
        raw = c.scalar(
            select(batch_runs.c.payload).where(batch_runs.c.batch_id == batch_id).with_for_update()
        )
        if raw is None:
            raise BatchNotFound("unknown batch")
        return BatchRun.model_validate(raw)

    @staticmethod
    def _bound(run: BatchRun, manifest: ApprovedManifest, version: int) -> None:
        if (
            run.version != version
            or run.reference.batch_id != manifest.batch_id
            or run.reference.revision != manifest.revision
            or run.reference.sha256 != manifest.digest
            or run.anchor_sha != manifest.base_sha
            or run.total_seconds != manifest.total_time_budget_seconds
        ):
            raise BatchRejected("stale batch version or approval revision")

    @staticmethod
    def _save(c: Connection, old: BatchRun | None, value: BatchRun, event_id: UUID) -> BatchRun:
        if c.scalar(select(batch_events.c.event_id).where(batch_events.c.event_id == event_id)):
            raise BatchRejected("event already consumed; inspect durable state")
        value = BatchRun.model_validate(value.model_dump())
        if old is not None and value.failures[: len(old.failures)] != old.failures:
            raise BatchRejected("failed task evidence is append-only")
        if old is None:
            c.execute(
                insert(batch_runs).values(
                    batch_id=value.reference.batch_id,
                    branch=value.branch,
                    version=value.version,
                    payload=value.model_dump(mode="json"),
                )
            )
        else:
            c.execute(
                update(batch_runs)
                .where(
                    batch_runs.c.batch_id == value.reference.batch_id,
                    batch_runs.c.version == old.version,
                )
                .values(version=value.version, payload=value.model_dump(mode="json"))
            )
        c.execute(
            insert(batch_events).values(
                event_id=event_id,
                batch_id=value.reference.batch_id,
                version=value.version,
                payload=value.model_dump(mode="json"),
            )
        )
        return value

    def context(self, batch_id: UUID) -> tuple[ApprovedManifest, SupervisorPlan, BatchRun]:
        with queue_transaction(self.engine) as c:
            m, plan = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, m, run.version)
            validate_chain(c, m, run)
            return m, plan, run

    def events_after(self, batch_id: UUID, version: int) -> tuple[BatchRun, ...]:
        """Read a bounded page of ordered observations between authorized events."""
        if type(version) is not int or version < 0:
            raise BatchRejected("nonnegative batch event version required")
        with queue_transaction(self.engine) as c:
            manifest, _ = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, manifest, run.version)
            rows = c.scalars(
                select(batch_events.c.payload)
                .where(batch_events.c.batch_id == batch_id, batch_events.c.version > version)
                .order_by(batch_events.c.version)
                .limit(100)
            )
            return tuple(BatchRun.model_validate(payload) for payload in rows)

    def get(self, batch_id: UUID) -> BatchRun:
        with queue_transaction(self.engine) as c:
            return self._get(c, batch_id)  # Inspection is not execution permission.

    def integration(self, operation: UUID) -> IntegrationRecord:
        with queue_transaction(self.engine) as c:
            raw = c.scalar(
                select(integrations.c.payload).where(integrations.c.operation_id == operation)
            )
            if raw is None:
                raise BatchRejected("unknown integration")
            return IntegrationRecord.model_validate(raw)

    def create(self, batch_id: UUID) -> BatchRun:
        with queue_transaction(self.engine) as c:
            self._lock_control(c, batch_id)  # Creation commits before branch creation.
            m, _ = self._authority(c, batch_id)
            raw = c.scalar(select(batch_runs.c.payload).where(batch_runs.c.batch_id == batch_id))
            if raw is not None:
                run = BatchRun.model_validate(raw)
                self._bound(run, m, run.version)
                return run
            assert m.total_time_budget_seconds is not None
            run = BatchRun(
                reference=ManifestReference(
                    batch_id=batch_id, revision=m.revision, sha256=m.digest
                ),
                version=1,
                branch=f"batch/{batch_id}",
                anchor_sha=m.base_sha,
                head_sha=m.base_sha,
                state="PREPARING",
                total_seconds=m.total_time_budget_seconds,
            )
            return self._save(c, None, run, uuid4())

    def ready(self, batch_id: UUID, version: int, observed_head: str) -> BatchRun:
        with queue_transaction(self.engine) as c:
            m, _ = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, m, version)
            if run.state != "PREPARING" or observed_head != run.anchor_sha:
                raise BatchRejected("exact created batch branch required")
            return self._save(
                c, run, run.model_copy(update={"version": version + 1, "state": "READY"}), uuid4()
            )

    def select(
        self, batch_id: UUID, version: int, eligible: tuple[str, ...], observed_head: str
    ) -> BatchRun:
        with queue_transaction(self.engine) as c:
            m, plan = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, m, version)
            if (
                run.state != "READY"
                or run.active_issue
                or run.sync_pending
                or observed_head != run.head_sha
            ):
                raise BatchRejected("batch not ready or branch/evidence changed")
            if run.reserved_seconds >= run.total_seconds:
                raise BatchRejected("aggregate budget exhausted")
            allowed = {t.input.snapshot.issue_id for t in plan.ordered_tasks}
            if not set(eligible) <= allowed:
                raise BatchRejected("unapproved issue cannot enter batch")
            failed = {failure.issue_id for failure in run.failures}
            chosen = next(
                (
                    t.input.snapshot.issue_id
                    for t in plan.ordered_tasks
                    if t.input.snapshot.issue_id in eligible
                    and t.input.snapshot.issue_id not in run.completed
                    and t.input.snapshot.issue_id not in failed
                    and all(d not in allowed or d in run.completed for d in t.dependencies)
                ),
                None,
            )
            if chosen is None:
                raise BatchRejected("no currently eligible approved task")
            value = run.model_copy(
                update={
                    "version": version + 1,
                    "state": "ACTIVE",
                    "active_issue": chosen,
                    "sync_pending": None,
                }
            )
            return self._save(c, run, value, uuid4())

    def record_failure(self, batch_id: UUID, version: int, lifecycle_id: UUID) -> BatchRun:
        with queue_transaction(self.engine) as c:
            slot = c.scalar(select(execution_slot.c.active_attempt_id).with_for_update())
            self._lock_control(c, batch_id)
            m, plan = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, m, version)
            if any(f.lifecycle_id == lifecycle_id for f in run.failures):
                return run
            if slot is not None or run.state != "ACTIVE" or run.sync_pending is not None:
                raise BatchRejected("active task with verified stop and no batch hold required")
            raw = c.scalar(
                select(lifecycles.c.payload)
                .where(
                    lifecycles.c.lifecycle_id == lifecycle_id,
                    lifecycles.c.batch_id == batch_id,
                    lifecycles.c.issue_id == run.active_issue,
                )
                .with_for_update()
            )
            if raw is None:
                raise BatchRejected("current selected lifecycle required")
            state = Lifecycle.model_validate(raw)
            packet = state.session.packet
            if (
                state.phase != "FAILED"
                or packet.base_sha != run.head_sha
                or packet.task_data not in tuple(t.input.snapshot for t in plan.ordered_tasks)
            ):
                raise BatchRejected("terminal approved lifecycle required")
            attempt = PostgresLifecycleStore._authority(c, state, active=False)
            PostgresLifecycleStore._stopped(attempt)
            if (
                c.scalar(
                    select(batch_attempts.c.attempt_id).where(
                        batch_attempts.c.attempt_id == attempt.attempt_id,
                        batch_attempts.c.batch_id == batch_id,
                    )
                )
                is None
            ):
                raise BatchRejected("exact stopped batch reservation required")
            assert attempt.verification_id is not None
            if attempt.reported_outcome is None or attempt.reported_outcome != attempt.state:
                raise BatchRejected("reconciled outcome does not match stopped attempt")
            failure = BatchFailure(
                issue_id=packet.task_data.issue_id,
                lifecycle_id=lifecycle_id,
                attempt_id=attempt.attempt_id,
                verification_id=attempt.verification_id,
                correction=packet.attempt.correction_round,
                role=packet.attempt.role,
                base_sha=packet.base_sha,
                outcome=attempt.reported_outcome,
                reason=state.reason,
            )
            return self._save(
                c,
                run,
                run.model_copy(
                    update={
                        "version": version + 1,
                        "state": "READY",
                        "active_issue": None,
                        "failures": (*run.failures, failure),
                        "sync_pending": failure.issue_id,
                    }
                ),
                uuid4(),
            )

    def acknowledge_sync(self, batch_id: UUID, version: int, issue_id: str) -> BatchRun:
        with queue_transaction(self.engine) as c:
            self._lock_control(c, batch_id)
            m, _ = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, m, version)
            if run.sync_pending != issue_id:
                raise BatchRejected("stale synchronization receipt")
            return self._save(
                c,
                run,
                run.model_copy(update={"version": version + 1, "sync_pending": None}),
                uuid4(),
            )

    def enqueue(
        self,
        batch_id: UUID,
        version: int,
        role: str,
        operation_id: UUID,
        seconds: float,
        target_guard: BatchTargetGuard,
    ) -> JobRecord:
        with ExitStack() as guard, queue_transaction(self.engine) as c:
            self._lock_control(c, batch_id)
            m, _ = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, m, version)
            if run.state != "ACTIVE" or run.active_issue is None or run.sync_pending:
                raise BatchRejected("one selected active task required")
            permission = next(
                (p for p in m.tasks if p.issue_id == run.active_issue and p.role == role), None
            )
            if permission is None or not 0 < seconds <= min(
                permission.time_budget_seconds, run.total_seconds - run.reserved_seconds
            ):
                raise BatchRejected("role or aggregate time outside approval")
            guard.enter_context(target_guard(run.branch, run.head_sha))
            now = database_now(c)
            expires_at = min(m.expires_at, permission.deadline)
            if now >= expires_at:
                raise BatchRejected("current task authorization required")
            key = f"{batch_id}/{run.active_issue}/{role}/{operation_id}"
            if c.scalar(select(jobs.c.job_id).where(jobs.c.idempotency_key == key)) is None:
                saved = c.scalar(
                    select(lifecycles.c.payload).where(
                        lifecycles.c.batch_id == batch_id,
                        lifecycles.c.issue_id == run.active_issue,
                    )
                )
                if saved is not None and Lifecycle.model_validate(saved).phase == "FAILED":
                    raise BatchRejected("terminal task cannot enqueue more work")
                used = task_attempt_counts(c, m, run.active_issue)
                if used.get(role, 0) >= permission.max_attempts or (
                    m.pilot_attempt_limit is not None
                    and sum(used.values()) >= m.pilot_attempt_limit
                ):
                    raise BatchRejected("approved attempt allowance exhausted")
            envelope = permission.models[0]
            spec = JobSpec(
                idempotency_key=key,
                issue_id=run.active_issue,
                batch_id=batch_id,
                manifest_revision=m.revision,
                manifest_hash=m.digest,
                scope_hash=permission.scope_hash,
                policy_revision=m.policy_revision,
                base_sha=run.head_sha,
                role=permission.role,
                model=envelope.model,
                reasoning=envelope.efforts[0],
                available_at=now,
                expires_at=expires_at,
                time_budget_seconds=seconds,
                max_attempts=permission.max_attempts,
            )
            return PostgresJobQueue.enqueue_in_transaction(c, spec, reuse_available_at=True)

    def reserve(
        self, batch_id: UUID, intent: PreparationIntent, *, startup: GitBatchStartup | None = None
    ) -> BatchRun:
        intent = PreparationIntent.model_validate(intent.model_dump())
        with queue_transaction(self.engine) as c:
            m, plan = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, m, run.version)
            if (
                run.state != "ACTIVE"
                or run.sync_pending
                or run.active_issue != intent.packet.task_data.issue_id
            ):
                raise BatchRejected("selected synchronized task required")
            packet = intent.packet
            permission = next(
                (
                    p
                    for p in m.tasks
                    if (p.issue_id, p.role) == (run.active_issue, packet.attempt.role)
                ),
                None,
            )
            task = next(
                (
                    t.input.snapshot
                    for t in plan.ordered_tasks
                    if t.input.snapshot.issue_id == run.active_issue
                ),
                None,
            )
            proof = run_base(c, m, run.active_issue)
            if (
                # Comparing optional base proofs alone is insufficient: both
                # first-task proofs may be None in two unrelated approved batches.
                packet.attempt.policy_pin != pin_batch(m, load_policy(), proof)
                or packet.project_id != m.project_id
                or packet.repository != m.repository
                or packet.base_sha != run.head_sha
                or packet.task_data != task
                or permission is None
                or packet.scope_hash != permission.scope_hash
                or packet.task_data.scope != permission.scope
            ):
                raise BatchRejected(
                    "preparation does not bind receiving batch manifest/role/base/policy"
                )
            # Reuse the existing atomic preparation binding rather than a second
            # attempt/correction/lease authority. No provider is called here.
            PostgresLifecycleStore._binding(c, intent, active=True, preparing=True)
            stored = PostgresLifecycleStore._preparation(c, intent.lease_identity.attempt_id)
            if stored != intent or stored.phase != "prepared":
                raise BatchRejected("current durable lifecycle preparation required")
            seconds = intent.packet.attempt.time_budget_seconds
            if run.reserved_seconds + seconds > run.total_seconds:
                raise BatchRejected("aggregate time reservation exceeds approved allowance")
            if c.scalar(
                select(batch_attempts.c.attempt_id).where(
                    batch_attempts.c.attempt_id == intent.lease_identity.attempt_id
                )
            ):
                raise BatchRejected("attempt intent already consumed; never redispatch")
            attempt_id = intent.lease_identity.attempt_id
            if startup is not None:
                if type(startup) is not GitBatchStartup:
                    raise BatchRejected("batch_target_guard_required_at_reservation")
                startup.verify(batch_id, run.head_sha, attempt_id)
            c.execute(
                insert(batch_attempts).values(
                    attempt_id=attempt_id,
                    batch_id=batch_id,
                    seconds=seconds,
                    payload=intent.model_dump(mode="json"),
                )
            )
            reserved = self._save(
                c,
                run,
                run.model_copy(
                    update={
                        "version": run.version + 1,
                        "reserved_seconds": run.reserved_seconds + seconds,
                    }
                ),
                uuid4(),
            )
            if startup is not None:
                startup.verify(batch_id, run.head_sha, attempt_id)
        if startup is not None:
            try:
                startup._confirm_reservation(batch_id, reserved.head_sha, attempt_id)
            except BatchRejected:
                raise QueueUnavailable(
                    "batch_reservation_committed_guard_lost_reconcile_required"
                ) from None
        return reserved

    def complete(
        self,
        batch_id: UUID,
        version: int,
        operation: UUID,
        ci: CIEvidence,
        target_guard: BatchTargetGuard,
    ) -> BatchRun:
        # Exit the database transaction first, with the exact Git ref still locked.
        with ExitStack() as guard, queue_transaction(self.engine) as c:
            self._lock_control(c, batch_id)
            m, plan = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, m, version)
            raw = c.scalar(
                select(integrations.c.payload).where(integrations.c.operation_id == operation)
            )
            if raw is None or run.state != "ACTIVE" or run.active_issue is None or run.sync_pending:
                raise BatchRejected("settled active integration required")
            record = IntegrationRecord.model_validate(raw)
            if (
                record.phase != "done"
                or record.merge is None
                or record.plan.issue_id != run.active_issue
                or record.plan.target != run.branch
                or record.plan.base != run.head_sha
                or ci.head_sha != record.merge.merge_sha
                or ci.base_sha != run.head_sha
                or set(ci.checks) != REQUIRED_JOBS
                or any(v != "success" for v in ci.checks.values())
            ):
                raise BatchRejected("exact completed integration and fresh parent CI required")
            guard.enter_context(target_guard(run.branch, record.merge.merge_sha))
            now = database_now(c)
            if not (now < m.expires_at and 0 <= (now - ci.observed_at).total_seconds() < 60):
                raise BatchRejected("current approval and fresh parent CI required")
            value = run.model_copy(
                update={
                    "version": version + 1,
                    "head_sha": record.merge.merge_sha,
                    "completed": (*run.completed, run.active_issue),
                    "operations": (*run.operations, operation),
                    "active_issue": None,
                    "sync_pending": run.active_issue,
                    "head_ci": ci,
                    "state": "FINAL_CHECKS"
                    if len(run.completed) + 1 == len(plan.ordered_tasks)
                    else "READY",
                }
            )
            # Validate the whole authoritative receipt chain before advancing.
            self._save(c, run, value, uuid4())
            # run_base needs an active target; use the last issue only for this
            # read validation, without persisting an executable selection.
            from orchestrator.persistence.batch_authority import validate_chain

            validate_chain(c, m, value)
            return value

    def checkpoint(
        self, batch_id: UUID, version: int, checkpoint: CheckpointSpec | None, reason: str
    ) -> BatchRun:
        with queue_transaction(self.engine) as c:
            run = self._get(c, batch_id)
            if run.version != version or run.state == "FINAL_CHECKS":
                raise BatchRejected("stale checkpoint")
            if run.state == "PREPARING":
                raise BatchRejected("batch preparation must be recovered through open")
            return self._save(
                c,
                run,
                run.model_copy(
                    update={
                        "version": version + 1,
                        "state": "DEFERRED",
                        "checkpoint": checkpoint or run.checkpoint,
                        "reason": reason,
                    }
                ),
                uuid4(),
            )

    def resume(self, batch_id: UUID, version: int, observed_head: str) -> BatchRun:
        with queue_transaction(self.engine) as c:
            m, _ = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, m, version)
            if run.state != "DEFERRED" or observed_head != run.head_sha:
                raise BatchRejected("current verified branch/authority required to resume")
            return self._save(
                c,
                run,
                run.model_copy(
                    update={
                        "version": version + 1,
                        "state": "ACTIVE" if run.active_issue else "READY",
                    }
                ),
                uuid4(),
            )
