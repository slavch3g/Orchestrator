"""Atomic batch selection, time reservations and guarded completion."""

from contextlib import ExitStack
from uuid import UUID, uuid4

from pydantic import ValidationError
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
    StoppedBatchAttempt,
    UnboundBatchClaim,
)
from orchestrator.domain.batch_pr import (
    BatchPRConfirmation,
    BatchPRLookup,
    BatchPRRequest,
    BatchPRSendDecision,
)
from orchestrator.domain.intake import ManifestReference
from orchestrator.domain.integration_completion import IntegrationRecord
from orchestrator.domain.jobs import (
    AttemptRecord,
    CheckpointSpec,
    JobRecord,
    JobSpec,
    QueueUnavailable,
    has_exact_terminal_stop,
)
from orchestrator.domain.lifecycle import CIEvidence, Lifecycle, PreparationIntent
from orchestrator.domain.policy import TaskSnapshot
from orchestrator.domain.scheduler import SchedulerEvent, is_quota_pause
from orchestrator.domain.supervisor import SupervisorPlan
from orchestrator.integrations.git_batch import GitBatchStartup
from orchestrator.persistence.authorization import role_attempt_available
from orchestrator.persistence.authorization_tables import authorized_attempts
from orchestrator.persistence.batch_authority import (
    approved_plan,
    current_manifest,
    run_base,
    selected_attempt_role,
    validate_chain,
)
from orchestrator.persistence.batch_pr import (
    BatchPRRecords,
    require_current_evidence,
    verified_final_binding,
)
from orchestrator.persistence.batch_tables import batch_attempts, batch_events, batch_runs
from orchestrator.persistence.completion_tables import integrations
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.lifecycle_tables import (
    lifecycle_events,
    lifecycles,
    preparation_intents,
)
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.scheduler_tables import scheduler_events
from orchestrator.persistence.transactions import database_now, queue_transaction
from orchestrator.policies import load_policy


class PostgresBatchStore:
    def __init__(self, engine: Engine, *, pr_records: BatchPRRecords | None = None) -> None:
        self.engine = engine
        self._pr_records = pr_records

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
            updated = c.scalar(
                update(batch_runs)
                .where(
                    batch_runs.c.batch_id == value.reference.batch_id,
                    batch_runs.c.version == old.version,
                )
                .values(version=value.version, payload=value.model_dump(mode="json"))
                .returning(batch_runs.c.version)
            )
            if updated != value.version:
                raise BatchRejected("batch version changed before journal write")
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
            if run.unbound_claim is not None:
                return run
            if slot is not None or run.state != "ACTIVE" or run.sync_pending is not None:
                raise BatchRejected("active task with verified stop and no batch hold required")
            raw = c.scalar(
                select(lifecycles.c.payload)
                .where(
                    lifecycles.c.batch_id == batch_id,
                    lifecycles.c.issue_id == run.active_issue,
                )
                .with_for_update()
            )
            state = Lifecycle.model_validate(raw) if raw is not None else None
            if state is not None and state.lifecycle_id != lifecycle_id:
                raise BatchRejected("current selected lifecycle required")
            if state is not None and state.has_positive_receipt:
                stopped = PostgresLifecycleStore._authority(c, state, active=False)
                if has_exact_terminal_stop(stopped) and (
                    (stopped.state, stopped.reported_outcome)
                    not in {("succeeded", "succeeded"), ("interrupted", None)}
                ):
                    return self._save(
                        c,
                        run,
                        run.model_copy(
                            update={
                                "version": version + 1,
                                "state": "DEFERRED",
                                "reason": (
                                    "positive_receipt_conflicts_with_verified_stop "
                                    f"{stopped.attempt_id}/{stopped.verification_id}"
                                ),
                            }
                        ),
                        uuid4(),
                    )
            assert run.active_issue is not None
            task = next(
                t.input.snapshot
                for t in plan.ordered_tasks
                if t.input.snapshot.issue_id == run.active_issue
            )
            history = self._stop_history(c, m, run, task, lifecycle_id, state)
            if isinstance(history, UnboundBatchClaim):
                return self._save(
                    c,
                    run,
                    run.model_copy(
                        update={
                            "version": version + 1,
                            "state": "DEFERRED",
                            "reason": "verified_authorized_claim_missing_durable_preparation",
                            "unbound_claim": history,
                        }
                    ),
                    uuid4(),
                )
            evidence, last_intent = history
            terminal = evidence[-1]
            reason: str | None
            if terminal.registered:
                if (
                    state is None
                    or state.phase != "FAILED"
                    or state.session.lease_identity.attempt_id != terminal.attempt_id
                ):
                    raise BatchRejected("terminal approved lifecycle required")
                reason = state.reason
            else:
                reason = self._unregistered_failure_reason(c, m, last_intent)
                if reason is None:
                    return run  # A verified quota pause may still be retried.
                if state is not None and state.phase != "FAILED":
                    raise BatchRejected("earlier lifecycle must be closed before isolating task")
            failure = BatchFailure(
                **terminal.model_dump(),
                issue_id=run.active_issue,
                lifecycle_id=lifecycle_id,
                attempts=evidence,
                reason=reason,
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

    def _stop_history(
        self,
        c: Connection,
        m: ApprovedManifest,
        run: BatchRun,
        task: TaskSnapshot,
        lifecycle_id: UUID,
        state: Lifecycle | None,
    ) -> tuple[tuple[StoppedBatchAttempt, ...], PreparationIntent] | UnboundBatchClaim:
        pin = pin_batch(m, load_policy(), run_base(c, m, task.issue_id))
        histories = c.execute(
            select(
                authorized_attempts.c.attempt_id,
                authorized_attempts.c.role,
                preparation_intents.c.attempt_id.label("prepared"),
                batch_attempts.c.batch_id.label("reserved_for"),
                batch_attempts.c.payload,
                batch_attempts.c.seconds,
            )
            .join(attempts, attempts.c.attempt_id == authorized_attempts.c.attempt_id)
            .outerjoin(
                preparation_intents,
                preparation_intents.c.attempt_id == authorized_attempts.c.attempt_id,
            )
            .outerjoin(
                batch_attempts, batch_attempts.c.attempt_id == authorized_attempts.c.attempt_id
            )
            .where(
                authorized_attempts.c.batch_id == m.batch_id,
                authorized_attempts.c.revision == m.revision,
                authorized_attempts.c.issue_id == task.issue_id,
            )
            .order_by(
                attempts.c.fencing_token,
            )
        ).all()
        reconciliations: dict[UUID, Lifecycle] = {}
        for payload in c.scalars(
            select(lifecycle_events.c.payload).where(
                lifecycle_events.c.lifecycle_id == lifecycle_id,
                lifecycle_events.c.payload["phase"].astext == "RECONCILING",
            )
        ):
            event = Lifecycle.model_validate(payload)
            attempt_id = event.session.lease_identity.attempt_id
            if attempt_id in reconciliations:
                raise BatchRejected("conflicting lifecycle reconciliations for one attempt")
            reconciliations[attempt_id] = event
        registered = set(state.used_attempts) if state else set()
        evidence: list[StoppedBatchAttempt] = []
        last_intent: PreparationIntent | None = None
        unbound_claim = None
        for attempt_id, role, prepared, reserved_for, payload, seconds in histories:
            if prepared is None:
                if attempt_id in registered or reserved_for is not None:
                    raise BatchRejected("registered or reserved attempt lacks its preparation")
                unbound_claim = self._unbound_claim(c, m, run, task, attempt_id, role)
                continue
            intent = PostgresLifecycleStore._preparation(c, attempt_id)
            packet = intent.packet
            if (
                intent.lifecycle_id != lifecycle_id
                or intent.phase != "resolved"
                or packet.attempt.policy_pin != pin
                or packet.attempt.role != role
                or packet.task_data != task
                or packet.base_sha != run.head_sha
                or (
                    reserved_for is not None
                    and (
                        reserved_for != m.batch_id
                        or intent.model_copy(update={"phase": "prepared"})
                        != PreparationIntent.model_validate(payload)
                        or seconds != packet.attempt.time_budget_seconds
                    )
                )
                or (attempt_id in registered and reserved_for is None)
            ):
                raise BatchRejected(
                    "exact resolved batch preparation and actual reservation required"
                )
            evidence.append(
                self._stopped_attempt(
                    c,
                    intent,
                    attempt_id in registered,
                    reconciliations.get(attempt_id),
                    seconds,
                    state.interrupted_success_verification_id
                    if state is not None and state.session.lease_identity.attempt_id == attempt_id
                    else None,
                )
            )
            last_intent = intent
        if {e.attempt_id for e in evidence if e.registered} != registered:
            raise BatchRejected("complete registered attempt history required")
        if unbound_claim is not None:
            return unbound_claim
        if last_intent is None:
            raise BatchRejected("complete stopped batch attempt history required")
        return tuple(evidence), last_intent

    @staticmethod
    def _unbound_claim(
        c: Connection,
        manifest: ApprovedManifest,
        run: BatchRun,
        task: TaskSnapshot,
        attempt_id: UUID,
        role: str,
    ) -> UnboundBatchClaim:
        attempt = AttemptRecord.model_validate(
            c.execute(select(attempts).where(attempts.c.attempt_id == attempt_id)).mappings().one()
        )
        job = JobRecord.model_validate(
            c.execute(select(jobs).where(jobs.c.job_id == attempt.job_id)).mappings().one()
        )
        if (
            (job.batch_id, job.manifest_revision, job.manifest_hash)
            != (manifest.batch_id, manifest.revision, manifest.digest)
            or job.policy_revision != manifest.policy_revision
            or (job.issue_id, job.scope_hash, job.base_sha, job.role)
            != (task.issue_id, task.digest, run.head_sha, role)
            or attempt.role != role
        ):
            raise BatchRejected("unbound claim job and lease do not match selected authority")
        PostgresLifecycleStore._stopped(attempt)
        assert attempt.verification_id is not None
        return UnboundBatchClaim(
            identity=attempt.identity,
            job_id=job.job_id,
            verification_id=attempt.verification_id,
            state_version=attempt.state_version,
        )

    @staticmethod
    def _stopped_attempt(
        c: Connection,
        intent: PreparationIntent,
        registered: bool,
        event: Lifecycle | None,
        seconds: float | None,
        interrupted_success_verification_id: UUID | None,
    ) -> StoppedBatchAttempt:
        attempt = PostgresLifecycleStore._binding(c, intent, active=False)
        PostgresLifecycleStore._stopped(attempt)
        if attempt.reported_outcome not in {None, attempt.state}:
            raise BatchRejected("reconciled outcome does not match stopped attempt")
        target = intent.packet.attempt.review_target
        candidate_sha = target.head_sha if target is not None else None
        verdict = None
        if registered:
            if (
                event is None
                or event.session.lease_identity != intent.lease_identity
                or event.session.packet != intent.packet
                or event.session.worktree != intent.worktree
                or event.session.request_hash != intent.request_hash
                or attempt.execution_ref != f"codex/{attempt.attempt_id}"
            ):
                raise BatchRejected("registered stop does not match lifecycle evidence")
            if interrupted_success_verification_id is not None:
                if (
                    not event.has_positive_receipt
                    or attempt.state != "interrupted"
                    or attempt.reported_outcome is not None
                    or attempt.verification_id != interrupted_success_verification_id
                ):
                    raise BatchRejected("interrupted positive receipt does not match exact stop")
            elif event.pending_outcome != attempt.state:
                raise BatchRejected("registered stop does not match lifecycle evidence")
            else:
                verdict = event.pending_verdict
            if attempt.role == "DEV" and event.dev_record_id is not None and event.dev_digest:
                candidate_sha = event.candidate_sha
            if (
                attempt.reported_outcome is None
                and attempt.state != "interrupted"
                and (
                    attempt.state == "succeeded"
                    or (
                        attempt.role == "DEV"
                        and (event.dev_record_id is None or not event.dev_digest)
                    )
                    or (attempt.role == "REV" and verdict not in {"CHANGES_REQUIRED", "INCOMPLETE"})
                )
            ):
                raise BatchRejected("unreported terminal outcome requires a matching receipt")
            if attempt.state == "succeeded" and (
                (attempt.role == "REV" and verdict != "PASS")
                or (
                    attempt.role == "DEV"
                    and (event.dev_record_id is None or event.dev_digest is None)
                )
            ):
                raise BatchRejected("trusted successful receipt required for stopped attempt")
            if verdict is not None and (
                attempt.role != "REV"
                or event.rev_record_id is None
                or event.rev_digest is None
                or attempt.state != ("succeeded" if verdict == "PASS" else "failed")
            ):
                raise BatchRejected("review verdict does not match stopped attempt")
        elif event is not None or (
            attempt.reported_outcome is None and attempt.state != "interrupted"
        ):
            raise BatchRejected("unregistered preparation conflicts with stopped outcome history")
        return StoppedBatchAttempt.model_validate(
            {
                "attempt_id": attempt.attempt_id,
                "verification_id": attempt.verification_id,
                "correction": intent.packet.attempt.correction_round,
                "role": attempt.role,
                "base_sha": intent.packet.base_sha,
                "outcome": attempt.state,
                "registered": registered,
                "verdict": verdict,
                "candidate_sha": candidate_sha,
                "reserved_seconds": seconds,
            }
        )

    @staticmethod
    def _unregistered_failure_reason(
        c: Connection, manifest: ApprovedManifest, intent: PreparationIntent
    ) -> str | None:
        raw = c.scalar(
            select(scheduler_events.c.payload).where(
                scheduler_events.c.attempt_id == intent.lease_identity.attempt_id,
                scheduler_events.c.operation == "dispatch",
            )
        )
        if raw is not None:
            dispatch = SchedulerEvent.model_validate(raw)
            if (
                dispatch.identity != intent.lease_identity
                or dispatch.request_hash != intent.request_hash
            ):
                raise BatchRejected("denied startup evidence does not match preparation")
            if is_quota_pause(dispatch):
                if role_attempt_available(
                    c, manifest, intent.packet.task_data.issue_id, dispatch.role
                ):
                    return None
                return "quota_pause_attempt_allowance_exhausted"
            if dispatch.action == "blocked" and dispatch.reasons:
                return "preparation_startup_denied: " + ", ".join(dispatch.reasons)
        return "preparation_recovered_without_execution_permission"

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
            c.execute(select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update())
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
                if role != selected_attempt_role(c, m, run.active_issue, prequeue=True):
                    raise BatchRejected("role is ineligible for the selected lifecycle")
                if not role_attempt_available(c, m, run.active_issue, role):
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
                record.plan.operation_id != operation
                or record.phase != "done"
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
            if run.unbound_claim is not None:
                raise BatchRejected("unbound claim requires explicit control reconciliation")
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

    def reserve_final_pr(
        self, batch_id: UUID, expected_version: int
    ) -> BatchPRSendDecision | BatchPRLookup:
        """Reserve once; only an acknowledged first commit carries a send decision."""
        if type(expected_version) is not int or expected_version < 1:
            raise BatchRejected("a positive journal version is required")
        try:
            with queue_transaction(self.engine) as c:
                slot = c.execute(
                    select(execution_slot.c.active_attempt_id)
                    .where(execution_slot.c.slot_id == 1)
                    .with_for_update()
                ).one()
                self._lock_control(c, batch_id)
                manifest, plan = self._authority(c, batch_id)
                run = self._get(c, batch_id)
                if run.final_pr_request is not None:
                    return BatchPRLookup(batch_id, "already_reserved")
                if run.version != expected_version:
                    return BatchPRLookup(batch_id, "stale_version")
                self._bound(run, manifest, expected_version)
                binding, finalized_at = verified_final_binding(c, manifest, plan, run, slot[0])
                raw = self._pr_records.current_evidence(c, batch_id) if self._pr_records else None
                now = database_now(c)
                if not manifest.not_before <= now < manifest.expires_at:
                    raise BatchRejected("batch approval expired before reservation")
                evidence = require_current_evidence(raw, binding, finalized_at, now)
                valid_from = max(
                    manifest.not_before,
                    manifest.approved_at,
                    evidence.refs_observed_at,
                    evidence.regression.observed_at,
                    evidence.review.observed_at,
                    evidence.permit.valid_from,
                )
                expires_at = min(
                    manifest.expires_at,
                    evidence.refs_expires_at,
                    evidence.regression.expires_at,
                    evidence.review.expires_at,
                    evidence.permit.expires_at,
                )
                request = BatchPRRequest.reserve(evidence, run.version + 1, now)
                self._save(
                    c,
                    run,
                    run.model_copy(
                        update={"version": request.journal_version, "final_pr_request": request}
                    ),
                    request.operation_id,
                )
                if not valid_from <= database_now(c) < expires_at:
                    raise BatchRejected("batch PR authority or evidence expired while writing")
        except QueueUnavailable:
            return BatchPRLookup(batch_id, "commit_unknown")
        return BatchPRSendDecision._after_commit(request)

    def lookup_final_pr(
        self, batch_id: UUID
    ) -> tuple[BatchPRRequest, BatchPRConfirmation | None] | None:
        """Inspect the durable outcome after any restart or uncertain reply."""
        run = self.get(batch_id)
        if run.final_pr_request is None:
            return None
        return run.final_pr_request, run.final_pr_confirmation

    def confirm_final_pr(self, batch_id: UUID, proof_id: UUID) -> BatchPRConfirmation:
        """Bind one independently verified creation receipt to the existing request."""
        with queue_transaction(self.engine) as c:
            self._lock_control(c, batch_id)
            manifest, _ = self._authority(c, batch_id)
            run = self._get(c, batch_id)
            self._bound(run, manifest, run.version)
            request = run.final_pr_request
            if request is None or self._pr_records is None:
                raise BatchRejected("committed request and trusted confirmation source required")
            raw = self._pr_records.verified_confirmation(c, request, proof_id)
            if raw is None:
                raise BatchRejected("no current verified PR confirmation for this request")
            try:
                proof = BatchPRConfirmation.model_validate(raw.model_dump())
            except ValidationError:
                raise BatchRejected("invalid verified PR confirmation") from None
            now = database_now(c)
            if (
                proof.proof_id != proof_id
                or not proof.matches(request)
                or proof.observed_at > now
                or now >= manifest.expires_at
            ):
                raise BatchRejected("verified PR confirmation does not bind this current request")
            if run.final_pr_confirmation is not None:
                if proof != run.final_pr_confirmation:
                    raise BatchRejected("conflicting PR confirmation")
                return proof
            self._save(
                c,
                run,
                run.model_copy(update={"version": run.version + 1, "final_pr_confirmation": proof}),
                proof.proof_id,
            )
            valid_from = max(manifest.not_before, manifest.approved_at, proof.observed_at)
            if not valid_from <= database_now(c) < manifest.expires_at:
                raise BatchRejected("batch PR confirmation authority expired while writing")
            return proof
