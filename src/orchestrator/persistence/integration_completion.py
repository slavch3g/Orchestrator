"""Durable exact-operation ownership and mutation-scoped cleanup fences."""

from collections.abc import Iterator
from contextlib import contextmanager
from uuid import UUID, uuid4

from sqlalchemy import Connection, Engine, insert, select, update

from orchestrator.domain.authorization import ApprovedManifest
from orchestrator.domain.integration_completion import (
    CleanupStopProof,
    IntegrationPlan,
    IntegrationRecord,
    IntegrationRejected,
)
from orchestrator.domain.jobs import AttemptRecord
from orchestrator.domain.lifecycle import Lifecycle
from orchestrator.persistence.authorization_tables import batches, manifests
from orchestrator.persistence.completion_tables import integration_events, integrations
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.lifecycle_tables import lifecycle_events, lifecycles
from orchestrator.persistence.queue_tables import attempts, execution_slot
from orchestrator.persistence.transactions import database_now, queue_transaction


class IntegrationConflict(IntegrationRejected):
    pass


class PostgresIntegrationStore:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    @staticmethod
    def _guard(c: Connection, plan: IntegrationPlan, *, current: bool) -> Lifecycle:
        slot = (
            c.execute(select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update())
            .mappings()
            .one()
        )
        if slot["active_attempt_id"] is not None:
            raise IntegrationRejected("unresolved_execution_reservation")
        value = (
            c.scalar(
                select(lifecycles.c.payload).where(lifecycles.c.lifecycle_id == plan.lifecycle_id)
            )
            if current
            else c.scalar(
                select(lifecycle_events.c.payload).where(
                    lifecycle_events.c.lifecycle_id == plan.lifecycle_id,
                    lifecycle_events.c.version == plan.lifecycle_version,
                )
            )
        )
        if value is None:
            raise IntegrationRejected("validated_lifecycle_missing")
        state = Lifecycle.model_validate(value)
        packet = state.session.packet
        pin = plan.policy_pin
        if (
            state.phase != "VALIDATED"
            or state.version != plan.lifecycle_version
            or packet.attempt.policy_pin != pin
            or packet.task_data.issue_id != plan.issue_id
            or state.candidate_sha != plan.head
            or packet.base_sha != plan.base
        ):
            raise IntegrationRejected("stale_or_substituted_lifecycle_plan")
        revision = c.scalar(
            select(batches.c.current_revision)
            .where(batches.c.batch_id == pin.batch_id)
            .with_for_update()
        )
        m = (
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
        if m is None:
            raise IntegrationRejected("original_manifest_missing")
        manifest = ApprovedManifest.model_validate(m["payload"])
        if (
            manifest.digest != pin.manifest_hash
            or m["manifest_hash"] != pin.manifest_hash
            or manifest.policy_revision != f"{pin.policy_revision}@{pin.policy_hash}"
        ):
            raise IntegrationRejected("manifest_or_policy_mismatch")
        if current and (
            revision != pin.manifest_revision
            or m["revoked_at"] is not None
            or not manifest.not_before <= database_now(c) < manifest.expires_at
        ):
            raise IntegrationRejected("current_content_authority_missing")
        target = packet.attempt.review_target
        if target is None:
            raise IntegrationRejected("independent_review_target_missing")
        for attempt_id in (
            state.session.lease_identity.attempt_id,
            target.implementation_attempt_id,
        ):
            row = (
                c.execute(select(attempts).where(attempts.c.attempt_id == attempt_id))
                .mappings()
                .one()
            )
            PostgresLifecycleStore._stopped(AttemptRecord.model_validate(row), "succeeded")
        if plan.kind == "batch":
            completed = []
            for operation in plan.required_operations:
                raw = c.scalar(
                    select(integrations.c.payload).where(integrations.c.operation_id == operation)
                )
                if raw is None:
                    raise IntegrationRejected("batch_issue_completion_missing")
                item = IntegrationRecord.model_validate(raw)
                if (
                    item.phase != "done"
                    or item.plan.target != plan.source
                    or item.plan.policy_pin.batch_id != pin.batch_id
                ):
                    raise IntegrationRejected("batch_issue_not_integrated_and_cleaned")
                completed.append(item.plan.issue_id)
            expected = {
                t.issue_id
                for t in manifest.tasks
                if t.role == "DEV" and t.issue_id != plan.issue_id
            }
            if not expected or set(completed) != expected or len(completed) != len(set(completed)):
                raise IntegrationRejected("batch_completion_set_mismatch")
        return state

    def validated(self, plan: IntegrationPlan, *, current: bool = True) -> Lifecycle:
        with queue_transaction(self.engine) as c:
            return self._guard(c, plan, current=current)

    def get(self, operation: UUID) -> IntegrationRecord:
        with queue_transaction(self.engine) as c:
            data = c.scalar(
                select(integrations.c.payload).where(integrations.c.operation_id == operation)
            )
            if data is None:
                raise IntegrationRejected("integration_missing")
            return IntegrationRecord.model_validate(data)

    def reserve(self, plan: IntegrationPlan) -> IntegrationRecord:
        plan = IntegrationPlan.model_validate(plan.model_dump())
        with queue_transaction(self.engine) as c:
            self._guard(c, plan, current=True)
            raw = c.scalar(
                select(integrations.c.payload)
                .where(integrations.c.operation_id == plan.operation_id)
                .with_for_update()
            )
            if raw is not None:
                old = IntegrationRecord.model_validate(raw)
                if old.plan != plan:
                    raise IntegrationRejected("operation_id_plan_conflict")
                return old
            value = IntegrationRecord(plan=plan, version=1, phase="ready")
            c.execute(
                insert(integrations).values(
                    operation_id=plan.operation_id,
                    lifecycle_id=plan.lifecycle_id,
                    lifecycle_version=plan.lifecycle_version,
                    source=plan.source,
                    target=plan.target,
                    phase=value.phase,
                    version=1,
                    payload=value.model_dump(mode="json"),
                )
            )
            c.execute(
                insert(integration_events).values(
                    event_id=uuid4(),
                    operation_id=plan.operation_id,
                    version=1,
                    payload=value.model_dump(mode="json"),
                )
            )
            return value

    def save(
        self,
        old: IntegrationRecord,
        value: IntegrationRecord,
        *,
        ownership_transition: str | None = None,
    ) -> IntegrationRecord:
        value = IntegrationRecord.model_validate(value.model_dump())
        with queue_transaction(self.engine) as c:
            c.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            ).one()
            raw = c.scalar(
                select(integrations.c.payload)
                .where(integrations.c.operation_id == old.plan.operation_id)
                .with_for_update()
            )
            if raw is None or IntegrationRecord.model_validate(raw) != old:
                raise IntegrationConflict("integration_version_changed")
            previous = (old.cleanup_owner, old.cleanup_fence, old.cleanup_state)
            following = (value.cleanup_owner, value.cleanup_fence, value.cleanup_state)
            if previous != following:
                valid = (
                    (
                        ownership_transition == "claim"
                        and old.cleanup_state == "idle"
                        and old.phase != "cleanup"
                        and value.phase == "cleanup"
                        and value.cleanup_owner is not None
                        and value.cleanup_fence == old.cleanup_fence + 1
                        and value.cleanup_state == "active"
                    )
                    or (
                        ownership_transition == "quarantine"
                        and old.cleanup_state == "active"
                        and following == (old.cleanup_owner, old.cleanup_fence, "reconciling")
                    )
                    or (
                        ownership_transition == "reconcile"
                        and old.cleanup_state == "reconciling"
                        and following == (None, old.cleanup_fence, "idle")
                    )
                    or (
                        ownership_transition == "complete"
                        and old.cleanup_state == "active"
                        and value.phase == "done"
                        and following == (None, old.cleanup_fence, "idle")
                    )
                )
                if not valid:
                    raise IntegrationConflict("cleanup_ownership_transition_rejected")
            if value.phase == "cleanup" and (
                value.cleanup_state != "active" or value.cleanup_owner is None
            ):
                raise IntegrationConflict("cleanup_owner_required")
            if ownership_transition == "reconcile":
                proof = value.cleanup_stop_proof
                if (
                    proof is None
                    or (
                        proof.operation_id,
                        proof.owner_id,
                        proof.fencing_token,
                        proof.record_version,
                    )
                    != (old.plan.operation_id, old.cleanup_owner, old.cleanup_fence, old.version)
                    or not proof.remote_stopped
                    or not proof.local_stopped
                    or not 0 <= (database_now(c) - proof.observed_at).total_seconds() < 30
                ):
                    raise IntegrationRejected("exact_cleanup_stop_verification_required")
            if value.plan != old.plan or value.version != old.version + 1 or old.phase == "done":
                raise IntegrationRejected("immutable_integration_identity_or_history")
            if (
                old.source_generation is not None
                and value.source_generation != old.source_generation
            ):
                raise IntegrationRejected("source_generation_cannot_change")
            if old.merge_requested and not value.merge_requested:
                raise IntegrationRejected("merge_intent_cannot_reset")
            if old.merge is not None and value.merge != old.merge:
                raise IntegrationRejected("merge_fact_cannot_change")
            if value.phase == "merging":
                self._guard(c, value.plan, current=True)
            if value.phase == "done" and (
                value.merge is None
                or value.cleanup is None
                or not all(
                    (
                        value.cleanup.remote_absent,
                        value.cleanup.local_absent,
                        value.cleanup.tracking_absent,
                        value.cleanup.target_preserved,
                    )
                )
            ):
                raise IntegrationRejected("verified_merge_and_cleanup_required")
            c.execute(
                update(integrations)
                .where(integrations.c.operation_id == old.plan.operation_id)
                .values(
                    version=value.version, phase=value.phase, payload=value.model_dump(mode="json")
                )
            )
            c.execute(
                insert(integration_events).values(
                    event_id=uuid4(),
                    operation_id=old.plan.operation_id,
                    version=value.version,
                    payload=value.model_dump(mode="json"),
                )
            )
            return value

    def claim_cleanup(self, old: IntegrationRecord, owner: UUID) -> IntegrationRecord:
        if old.cleanup_state != "idle":
            raise IntegrationConflict("cleanup_already_owned_reconcile_required")
        return self.save(
            old,
            old.model_copy(
                update={
                    "version": old.version + 1,
                    "phase": "cleanup",
                    "error": None,
                    "founder_decision": False,
                    "cleanup_owner": owner,
                    "cleanup_fence": old.cleanup_fence + 1,
                    "cleanup_state": "active",
                }
            ),
            ownership_transition="claim",
        )

    def quarantine_cleanup(self, old: IntegrationRecord) -> IntegrationRecord:
        if old.cleanup_state == "reconciling":
            return old
        if old.cleanup_state != "active":
            raise IntegrationConflict("cleanup_not_active")
        return self.save(
            old,
            old.model_copy(
                update={
                    "version": old.version + 1,
                    "phase": "blocked",
                    "error": "cleanup_stop_verification_required",
                    "cleanup_state": "reconciling",
                }
            ),
            ownership_transition="quarantine",
        )

    def reconcile_cleanup(
        self, old: IntegrationRecord, proof: CleanupStopProof
    ) -> IntegrationRecord:
        proof = CleanupStopProof.model_validate(proof.model_dump())
        with queue_transaction(self.engine) as c:
            now = database_now(c)
        if (
            old.cleanup_state != "reconciling"
            or (proof.operation_id, proof.owner_id, proof.fencing_token, proof.record_version)
            != (old.plan.operation_id, old.cleanup_owner, old.cleanup_fence, old.version)
            or not proof.remote_stopped
            or not proof.local_stopped
            or not 0 <= (now - proof.observed_at).total_seconds() < 30
        ):
            raise IntegrationRejected("exact_cleanup_stop_verification_required")
        return self.save(
            old,
            old.model_copy(
                update={
                    "version": old.version + 1,
                    "cleanup_owner": None,
                    "cleanup_state": "idle",
                    "cleanup_stop_proof": proof,
                    "phase": "blocked",
                    "error": "cleanup_reconciled",
                }
            ),
            ownership_transition="reconcile",
        )

    @contextmanager
    def cleanup_mutation(self, expected: IntegrationRecord) -> Iterator[None]:
        # Same slot-first order as lease/reconciliation writes. Keep the locks
        # through the external mutation, not merely through its authorization.
        with queue_transaction(self.engine) as c:
            c.execute(
                select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update()
            ).one()
            raw = c.scalar(
                select(integrations.c.payload)
                .where(integrations.c.operation_id == expected.plan.operation_id)
                .with_for_update()
            )
            if (
                raw is None
                or IntegrationRecord.model_validate(raw) != expected
                or expected.phase != "cleanup"
                or expected.cleanup_state != "active"
                or expected.cleanup_owner is None
            ):
                raise IntegrationConflict("stale_cleanup_owner_or_fence")
            self._guard(c, expected.plan, current=False)
            yield
