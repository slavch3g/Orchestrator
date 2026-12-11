"""SUP uses real existing control/authorization JSONB and current DB-time gates."""

from uuid import uuid4

import pytest
from sqlalchemy import Engine, delete, text

from orchestrator.application.control import ControlDenied, ControlService
from orchestrator.application.policy_packets import pin_batch
from orchestrator.application.supervisor import plan_evening
from orchestrator.domain.authorization import AuthorizationDenied
from orchestrator.persistence.authorization import PostgresAuthorizationStore
from orchestrator.persistence.control_events import PostgresControlStore, control_events
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.routing import PostgresRoutingAuthority
from orchestrator.policies import load_policy
from tests.integration.test_job_queue import spec
from tests.unit import test_control_plane, test_supervisor_planning
from tests.unit.test_supervisor_planning import command, prepared_control


def test_durable_exact_proposal_approval_and_existing_revocation_gates(
    queue_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    authority = PostgresAuthorizationStore(queue_engine)
    routing = PostgresRoutingAuthority(queue_engine)
    now = authority.current_time()
    monkeypatch.setattr(test_control_plane, "NOW", now)
    monkeypatch.setattr(test_supervisor_planning, "NOW", now)
    c, source, proposal = prepared_control()
    store = PostgresControlStore(queue_engine)
    service = ControlService(store, c.auth, c.safety, authority.current_time, source)
    try:
        service.execute(c.owner, command("plan", proposal))
        with pytest.raises(ControlDenied):
            service.approved_manifest(c.owner, proposal.batch_id)
        approved = service.execute(c.owner, command("authorize", proposal, 1))
        restarted = ControlService(
            PostgresControlStore(queue_engine), c.auth, c.safety, authority.current_time, source
        )
        manifest = restarted.approved_manifest(c.owner, proposal.batch_id)
        assert manifest.planning_hash is not None
        assert manifest.total_time_budget_seconds == 4000
        assert manifest.approved_at == approved.snapshot.approved_at
        assert routing.current_manifest(proposal.batch_id) is None
        assert authority.approve_manifest(manifest) == manifest.digest
        assert routing.current_manifest(proposal.batch_id) == manifest
        recovered = PostgresRoutingAuthority(queue_engine).current_manifest(proposal.batch_id)
        assert recovered is not None and recovered.total_time_budget_seconds == 4000
        assert proposal.supervisor_plan is not None
        assert recovered.total_time_budget_seconds == (
            proposal.supervisor_plan.request.total_time_budget_seconds
        )
        assert pin_batch(manifest, load_policy()).manifest_hash == manifest.digest
        task = manifest.tasks[0]
        queue = PostgresJobQueue(queue_engine)
        queue.enqueue(
            spec(
                issue_id=task.issue_id,
                batch_id=manifest.batch_id,
                base_sha=manifest.base_sha,
                manifest_revision=manifest.revision,
                manifest_hash=manifest.digest,
                policy_revision=manifest.policy_revision,
                scope_hash=task.scope_hash,
                role=task.role,
                model="gpt-6.1-sol",
                reasoning="xhigh",
                max_attempts=task.max_attempts,
                time_budget_seconds=task.time_budget_seconds,
            )
        )
        claim = queue.claim("test-no-provider", uuid4())
        assert claim is not None
        assert authority.check_attempt(claim.attempt.identity).manifest_hash == manifest.digest
        authority.revoke(manifest.approval_id)
        assert routing.current_manifest(proposal.batch_id) is None
        with pytest.raises(AuthorizationDenied):
            authority.check_attempt(claim.attempt.identity)
        service.execute(c.owner, command("pause", proposal, 2))
        revised = plan_evening(
            proposal.supervisor_plan.request.model_copy(
                update={
                    "revision": 2,
                    "total_time_budget_seconds": 5000,
                }
            ),
            tuple(c.safety.issues.values()),
            source.value,
            load_policy(),
            authority.current_time(),
        )
        service.execute(c.owner, command("plan", revised, 3))
        with pytest.raises(ControlDenied):
            service.execute(c.owner, command("authorize", proposal, 4))
        assert routing.current_manifest(proposal.batch_id) is None
        service.execute(c.owner, command("authorize", revised, 4))
        revised_manifest = restarted.approved_manifest(c.owner, proposal.batch_id)
        authority.approve_manifest(revised_manifest)
        current = PostgresRoutingAuthority(queue_engine).current_manifest(proposal.batch_id)
        assert current is not None and current.revision == 2
        assert current.total_time_budget_seconds == 5000 and current.digest != manifest.digest
        with pytest.raises(AuthorizationDenied):
            authority.check_attempt(claim.attempt.identity)
        authority.revoke(revised_manifest.approval_id)
        assert routing.current_manifest(proposal.batch_id) is None
        service.execute(c.owner, command("cancel", revised, 5))
        with pytest.raises(ControlDenied):
            restarted.approved_manifest(c.owner, proposal.batch_id)
        assert not approved.execution_allowed
        assert len(store.evidence(proposal.batch_id)) == 6
    finally:
        with queue_engine.begin() as connection:
            assert connection.scalar(text("SELECT current_database()")) == "orchestrator_test"
            connection.execute(
                text("ALTER TABLE audit.control_events DISABLE TRIGGER preserve_control_events")
            )
            connection.execute(
                delete(control_events).where(control_events.c.batch_id == proposal.batch_id)
            )
            connection.execute(
                text("ALTER TABLE audit.control_events ENABLE TRIGGER preserve_control_events")
            )
