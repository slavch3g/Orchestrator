"""Event-driven failure isolation using disposable Git and PostgreSQL."""

import asyncio
import time
from collections import Counter
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, event, select

from orchestrator.application.batch import BatchCoordinator
from orchestrator.application.lifecycle import CorrectionLifecycle
from orchestrator.application.linear_sync import SyncConflict
from orchestrator.application.worktree_handoffs import PacketContext
from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.handoffs import DEVHandoff, HandoffContext
from orchestrator.domain.intake import IssueIdentity
from orchestrator.domain.jobs import LeaseRejected
from orchestrator.domain.lifecycle import Lifecycle
from orchestrator.domain.linear_sync import (
    AttemptRecord,
    AuthorizedIssueProjection,
    IssueProjection,
    SyncGrant,
)
from orchestrator.domain.runner import ExecutionRequest, QuotaSnapshot
from orchestrator.domain.scheduler import BoundaryEvidence, QualityEvidence
from orchestrator.integrations.batch import BatchIntakeAuthority
from orchestrator.integrations.linear_intake import IntakeRejected, LinearIntakeAdapter
from orchestrator.integrations.linear_sync import LinearSyncAdapter
from orchestrator.persistence.batch import PostgresBatchStore
from orchestrator.persistence.credit_tables import credit_reservations, credit_settlements
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.queue_tables import execution_slot
from orchestrator.persistence.sync_checkpoints import PostgresSyncCheckpointStore
from tests.integration.test_batch_execution_logs import (
    LinearRemote,
    ReadRemote,
    reconnect,
)
from tests.integration.test_batch_execution_logs import (
    clear_checkpoint as clear_checkpoint,
)
from tests.integration.test_batch_store import (
    Env,
    authorized_env,
    git_coordinator,
    prepare_git,
    reservation_state,
)
from tests.integration.test_leases import Verifier
from tests.integration.test_lifecycle import OwnedRunner
from tests.unit.test_quota_policy import bounds, telemetry, usage
from tests.unit.test_worktree_handoffs import git


def install_synthetic_boundary(
    lifecycle: CorrectionLifecycle,
    runner: OwnedRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> Counter[str]:
    scheduler = lifecycle.scheduler
    evaluate, audit, check_quota = scheduler._evaluate, scheduler._event, scheduler.quota.check_job
    starts: Counter[str] = Counter()

    def synthetic_quota(job_id: UUID, snapshot: QuotaSnapshot | None, _: Any, **kwargs: Any) -> Any:
        return check_quota(job_id, snapshot, bounds(snapshot) if snapshot else None, **kwargs)

    def evaluate_synthetic(*args: Any) -> Any:
        reasons, funding, quota = evaluate(*args)
        if funding is None or funding.dispatch_enabled:
            raise AssertionError("This fixture must use the production funding denial")
        return (
            tuple(r for r in reasons if r != "funding_capability_gap"),
            SimpleNamespace(dispatch_enabled=True),
            quota,
        )

    async def attach(request: ExecutionRequest) -> Any:
        starts[request.issue_id] += 1
        return runner.attach(request)

    def synthetic_audit(
        claim: Any,
        request: ExecutionRequest,
        operation: str,
        started: float,
        reasons: tuple[str, ...],
        _funding: Any = None,
        quota: Any = None,
    ) -> Any:
        return audit(claim, request, operation, started, reasons, quota=quota)

    monkeypatch.setattr(scheduler.quota, "check_job", synthetic_quota)
    monkeypatch.setattr(scheduler, "_evaluate", evaluate_synthetic)
    monkeypatch.setattr(scheduler, "_event", synthetic_audit)
    monkeypatch.setattr(scheduler, "continue_owned", AsyncMock())
    monkeypatch.setattr(runner, "start", attach)
    return starts


def fresh_evidence(env: Env, context: PacketContext) -> BoundaryEvidence:
    packet, attempt = context.packet, context.attempt
    now = env.auth.current_time()
    return BoundaryEvidence(
        quality=QualityEvidence(
            attempt_id=attempt.attempt_id,
            scope_hash=packet.scope_hash,
            base_sha=packet.base_sha,
            model=attempt.model,
            reasoning=attempt.reasoning,
            accepted=True,
            observed_at=now,
            valid_until=now + timedelta(seconds=25),
        ),
        quota=telemetry(now),
    )


def failure_receipt(
    env: Env,
    lifecycle: CorrectionLifecycle,
    runner: OwnedRunner,
    context: PacketContext,
    state: Lifecycle,
    *,
    outcome: Literal["failed", "timed_out", "cancelled"] = "failed",
) -> Lifecycle:
    report = DEVHandoff(
        context=HandoffContext.from_packet(context.packet),
        outcome=outcome,
        candidate_sha=None,
        changed_files=(),
        validations=(),
        evidence=(),
        checkpoint=None,
        blockers=("synthetic failure",),
        limitations=(),
        reported_model=None,
        reported_reasoning=None,
        measured_seconds=None,
    )
    attempt_id = context.attempt.attempt_id
    handle = runner.handles[attempt_id]
    runner.output(handle, report)
    now = env.auth.current_time()
    runner.results[attempt_id] = runner.results[attempt_id].model_copy(
        update={"started_at": now, "ended_at": now}
    )
    receipt = asyncio.run(lifecycle.handoffs.accept_dev(handle, report))
    return lifecycle.submit_dev(state.lifecycle_id, state.version, uuid4(), receipt.record_id)


@pytest.mark.parametrize("quota_pause", [False, True])
def test_failed_task_recovery_isolates_dependencies_and_starts_independent_work_once(
    queue_engine: Engine,
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
    quota_pause: bool,
) -> None:
    git(tmp_path, "init", "-b", "develop")
    git(tmp_path, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
    git(tmp_path, "commit", "--allow-empty", "-m", "approved anchor")
    with authorized_env(
        queue_engine, monkeypatch, base_sha=git(tmp_path, "rev-parse", "HEAD")
    ) as env:
        coordinator = git_coordinator(env, tmp_path)
        remote = LinearRemote(env, PostgresSyncCheckpointStore(env.engine))
        coordinator.intake = LinearIntakeAdapter(
            ReadRemote(remote), BatchIntakeAuthority(env.store), env.auth.current_time
        )
        coordinator.sync = LinearSyncAdapter(remote, remote, env.auth.current_time, remote.durable)
        env.run = coordinator.open(env.id)
        first, dependent, independent = env.proposal.tasks
        env.run = coordinator.select(env.id)
        assert env.run.active_issue == first.identity.identifier
        context, runner = prepare_git(
            env, coordinator, tmp_path, tmp_path_factory, prepare_attempt=False
        )
        lifecycle = coordinator.lifecycle
        starts = install_synthetic_boundary(lifecycle, runner, monkeypatch)
        lifecycle_id = uuid4()
        coordinator.prepare(env.id, lifecycle_id, context)
        asyncio.run(
            coordinator.dispatch(env.id, context.attempt.attempt_id, fresh_evidence(env, context))
        )
        pending = failure_receipt(
            env, lifecycle, runner, context, lifecycle.store.get(lifecycle_id)
        )
        assert pending.phase == "RECONCILING"
        verification = uuid4()
        with pytest.raises(LeaseRejected, match="stop_verification"):
            coordinator.reconcile_attempt(
                env.id,
                lifecycle_id,
                uuid4(),
                verification,
                verifier=Verifier(env.engine, verification, process_stopped=False),
            )
        with env.engine.connect() as c:
            assert (
                c.scalar(select(execution_slot.c.active_attempt_id)) == context.attempt.attempt_id
            )
        with pytest.raises(BatchRejected):
            coordinator.select(env.id)
        coordinator.reconcile_attempt(
            env.id, lifecycle_id, uuid4(), verification, verifier=Verifier(env.engine, verification)
        )
        retry = lifecycle.store.get(lifecycle_id)
        assert retry.phase == "CORRECTION" and retry.corrections == 1

        second = env.packet_context(round_number=1)
        coordinator.prepare(env.id, lifecycle_id, second, retry.version)
        asyncio.run(
            coordinator.dispatch(env.id, second.attempt.attempt_id, fresh_evidence(env, second))
        )
        pending = failure_receipt(env, lifecycle, runner, second, lifecycle.store.get(lifecycle_id))
        verification, stop_event = uuid4(), uuid4()

        def crash(_conn: Any, _cursor: Any, statement: str, *_: Any) -> None:
            if statement.startswith("INSERT INTO orchestration.lifecycle_events"):
                raise RuntimeError("synthetic crash after exact stop")

        event.listen(env.engine, "before_cursor_execute", crash)
        try:
            with pytest.raises(RuntimeError, match="after exact stop"):
                coordinator.reconcile_attempt(
                    env.id,
                    lifecycle_id,
                    stop_event,
                    verification,
                    verifier=Verifier(env.engine, verification),
                )
        finally:
            event.remove(env.engine, "before_cursor_execute", crash)
        assert lifecycle.store.get(lifecycle_id) == pending
        with pytest.raises(BatchRejected):
            coordinator.select(env.id)

        grant = SyncGrant(
            manifest=env.run.reference,
            identity=first.identity,
            project_id=env.proposal.project_id,
            repository=env.proposal.repository,
            valid_from=env.proposal.valid_from,
            expires_at=env.proposal.expires_at,
            allow_sync=True,
            approved_content_sha256=first.content_sha256,
            issue_content_rule=env.proposal.issue_content_rule,
        )
        projection = IssueProjection(
            revision=1,
            stage="paused",
            attempts=tuple(
                AttemptRecord(
                    attempt_id=str(item.attempt.attempt_id),
                    revision=1,
                    role="DEV",
                    correction=item.attempt.correction_round,
                    base_sha=item.packet.base_sha,
                    outcome="failed",
                )
                for item in (context, second)
            ),
        )
        env.engine.dispose()
        store = PostgresBatchStore(env.engine)
        lifecycle = CorrectionLifecycle(
            PostgresLifecycleStore(env.engine),
            lifecycle.handoffs,
            lifecycle.scheduler,
            lifecycle.ci,
            lifecycle.required_checks,
        )
        restarted = BatchCoordinator(
            store,
            coordinator.branches,
            LinearIntakeAdapter(
                ReadRemote(remote), BatchIntakeAuthority(store), env.auth.current_time
            ),
            lifecycle,
            coordinator.sync,
            coordinator.ci,
        )
        with pytest.raises(SyncConflict, match="authority"):
            restarted.reconcile_attempt(env.id, lifecycle_id, stop_event, uuid4())
        held = store.get(env.id)
        assert (held.active_issue, held.sync_pending, held.reserved_seconds) == (
            None,
            first.identity.identifier,
            1200,
        )
        assert len(held.failures) == 1 and not held.completed and not held.operations
        assert held.failures[0].verification_id == verification
        with pytest.raises(BatchRejected):
            restarted.select(env.id)

        remote.current_projection = AuthorizedIssueProjection(grant=grant, projection=projection)
        remote.failure = "lost_ack"
        with pytest.raises(ConnectionError):
            restarted.recover_failure(env.id, lifecycle_id)
        assert len(remote.writes) == 1 and remote.view.status == "In Progress"
        assert store.get(env.id) == held
        with pytest.raises(BatchRejected):
            restarted.select(env.id)

        env.engine.dispose()
        remote.failure = ""
        remote.durable = PostgresSyncCheckpointStore(env.engine)
        restarted.sync = LinearSyncAdapter(remote, remote, env.auth.current_time, remote.durable)
        resumed = restarted.recover_failure(env.id, lifecycle_id)
        assert resumed.sync_pending is None and resumed.version == held.version + 1
        assert resumed.failures == held.failures and resumed.reserved_seconds == 1200
        assert restarted.recover_failure(env.id, lifecycle_id) == resumed
        assert len(remote.writes) == 1
        with pytest.raises(BatchRejected, match="no currently eligible approved task"):
            store.select(
                env.id, resumed.version, (dependent.identity.identifier,), resumed.head_sha
            )
        observed = restarted.events_after(env.id, held.version - 1)
        assert observed == (held, resumed)
        assert restarted.events_after(env.id, resumed.version) == ()
        assert reconnect(env, restarted, monkeypatch, remote) == 200
        env.run = restarted.select(env.id)
        assert env.run.active_issue == independent.identity.identifier
        third = env.packet_context()
        independent_lifecycle = uuid4()
        restarted.prepare(env.id, independent_lifecycle, third)
        original = remote.issues[independent.identity.id]
        remote.issues[independent.identity.id] = original.model_copy(
            update={"dependencies": (IssueIdentity(id=uuid4(), identifier="LLM-901"),)}
        )
        before = reservation_state(env.engine)
        with pytest.raises(IntakeRejected, match="dependency snapshot changed"):
            asyncio.run(
                restarted.dispatch(env.id, third.attempt.attempt_id, fresh_evidence(env, third))
            )
        assert reservation_state(env.engine) == before
        remote.issues[independent.identity.id] = original
        if quota_pause:
            now = env.auth.current_time()
            reset = now + timedelta(seconds=4)
            snapshot = usage(telemetry(now), primary=100)
            snapshot = snapshot.model_copy(
                update={
                    "windows": tuple(
                        w.model_copy(update={"resets_at": reset})
                        if w.scope.endswith("/primary")
                        else w
                        for w in snapshot.windows
                    )
                }
            )
            evidence = fresh_evidence(env, third).model_copy(update={"quota": snapshot})
            denied = asyncio.run(restarted.dispatch(env.id, third.attempt.attempt_id, evidence))
            assert denied.reasons == ("quota_quota_exhausted",)
            assert not starts[independent.identity.identifier]
            assert store.get(env.id).reserved_seconds == 1800
            verification = uuid4()
            with pytest.raises(LeaseRejected, match="trusted_reconciliation_required"):
                lifecycle.recover_preparation(third.attempt.attempt_id, verification)
            lifecycle.recover_preparation(
                third.attempt.attempt_id, verification, Verifier(env.engine, verification)
            )
            time.sleep(max(0, (reset - env.auth.current_time()).total_seconds()) + 0.05)
            env.run = store.get(env.id)
            third = env.packet_context()
            restarted.prepare(env.id, independent_lifecycle, third)
        else:
            active = store.get(env.id)
            deferred = store.checkpoint(env.id, active.version, None, "synthetic batch hold")
            frozen = reservation_state(env.engine)
            with pytest.raises(BatchRejected, match="current synchronized selected"):
                asyncio.run(
                    restarted.dispatch(env.id, third.attempt.attempt_id, fresh_evidence(env, third))
                )
            assert reservation_state(env.engine) == frozen
            store.resume(env.id, deferred.version, active.head_sha)
        asyncio.run(
            restarted.dispatch(env.id, third.attempt.attempt_id, fresh_evidence(env, third))
        )
        assert [starts[t.identity.identifier] for t in (first, dependent, independent)] == [2, 0, 1]
        assert store.get(env.id).reserved_seconds == (2400 if quota_pause else 1800)
        ledger = reservation_state(env.engine)
        assert restarted.recover_failure(env.id, lifecycle_id) == store.get(env.id)
        assert reservation_state(env.engine) == ledger and len(remote.writes) == 1
        with env.engine.connect() as c:
            assert c.scalar(select(credit_reservations.c.reservation_id)) is None
            assert c.scalar(select(credit_settlements.c.reservation_id)) is None


def test_stale_selection_defers_without_releasing_work(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    git(tmp_path, "init", "-b", "develop")
    git(tmp_path, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
    git(tmp_path, "commit", "--allow-empty", "-m", "approved anchor")
    with authorized_env(
        queue_engine, monkeypatch, base_sha=git(tmp_path, "rev-parse", "HEAD")
    ) as env:
        coordinator = git_coordinator(env, tmp_path)
        remote = LinearRemote(env, PostgresSyncCheckpointStore(env.engine))
        coordinator.intake = LinearIntakeAdapter(
            ReadRemote(remote), BatchIntakeAuthority(env.store), env.auth.current_time
        )
        coordinator.sync = LinearSyncAdapter(remote, remote, env.auth.current_time, remote.durable)
        coordinator.open(env.id)
        selected = coordinator.select(env.id)
        assert selected.active_issue == env.proposal.tasks[0].identity.identifier
        remote.view = remote.view.model_copy(update={"description": remote.view.description + " "})
        with pytest.raises(SyncConflict):
            coordinator.enqueue(env.id, "DEV", uuid4(), 300)
        deferred = coordinator.defer_stale_selection(env.id)
        assert deferred.state == "DEFERRED" and deferred.active_issue == selected.active_issue
        assert deferred.reason == "selection_revalidation_failed"
        assert not deferred.failures and deferred.reserved_seconds == selected.reserved_seconds
        assert not remote.writes
        with pytest.raises(BatchRejected):
            coordinator.select(env.id)


def test_revocation_after_creation_intent_preserves_scoped_branch_and_blocks_ready(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    git(tmp_path, "init", "-b", "develop")
    git(tmp_path, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
    git(tmp_path, "commit", "--allow-empty", "-m", "approved anchor")
    anchor = git(tmp_path, "rev-parse", "HEAD")
    with authorized_env(queue_engine, monkeypatch, base_sha=anchor) as env:
        coordinator = git_coordinator(env, tmp_path)
        ensure = coordinator.branches.ensure

        def revoke(branch: str, sha: str) -> str:
            env.auth.revoke(env.manifest.approval_id)
            return ensure(branch, sha)

        monkeypatch.setattr(coordinator.branches, "ensure", revoke)
        with pytest.raises(BatchRejected, match="authority"):
            coordinator.open(env.id)
        run = env.store.get(env.id)
        assert run.state == "PREPARING" and run.reserved_seconds == 0
        assert coordinator.branches.head(run.branch) == anchor
        before = reservation_state(env.engine)
        with pytest.raises(BatchRejected, match="authority"):
            coordinator.open(env.id)
        assert reservation_state(env.engine) == before
        assert coordinator.branches.head(run.branch) == anchor
