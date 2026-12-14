"""Verify stopped attempts before publishing a failed task or starting independent work."""

import asyncio
import time
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, select

from orchestrator.application.batch import BatchCoordinator
from orchestrator.application.lifecycle import CorrectionLifecycle
from orchestrator.application.linear_sync import SyncConflict
from orchestrator.application.worktree_handoffs import PacketContext
from orchestrator.domain.authorization import AuthorizationDenied
from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.handoffs import DEVHandoff, HandoffContext, REVHandoff, ReviewFinding
from orchestrator.domain.jobs import LeaseRejected
from orchestrator.domain.lifecycle import CIEvidence, Lifecycle, LifecycleRejected
from orchestrator.domain.linear_sync import (
    AttemptRecord,
    AuthorizedIssueProjection,
    IssueProjection,
    SyncGrant,
)
from orchestrator.domain.policy import ReviewTarget
from orchestrator.integrations.batch import BatchIntakeAuthority
from orchestrator.integrations.linear_intake import LinearIntakeAdapter
from orchestrator.integrations.linear_sync import LinearSyncAdapter
from orchestrator.persistence.authorization_tables import authorized_attempts
from orchestrator.persistence.batch import PostgresBatchStore
from orchestrator.persistence.batch_tables import batch_attempts
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.queue_tables import execution_slot
from orchestrator.persistence.sync_checkpoints import PostgresSyncCheckpointStore
from tests.integration.test_batch_execution_logs import LinearRemote, ReadRemote
from tests.integration.test_batch_execution_logs import clear_checkpoint as clear_checkpoint
from tests.integration.test_batch_recovery import (
    failure_receipt,
    fresh_evidence,
    install_synthetic_boundary,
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
from tests.unit.test_quota_policy import telemetry, usage
from tests.unit.test_worktree_handoffs import evidence, git, validation


@dataclass
class RecoveryCase:
    env: Env
    coordinator: BatchCoordinator
    remote: LinearRemote
    initial: PacketContext
    runner: OwnedRunner
    starts: Counter[str]
    lifecycle_id: UUID

    def restart(self) -> None:
        self.env.engine.dispose()
        old = self.coordinator
        store = PostgresBatchStore(self.env.engine)
        lifecycle = CorrectionLifecycle(
            PostgresLifecycleStore(store.engine),
            old.lifecycle.handoffs,
            old.lifecycle.scheduler,
            old.lifecycle.ci,
            old.lifecycle.required_checks,
        )
        self.remote.durable = PostgresSyncCheckpointStore(store.engine)
        self.coordinator = BatchCoordinator(
            store,
            old.branches,
            LinearIntakeAdapter(
                ReadRemote(self.remote), BatchIntakeAuthority(store), self.env.auth.current_time
            ),
            lifecycle,
            LinearSyncAdapter(
                self.remote, self.remote, self.env.auth.current_time, self.remote.durable
            ),
            old.ci,
        )

    def start(
        self, context: PacketContext, version: int = 0, lifecycle_id: UUID | None = None
    ) -> Lifecycle:
        coordinator = self.coordinator
        lifecycle_id = lifecycle_id or self.lifecycle_id
        coordinator.prepare(self.env.id, lifecycle_id, context, version)
        boundary = fresh_evidence(self.env, context)
        if context.attempt.review_target is not None:
            assert boundary.quality is not None
            boundary = boundary.model_copy(
                update={
                    "quality": boundary.quality.model_copy(
                        update={"base_sha": context.attempt.review_target.head_sha}
                    )
                }
            )
        asyncio.run(coordinator.dispatch(self.env.id, context.attempt.attempt_id, boundary))
        return coordinator.lifecycle.store.get(lifecycle_id)

    def settle(self) -> None:
        verification = uuid4()
        self.coordinator.reconcile_attempt(
            self.env.id,
            self.lifecycle_id,
            uuid4(),
            verification,
            verifier=Verifier(self.env.engine, verification),
        )

    def retry(self, *, seconds: float = 600) -> tuple[PacketContext, int]:
        state = self.start(self.initial)
        failure_receipt(self.env, self.coordinator.lifecycle, self.runner, self.initial, state)
        self.settle()
        state = self.coordinator.lifecycle.store.get(self.lifecycle_id)
        assert state.phase == "CORRECTION" and state.corrections == 1
        return (
            self.env.packet_context(coordinator=self.coordinator, round_number=1, seconds=seconds),
            state.version,
        )

    def publish(self, *rows: AttemptRecord) -> AuthorizedIssueProjection:
        task = self.env.proposal.tasks[0]
        result = AuthorizedIssueProjection(
            grant=SyncGrant(
                manifest=self.env.run.reference,
                identity=task.identity,
                project_id=self.env.proposal.project_id,
                repository=self.env.proposal.repository,
                valid_from=self.env.proposal.valid_from,
                expires_at=self.env.proposal.expires_at,
                allow_sync=True,
                approved_content_sha256=task.content_sha256,
                issue_content_rule=self.env.proposal.issue_content_rule,
            ),
            projection=IssueProjection(revision=1, stage="paused", attempts=rows),
        )
        self.remote.current_projection = result
        return result

    def recover(self) -> None:
        self.coordinator.recover_failure(self.env.id, self.lifecycle_id)

    def assert_counts(self, expected: tuple[int, int, int]) -> None:
        assert (
            tuple(self.starts[t.identity.identifier] for t in self.env.proposal.tasks) == expected
        )

    def start_independent(self) -> None:
        self.env.run = self.coordinator.select(self.env.id)
        assert self.env.run.active_issue == self.env.proposal.tasks[2].identity.identifier
        context = self.env.packet_context(coordinator=self.coordinator)
        self.start(context, lifecycle_id=uuid4())

    def accept_dev_success(self, context: PacketContext, state: Lifecycle) -> str:
        lifecycle = self.coordinator.lifecycle
        attempt = context.attempt.attempt_id
        path = Path(lifecycle.store.get_preparation(attempt).worktree.path)
        (path / "change.txt").write_text("disposable candidate\n")
        git(path, "add", "change.txt")
        git(path, "commit", "-m", "LLM-101 synthetic candidate")
        sha = git(path, "rev-parse", "HEAD")
        report = DEVHandoff(
            context=HandoffContext.from_packet(context.packet),
            outcome="completed",
            candidate_sha=sha,
            changed_files=("change.txt",),
            validations=(validation(),),
            evidence=(evidence(),),
            checkpoint=None,
            blockers=(),
            limitations=(),
            reported_model=None,
            reported_reasoning=None,
            measured_seconds=None,
        )
        handle = self.runner.handles[attempt]
        self.runner.output(handle, report)
        now = self.env.auth.current_time()
        self.runner.results[attempt] = self.runner.results[attempt].model_copy(
            update={"started_at": now, "ended_at": now}
        )
        receipt = asyncio.run(lifecycle.handoffs.accept_dev(handle, report))
        lifecycle.submit_dev(state.lifecycle_id, state.version, uuid4(), receipt.record_id)
        return sha

    def successful_dev(self, context: PacketContext, state: Lifecycle) -> str:
        sha = self.accept_dev_success(context, state)
        self.settle()
        assert self.coordinator.lifecycle.store.get(state.lifecycle_id).phase == "CI"
        assert isinstance(self.coordinator.ci, Mock)
        self.coordinator.ci.observe.return_value = CIEvidence(
            head_sha=sha,
            base_sha=context.packet.base_sha,
            run_id="synthetic-quality",
            observed_at=self.env.auth.current_time(),
            checks={"quality": "success"},
        )
        return sha


def row(
    context: PacketContext, outcome: str = "failed", *, unregistered: bool = False
) -> AttemptRecord:
    return AttemptRecord.model_validate(
        {
            "attempt_id": str(context.attempt.attempt_id),
            "revision": 1,
            "role": context.attempt.role,
            "operation": "preparation" if unregistered else "attempt",
            "correction": context.attempt.correction_round,
            "base_sha": context.packet.base_sha,
            "outcome": outcome,
        }
    )


@pytest.fixture
def recovery_case(
    queue_engine: Engine,
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[RecoveryCase]:
    git(tmp_path, "init", "-b", "develop")
    git(tmp_path, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
    git(tmp_path, "commit", "--allow-empty", "-m", "disposable anchor")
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
        env.run = coordinator.select(env.id)
        initial, runner = prepare_git(
            env,
            coordinator,
            tmp_path,
            tmp_path_factory,
            prepare_attempt=False,
            enqueue_through_coordinator=True,
        )
        starts = install_synthetic_boundary(coordinator.lifecycle, runner, monkeypatch)
        assert env.manifest.pilot_attempt_limit == 2
        yield RecoveryCase(env, coordinator, remote, initial, runner, starts, uuid4())


@pytest.mark.parametrize("change", ["missing", "passed", "merge"])
def test_failure_publication_requires_all_stopped_attempts(
    recovery_case: RecoveryCase, change: str
) -> None:
    case = recovery_case
    retry, version = case.retry()
    state = case.start(retry, version)
    failure_receipt(case.env, case.coordinator.lifecycle, case.runner, retry, state)
    with pytest.raises(SyncConflict):
        case.settle()
    case.restart()
    first, last = row(case.initial), row(retry)
    good = (
        first,
        last,
        first.model_copy(update={"attempt_id": "unrelated-history", "role": "SUP"}),
    )
    invalid = {
        "missing": (last,),
        "passed": (row(case.initial, "passed"), last),
        "merge": (first, last.model_copy(update={"merge_sha": "a" * 40})),
    }[change]
    hold = reservation_state(case.env.engine)
    case.publish(*invalid)
    with pytest.raises(SyncConflict, match="attempt history"):
        case.recover()
    assert not case.remote.writes
    with pytest.raises(BatchRejected):
        case.coordinator.select(case.env.id)
    assert reservation_state(case.env.engine) == hold
    case.assert_counts((2, 0, 0))
    projection = case.publish(*good)
    case.remote.failure = "lost_ack"
    with pytest.raises(ConnectionError):
        case.recover()
    case.restart()
    case.remote.failure = ""
    case.publish(*invalid)
    with pytest.raises(SyncConflict):
        case.recover()
    assert case.coordinator.store.get(case.env.id).sync_pending
    case.remote.current_projection = projection
    case.recover()
    case.recover()
    assert len(case.remote.writes) == 1 and "unrelated-history" in case.remote.view.description
    case.publish(*invalid)
    with pytest.raises(SyncConflict):
        case.coordinator.select(case.env.id)
    case.remote.current_projection = projection
    case.start_independent()
    case.assert_counts((2, 0, 1))


@pytest.mark.parametrize("denial", ["initial", "retry", "quota-at-cap"])
def test_denied_preparation_requires_its_own_stop_and_log(
    recovery_case: RecoveryCase, denial: str
) -> None:
    case = recovery_case
    env, coordinator = case.env, case.coordinator
    context, version = (case.initial, 0) if denial == "initial" else case.retry()
    attempt = context.attempt.attempt_id
    coordinator.prepare(env.id, case.lifecycle_id, context, version)
    boundary = fresh_evidence(env, context)
    reset = None
    if denial == "quota-at-cap":
        now = env.auth.current_time()
        reset = now + timedelta(seconds=4)
        quota = usage(telemetry(now), primary=100)
        quota = quota.model_copy(
            update={
                "windows": tuple(
                    item.model_copy(update={"resets_at": reset})
                    if item.scope.endswith("/primary")
                    else item
                    for item in quota.windows
                )
            }
        )
        boundary = boundary.model_copy(update={"quota": quota})
    else:
        boundary = boundary.model_copy(update={"quality": None})
    result = asyncio.run(coordinator.dispatch(env.id, attempt, boundary))
    assert result.action == "blocked"
    if reset is not None:
        assert result.reasons == ("quota_quota_exhausted",)
    verification = uuid4()
    holds = reservation_state(env.engine)[batch_attempts.fullname]
    with pytest.raises(LeaseRejected, match="stop_verification"):
        coordinator.recover_preparation(
            env.id,
            attempt,
            verification,
            verifier=Verifier(env.engine, verification, process_stopped=False),
        )
    with env.engine.connect() as connection:
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) == attempt
    earlier = () if denial == "initial" else (row(case.initial),)
    case.publish(*earlier)
    case.restart()
    with pytest.raises(SyncConflict, match="attempt history"):
        case.coordinator.recover_preparation(
            env.id, attempt, verification, verifier=Verifier(env.engine, verification)
        )
    run = case.coordinator.store.get(env.id)
    (failure,) = run.failures
    assert (
        failure.attempt_id,
        failure.verification_id,
        failure.correction,
        failure.registered,
    ) == (
        attempt,
        verification,
        context.attempt.correction_round,
        False,
    )
    assert run.sync_pending == context.task.issue_id and run.active_issue is None
    if denial == "initial":
        assert case.coordinator.lifecycle.store.find(env.id, context.task.issue_id) is None
    assert (
        "allowance_exhausted" if denial == "quota-at-cap" else "startup_denied"
    ) in failure.reason
    assert not case.remote.writes
    assert reservation_state(env.engine)[batch_attempts.fullname] == holds
    case.assert_counts((len(earlier), 0, 0))
    wrong = uuid4()
    with pytest.raises(LifecycleRejected, match="verification_changed"):
        case.coordinator.recover_preparation(
            env.id, attempt, wrong, verifier=Verifier(env.engine, wrong)
        )
    if reset is not None:
        time.sleep(max(0, (reset - env.auth.current_time()).total_seconds()) + 0.05)
    with pytest.raises(BatchRejected):
        case.coordinator.enqueue(env.id, "DEV", uuid4(), 600)
    case.publish(*earlier, row(context, "interrupted", unregistered=True))
    case.remote.failure = "lost_ack"
    with pytest.raises(ConnectionError):
        case.recover()
    case.restart()
    case.remote.failure = ""
    case.recover()
    case.recover()
    assert len(case.remote.writes) == 1
    case.start_independent()
    case.assert_counts((len(earlier), 0, 1))


def test_interrupted_retry_with_no_runner_report_can_be_isolated(
    recovery_case: RecoveryCase,
) -> None:
    case = recovery_case
    retry, version = case.retry()
    state = case.start(retry, version)
    case.coordinator.lifecycle.interrupt(state.lifecycle_id, state.version, uuid4())
    verification = uuid4()
    with pytest.raises(LeaseRejected, match="reconciliation_required"):
        case.coordinator.reconcile_attempt(case.env.id, state.lifecycle_id, uuid4(), verification)
    with pytest.raises(LeaseRejected, match="stop_verification"):
        case.coordinator.reconcile_attempt(
            case.env.id,
            state.lifecycle_id,
            uuid4(),
            verification,
            verifier=Verifier(case.env.engine, verification, execution_ref="different/runner"),
        )
    case.restart()
    with pytest.raises(SyncConflict):
        case.coordinator.reconcile_attempt(
            case.env.id,
            state.lifecycle_id,
            uuid4(),
            verification,
            verifier=Verifier(case.env.engine, verification),
        )
    run = case.coordinator.store.get(case.env.id)
    (failure,) = run.failures
    stopped = case.coordinator.lifecycle.scheduler.queue.get_attempt(retry.attempt.attempt_id)
    assert (
        stopped is not None and stopped.reported_outcome is None and stopped.state == "interrupted"
    )
    assert failure.outcome == "interrupted" and failure.verification_id == verification
    assert run.sync_pending == retry.task.issue_id and run.active_issue is None
    assert run.reserved_seconds == 1200
    case.assert_counts((2, 0, 0))
    wrong = uuid4()
    with pytest.raises(BatchRejected, match="stop verification changed"):
        case.coordinator.reconcile_attempt(
            case.env.id,
            state.lifecycle_id,
            uuid4(),
            wrong,
            verifier=Verifier(case.env.engine, wrong),
        )
    case.publish(row(case.initial), row(retry, "interrupted"))
    case.remote.failure = "lost_ack"
    with pytest.raises(ConnectionError):
        case.recover()
    case.restart()
    case.remote.failure = ""
    case.recover()
    case.recover()
    assert len(case.remote.writes) == 1
    case.start_independent()
    case.assert_counts((2, 0, 1))


def test_green_ci_cannot_request_review_after_last_attempt(recovery_case: RecoveryCase) -> None:
    case = recovery_case
    retry, version = case.retry()
    state = case.start(retry, version)
    sha = case.successful_dev(retry, state)
    with pytest.raises(SyncConflict):
        case.coordinator.check_task_ci(case.env.id, state.lifecycle_id, uuid4())
    case.restart()
    failed = case.coordinator.lifecycle.store.get(state.lifecycle_id)
    assert failed.phase == "FAILED" and failed.candidate_sha == sha
    assert failed.reason == "independent_review_allowance_exhausted"
    run = case.coordinator.store.get(case.env.id)
    assert run.sync_pending == retry.task.issue_id and not run.operations
    assert git(Path(failed.session.worktree.path), "rev-parse", "HEAD") == sha
    case.assert_counts((2, 0, 0))
    for role in ("DEV", "REV"):
        with pytest.raises(BatchRejected):
            case.coordinator.enqueue(case.env.id, role, uuid4(), 600)
    case.publish(
        row(case.initial), row(retry, "passed").model_copy(update={"candidate_sha": "f" * 40})
    )
    with pytest.raises(SyncConflict, match="attempt history"):
        case.recover()
    assert not case.remote.writes
    case.publish(row(case.initial), row(retry, "passed"))
    case.recover()
    case.start_independent()
    case.assert_counts((2, 0, 1))


@pytest.mark.parametrize("outcome", ["changes_required", "failed", "passed"])
def test_failure_history_retains_verified_review_verdict(
    recovery_case: RecoveryCase, outcome: str
) -> None:
    case = recovery_case
    initial = case.initial
    state = case.start(initial)
    sha = case.successful_dev(initial, state)
    case.coordinator.check_task_ci(case.env.id, state.lifecycle_id, uuid4())
    lifecycle = case.coordinator.lifecycle
    ready = lifecycle.store.get(state.lifecycle_id)
    assert ready.phase == "READY_REV" and ready.dev_record_id is not None
    rev = case.env.packet_context(
        coordinator=case.coordinator,
        review=ReviewTarget(
            implementation_attempt_id=initial.attempt.attempt_id,
            implementation_session_id=initial.attempt.session_id,
            head_sha=sha,
            base_sha=initial.packet.base_sha,
        ),
    )
    state = case.start(rev, ready.version)
    report = REVHandoff(
        context=HandoffContext.from_packet(rev.packet),
        reviewed_head_sha=sha,
        reviewed_base_sha=rev.packet.base_sha,
        dev_record_id=ready.dev_record_id,
        verdict="CHANGES_REQUIRED",
        findings=(
            ReviewFinding(
                severity="P1",
                path="change.txt",
                line=1,
                requirement="synthetic requirement",
                reproduction="synthetic case",
                evidence=(evidence(),),
                required_correction="synthetic fix",
            ),
        ),
        validations=(validation(),),
        evidence=(evidence(),),
        blockers=(),
        limitations=(),
    )
    attempt = rev.attempt.attempt_id
    handle = case.runner.handles[attempt]
    case.runner.output(handle, report)
    now = case.env.auth.current_time()
    case.runner.results[attempt] = case.runner.results[attempt].model_copy(
        update={"started_at": now, "ended_at": now}
    )
    receipt = asyncio.run(lifecycle.handoffs.accept_rev(handle, report))
    lifecycle.submit_rev(state.lifecycle_id, state.version, uuid4(), receipt.record_id)
    with pytest.raises(SyncConflict):
        case.settle()
    case.restart()
    (failed,) = case.coordinator.store.get(case.env.id).failures
    assert failed.verdict == "CHANGES_REQUIRED" and failed.outcome == "failed"
    case.publish(row(initial, "passed"), row(rev, outcome))
    if outcome == "changes_required":
        case.recover()
        assert len(case.remote.writes) == 1
    else:
        with pytest.raises(SyncConflict, match="attempt history"):
            case.recover()
        assert not case.remote.writes and case.coordinator.store.get(case.env.id).sync_pending


@pytest.mark.parametrize("prepared", [False, True])
def test_stopped_retry_without_reservation_retains_exact_claim(
    recovery_case: RecoveryCase, prepared: bool
) -> None:
    case = recovery_case
    retry, version = case.retry()
    if prepared:
        case.coordinator.prepare(case.env.id, case.lifecycle_id, retry, version)
    case.restart()
    coordinator, batch_id = case.coordinator, case.env.id
    verification = uuid4()
    verifier = Verifier(case.env.engine, verification)
    if prepared:
        case.publish(row(case.initial))
        with pytest.raises(SyncConflict, match="attempt history"):
            coordinator.recover_preparation(
                batch_id, retry.attempt.attempt_id, verification, verifier=verifier
            )
        (failed,) = coordinator.store.get(batch_id).failures
        assert failed.attempt_id == retry.attempt.attempt_id
        assert failed.verification_id == verification and failed.reserved_seconds is None
        assert coordinator.store.get(batch_id).sync_pending == retry.task.issue_id
        case.publish(row(case.initial), row(retry, "interrupted", unregistered=True))
        case.recover()
        assert len(case.remote.writes) == 1
    else:
        coordinator.lifecycle.scheduler.recover(
            retry.claim.attempt.identity, verification, "interrupted", verifier=verifier
        )
        case.recover()
        run = coordinator.store.get(batch_id)
        assert run.state == "DEFERRED" and run.active_issue == retry.task.issue_id
        assert run.unbound_claim is not None
        assert run.unbound_claim.identity == retry.claim.attempt.identity
        assert run.unbound_claim.verification_id == verification
        assert not run.failures and not case.remote.writes
        with pytest.raises(BatchRejected, match="unbound claim"):
            coordinator.store.resume(batch_id, run.version, run.head_sha)
    assert coordinator.store.get(batch_id).reserved_seconds == 600
    case.assert_counts((1, 0, 0))


def test_prequeued_dev_cannot_charge_the_remaining_review_attempt(
    recovery_case: RecoveryCase,
) -> None:
    case = recovery_case
    env, coordinator = case.env, case.coordinator
    operation = uuid4()
    queued = coordinator.enqueue(env.id, "DEV", operation, 600)
    state = case.start(case.initial)
    assert coordinator.enqueue(env.id, "DEV", operation, 600) == queued
    sha = case.successful_dev(case.initial, state)
    coordinator.check_task_ci(env.id, state.lifecycle_id, uuid4())
    with pytest.raises(BatchRejected, match="role is ineligible"):
        coordinator.enqueue(env.id, "DEV", uuid4(), 600)
    claim = PostgresJobQueue(env.engine).claim("test-no-provider", uuid4())
    assert claim is not None and claim.job.job_id == queued.job_id
    with pytest.raises(AuthorizationDenied, match="role_not_eligible"):
        env.auth.check_attempt(claim.attempt.identity)
    stop = uuid4()
    coordinator.lifecycle.scheduler.recover(
        claim.attempt.identity, stop, "interrupted", verifier=Verifier(env.engine, stop)
    )
    ready = coordinator.lifecycle.store.get(case.lifecycle_id)
    review = env.packet_context(
        coordinator=coordinator,
        review=ReviewTarget(
            implementation_attempt_id=case.initial.attempt.attempt_id,
            implementation_session_id=case.initial.attempt.session_id,
            head_sha=sha,
            base_sha=case.initial.packet.base_sha,
        ),
    )
    assert case.start(review, ready.version).phase == "REV"
    assert coordinator.store.get(env.id).reserved_seconds == 1200
    case.assert_counts((2, 0, 0))


def test_committed_start_without_ack_respects_deferred_hold(
    recovery_case: RecoveryCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = recovery_case
    env, coordinator = case.env, case.coordinator
    retry, version = case.retry()
    attempt_id = retry.attempt.attempt_id
    coordinator.prepare(env.id, case.lifecycle_id, retry, version)
    start_dev = coordinator.lifecycle.start_dev

    def cancel_after_commit(*args: Any, **kwargs: Any) -> None:
        start_dev(*args, **kwargs)
        raise asyncio.CancelledError

    with monkeypatch.context() as patch:
        patch.setattr(coordinator.lifecycle, "start_dev", cancel_after_commit)
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(coordinator.dispatch(env.id, attempt_id, fresh_evidence(env, retry)))
    run = coordinator.store.get(env.id)
    coordinator.store.checkpoint(env.id, run.version, None, "operator hold")
    case.restart()
    coordinator = case.coordinator
    verification = uuid4()
    with pytest.raises(BatchRejected, match="active task"):
        coordinator.recover_preparation(
            env.id, attempt_id, verification, verifier=Verifier(env.engine, verification)
        )
    deferred = coordinator.store.get(env.id)
    assert deferred.state == "DEFERRED" and not deferred.failures
    assert not case.remote.writes and deferred.reserved_seconds == 1200
    coordinator.store.resume(env.id, deferred.version, deferred.head_sha)
    case.publish(row(case.initial), row(retry, "interrupted"))
    case.recover()
    (settled,) = coordinator.store.get(env.id).failures
    assert settled.registered and settled.attempt_id == attempt_id
    assert settled.verification_id == verification
    assert len(case.remote.writes) == 1
    case.start_independent()
    case.assert_counts((2, 0, 1))


@pytest.mark.parametrize("outcome", ["failed", "timed_out", "cancelled"])
def test_pending_receipt_survives_frozen_lease_and_stale_startup_recovery(
    recovery_case: RecoveryCase, outcome: Literal["failed", "timed_out", "cancelled"]
) -> None:
    case = recovery_case
    retry, version = case.retry()
    state = case.start(retry, version)
    life = case.coordinator.lifecycle
    pending = failure_receipt(case.env, life, case.runner, retry, state, outcome=outcome)
    life.scheduler.leases.require_reconciliation(retry.claim.attempt.identity, "worker_restart")
    case.restart()
    life = case.coordinator.lifecycle
    stop = uuid4()
    with pytest.raises(LifecycleRejected, match="current_lifecycle_reconciliation"):
        case.coordinator.recover_preparation(
            case.env.id, retry.attempt.attempt_id, stop, verifier=Verifier(case.env.engine, stop)
        )
    assert life.store.get(case.lifecycle_id) == pending
    case.publish(row(case.initial), row(retry, outcome))
    case.settle()
    attempt = life.scheduler.queue.get_attempt(retry.attempt.attempt_id)
    assert attempt is not None and attempt.reported_outcome is None and attempt.state == outcome
    (failure,) = case.coordinator.store.get(case.env.id).failures
    assert failure.outcome == outcome and failure.verification_id == attempt.verification_id
    assert len(case.remote.writes) == 1
    case.assert_counts((2, 0, 0))


def test_preparation_fenced_before_recovery_reads_registration(
    recovery_case: RecoveryCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = recovery_case
    env, coordinator = case.env, case.coordinator
    initial = case.initial
    attempt_id = initial.attempt.attempt_id
    coordinator.prepare(env.id, case.lifecycle_id, initial)
    store = coordinator.lifecycle.store
    original = store.find
    observed = False

    def try_registration_after_read(batch_id: UUID, issue_id: str) -> Lifecycle | None:
        nonlocal observed
        state = original(batch_id, issue_id)
        if not observed:
            observed = True
            with pytest.raises((BatchRejected, LifecycleRejected)):
                asyncio.run(coordinator.dispatch(env.id, attempt_id, fresh_evidence(env, initial)))
        return state

    monkeypatch.setattr(store, "find", try_registration_after_read)
    verification = uuid4()
    case.publish()
    with pytest.raises(SyncConflict, match="attempt history"):
        coordinator.recover_preparation(
            env.id, attempt_id, verification, verifier=Verifier(env.engine, verification)
        )
    run = coordinator.store.get(env.id)
    (failure,) = run.failures
    assert observed and failure.attempt_id == attempt_id and not failure.registered
    assert run.reserved_seconds == 0 and not case.remote.writes
    case.assert_counts((0, 0, 0))


@pytest.mark.parametrize("prepared", [False, True])
def test_stopped_initial_claim_blocks_fresh_enqueue_and_prequeued_authorization(
    recovery_case: RecoveryCase, prepared: bool
) -> None:
    case = recovery_case
    env, coordinator, initial = case.env, case.coordinator, case.initial
    key = uuid4()
    queued = coordinator.enqueue(env.id, "DEV", key, 600)
    if prepared:
        coordinator.prepare(env.id, case.lifecycle_id, initial)
    case.restart()
    coordinator = case.coordinator
    stop = uuid4()
    verifier = Verifier(env.engine, stop)
    if prepared:
        coordinator.lifecycle.recover_preparation(initial.attempt.attempt_id, stop, verifier)
    else:
        coordinator.lifecycle.scheduler.recover(
            initial.claim.attempt.identity, stop, "interrupted", verifier=verifier
        )
    case.restart()
    coordinator = case.coordinator
    assert coordinator.enqueue(env.id, "DEV", key, 600) == queued
    with pytest.raises(BatchRejected, match="ineligible"):
        coordinator.enqueue(env.id, "DEV", uuid4(), 600)
    claim = PostgresJobQueue(env.engine).claim("test-no-provider", uuid4())
    assert claim is not None and claim.job.job_id == queued.job_id
    with pytest.raises(AuthorizationDenied, match="role_not_eligible"):
        env.auth.check_attempt(claim.attempt.identity)
    proof = uuid4()
    coordinator.lifecycle.scheduler.recover(
        claim.attempt.identity, proof, "interrupted", verifier=Verifier(env.engine, proof)
    )
    with env.engine.connect() as connection:
        assert list(connection.scalars(select(authorized_attempts.c.attempt_id))) == [
            initial.attempt.attempt_id
        ]
    assert coordinator.store.get(env.id).reserved_seconds == 0
    case.assert_counts((0, 0, 0))
    if prepared:
        case.publish(row(initial, "interrupted", unregistered=True))
        case.recover()
        assert len(case.remote.writes) == 1
        case.start_independent()
        case.assert_counts((0, 0, 1))
    else:
        case.recover()
        run = coordinator.store.get(env.id)
        assert run.state == "DEFERRED" and run.unbound_claim is not None
        assert run.unbound_claim.verification_id == stop and not case.remote.writes


def accept_positive_review(case: RecoveryCase) -> tuple[PacketContext, str]:
    initial = case.initial
    sha = case.successful_dev(initial, case.start(initial))
    case.coordinator.check_task_ci(case.env.id, case.lifecycle_id, uuid4())
    lifecycle = case.coordinator.lifecycle
    ready = lifecycle.store.get(case.lifecycle_id)
    assert ready.dev_record_id is not None
    review = case.env.packet_context(
        coordinator=case.coordinator,
        review=ReviewTarget(
            implementation_attempt_id=initial.attempt.attempt_id,
            implementation_session_id=initial.attempt.session_id,
            head_sha=sha,
            base_sha=initial.packet.base_sha,
        ),
    )
    state = case.start(review, ready.version)
    report = REVHandoff(
        context=HandoffContext.from_packet(review.packet),
        reviewed_head_sha=sha,
        reviewed_base_sha=review.packet.base_sha,
        dev_record_id=ready.dev_record_id,
        verdict="PASS",
        findings=(),
        validations=(validation(),),
        evidence=(evidence(),),
        blockers=(),
        limitations=(),
    )
    attempt = review.attempt.attempt_id
    handle = case.runner.handles[attempt]
    case.runner.output(handle, report)
    now = case.env.auth.current_time()
    case.runner.results[attempt] = case.runner.results[attempt].model_copy(
        update={"started_at": now, "ended_at": now}
    )
    receipt = asyncio.run(lifecycle.handoffs.accept_rev(handle, report))
    lifecycle.submit_rev(state.lifecycle_id, state.version, uuid4(), receipt.record_id)
    return review, sha


@pytest.mark.parametrize(
    ("stage", "cut"),
    [
        ("first", "startup"),
        ("retry", "verified_stop"),
        ("retry", "expiry"),
        ("review", "restart"),
    ],
)
def test_unreportable_positive_receipt_settles_without_success_or_retry(
    recovery_case: RecoveryCase, stage: str, cut: str
) -> None:
    case = recovery_case
    env = case.env
    initial = case.initial
    earlier: tuple[AttemptRecord, ...] = ()
    if stage == "review":
        context, sha = accept_positive_review(case)
        earlier = (row(initial, "passed"),)
    else:
        if stage == "retry":
            context, version = case.retry(seconds=8 if cut == "expiry" else 600)
            earlier = (row(initial),)
        else:
            context, version = initial, 0
        sha = case.accept_dev_success(context, case.start(context, version))
    identity = context.claim.attempt.identity
    life = case.coordinator.lifecycle
    pending = life.store.get(case.lifecycle_id)
    assert pending.has_positive_receipt
    if cut == "expiry":
        time.sleep(
            max(0, (context.attempt.deadline - env.auth.current_time()).total_seconds()) + 0.05
        )
    else:
        life.scheduler.leases.require_reconciliation(identity, "worker_restart")
    stop = uuid4()
    case.restart()
    coordinator = case.coordinator
    case.publish(*earlier)
    if cut == "verified_stop":
        coordinator.lifecycle.scheduler.recover(
            identity, stop, "interrupted", verifier=Verifier(env.engine, stop)
        )
        case.restart()
        with pytest.raises(SyncConflict, match="attempt history"):
            case.recover()
    else:
        with pytest.raises(LeaseRejected, match="stop_verification"):
            coordinator.reconcile_attempt(
                env.id,
                case.lifecycle_id,
                uuid4(),
                stop,
                verifier=Verifier(env.engine, stop, worktree_reconciled=False),
            )
        with env.engine.connect() as connection:
            assert (
                connection.scalar(select(execution_slot.c.active_attempt_id)) == identity.attempt_id
            )
        with pytest.raises(SyncConflict, match="attempt history"):
            if cut == "startup":
                coordinator.recover_preparation(
                    env.id, identity.attempt_id, stop, verifier=Verifier(env.engine, stop)
                )
            else:
                coordinator.reconcile_attempt(
                    env.id, case.lifecycle_id, uuid4(), stop, verifier=Verifier(env.engine, stop)
                )
    run = case.coordinator.store.get(env.id)
    assert run.sync_pending == context.task.issue_id and not run.operations
    failed = case.coordinator.lifecycle.store.get(case.lifecycle_id)
    assert failed.phase == "FAILED" and failed.candidate_sha == sha
    assert failed.dev_record_id == pending.dev_record_id
    assert failed.interrupted_success_verification_id == stop
    stopped = case.coordinator.lifecycle.scheduler.queue.get_attempt(identity.attempt_id)
    assert stopped is not None and stopped.state == "interrupted"
    assert stopped.verification_id == stop and stopped.reported_outcome is None
    assert run.reserved_seconds == (600 if earlier else 0) + context.attempt.time_budget_seconds
    assert not case.remote.writes
    case.assert_counts((len(earlier) + 1, 0, 0))
    case.publish(*earlier, row(context, "interrupted").model_copy(update={"candidate_sha": sha}))
    case.remote.failure = "lost_ack"
    with pytest.raises(ConnectionError):
        case.recover()
    case.restart()
    case.remote.failure = ""
    case.recover()
    case.recover()
    assert len(case.remote.writes) == 1
    case.start_independent()
    case.assert_counts((len(earlier) + 1, 0, 1))


def test_positive_receipt_with_conflicting_verified_stop_defers(
    recovery_case: RecoveryCase,
) -> None:
    case = recovery_case
    initial, env = case.initial, case.env
    state = case.start(initial)
    case.accept_dev_success(initial, state)
    life = case.coordinator.lifecycle
    pending = life.store.get(case.lifecycle_id)
    identity = initial.claim.attempt.identity
    life.scheduler.leases.report_outcome(identity, "failed")
    stop = uuid4()
    life.scheduler.recover(identity, stop, "failed", verifier=Verifier(env.engine, stop))
    case.restart()
    run = case.coordinator.reconcile_attempt(env.id, case.lifecycle_id, uuid4(), stop)
    assert run.state == "DEFERRED" and run.active_issue == initial.task.issue_id
    assert str(stop) in run.reason and run.reserved_seconds == 600
    assert case.coordinator.lifecycle.store.get(case.lifecycle_id) == pending
    assert not run.failures and not case.remote.writes
    case.assert_counts((1, 0, 0))
