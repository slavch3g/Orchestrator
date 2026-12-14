"""Real PostgreSQL concurrency, immutable authority, budget and restart boundaries."""

import asyncio
import subprocess
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from datetime import timedelta
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, Engine, delete, event, insert, select, text
from sqlalchemy.exc import DBAPIError

from orchestrator.application.batch import BatchCoordinator
from orchestrator.application.control import ControlService
from orchestrator.application.lifecycle import CorrectionLifecycle
from orchestrator.application.policy_packets import compile_packet, pin_batch
from orchestrator.application.scheduler import Scheduler
from orchestrator.application.supervisor import plan_evening
from orchestrator.application.worktree_handoffs import PacketContext, WorktreeHandoffs
from orchestrator.domain.authorization import AuthorizationDenied
from orchestrator.domain.batch import BatchRejected, BatchRun
from orchestrator.domain.control import ControlSnapshot
from orchestrator.domain.handoffs import (
    DEVHandoff,
    DEVRecord,
    HandoffContext,
    HandoffRejected,
    WorktreeRecord,
)
from orchestrator.domain.intake import (
    REQUIREMENTS_V1,
    IntakeManifest,
    IntakeTask,
    IssueContentRule,
    LinearIssue,
)
from orchestrator.domain.integration_completion import (
    CleanupProof,
    IntegrationPlan,
    IntegrationRecord,
    MergeProof,
)
from orchestrator.domain.jobs import CheckpointSpec, IdempotencyConflict, JobRecord, LeaseRejected
from orchestrator.domain.lifecycle import (
    CIEvidence,
    Lifecycle,
    LifecycleRejected,
    PreparationIntent,
)
from orchestrator.domain.policy import PacketAttempt, ReviewTarget
from orchestrator.domain.runner import ExecutionRequest
from orchestrator.domain.scheduler import BoundaryEvidence, SchedulerUnavailable
from orchestrator.integrations.batch import GitBatchBranches
from orchestrator.integrations.git_batch import GitBatchStartup
from orchestrator.integrations.git_worktrees import GitWorktrees
from orchestrator.persistence.authorization import PostgresAuthorizationStore
from orchestrator.persistence.authorization_tables import authorized_attempts
from orchestrator.persistence.batch import PostgresBatchStore
from orchestrator.persistence.batch_tables import batch_attempts, batch_events, batch_runs
from orchestrator.persistence.completion_tables import integrations
from orchestrator.persistence.control_events import PostgresControlStore, control_events
from orchestrator.persistence.credits import PostgresCreditStore
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.leases import PostgresLeaseStore
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.lifecycle_tables import preparation_events, preparation_intents
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.quota import PostgresQuotaStore
from orchestrator.persistence.routing import PostgresRoutingAuthority
from orchestrator.persistence.scheduler import PostgresSchedulerJournal
from orchestrator.persistence.worktree_records import FileWorktreeRecords
from orchestrator.policies import load_policy
from tests.integration.test_job_queue import spec
from tests.integration.test_leases import Verifier
from tests.integration.test_lifecycle import OwnedRunner
from tests.unit import test_control_plane, test_supervisor_planning
from tests.unit.test_supervisor_planning import command, prepared_control
from tests.unit.test_worktree_handoffs import evidence, git, validation


class Env:
    def __init__(
        self,
        engine: Engine,
        monkeypatch: pytest.MonkeyPatch,
        *,
        base_sha: str,
        two_tasks: bool = False,
        issue_content_rule: IssueContentRule | None = REQUIREMENTS_V1,
    ) -> None:
        self.engine = engine
        self.auth = PostgresAuthorizationStore(engine)
        now = self.auth.current_time()
        monkeypatch.setattr(test_control_plane, "NOW", now)
        monkeypatch.setattr(test_supervisor_planning, "NOW", now)
        self.c, source, self.proposal = prepared_control(
            base_sha=base_sha, two_tasks=two_tasks, issue_content_rule=issue_content_rule
        )
        self.source = source
        control_store = PostgresControlStore(engine)
        service = self.service = ControlService(
            control_store, self.c.auth, self.c.safety, self.auth.current_time, source
        )
        plan = command("plan", self.proposal)
        approve = command("authorize", self.proposal, 1)
        if issue_content_rule is None:
            # Reconstitute a historical approval through its audit event
            # representation. New proposals use the current control service.
            control_store.transact(
                plan,
                self.c.owner,
                now,
                lambda _: ControlSnapshot(manifest=self.proposal, version=1, state="planned"),
            )
            control_store.transact(
                approve,
                self.c.owner,
                now,
                lambda _: ControlSnapshot(
                    manifest=self.proposal,
                    version=2,
                    state="authorized",
                    approved_by=self.c.owner.subject,
                    approved_at=now,
                    approved_manifest=self.proposal.reference(),
                    approval_id=approve.request_id,
                ),
            )
        else:
            service.execute(self.c.owner, plan)
            service.execute(self.c.owner, approve)
        self.manifest = service.approved_manifest(self.c.owner, self.proposal.batch_id)
        self.auth.approve_manifest(self.manifest)
        self.store = PostgresBatchStore(engine)
        self.id = self.manifest.batch_id
        self.run = self.store.create(self.id)

    def select(self, *eligible: str) -> None:
        self.run = self.store.select(self.id, self.run.version, tuple(eligible), self.run.head_sha)

    def packet_context(
        self,
        seconds: float = 600,
        *,
        review: ReviewTarget | None = None,
        round_number: int = 0,
        coordinator: BatchCoordinator | None = None,
    ) -> PacketContext:
        identifier = self.run.active_issue
        assert identifier is not None
        role = "DEV" if review is None else "REV"
        permission = next(
            t for t in self.manifest.tasks if t.issue_id == identifier and t.role == role
        )
        queue = PostgresJobQueue(self.engine)
        if coordinator is None:
            queue.enqueue(
                spec(
                    issue_id=identifier,
                    batch_id=self.id,
                    manifest_revision=self.manifest.revision,
                    manifest_hash=self.manifest.digest,
                    policy_revision=self.manifest.policy_revision,
                    base_sha=self.run.head_sha,
                    scope_hash=permission.scope_hash,
                    role=role,
                    model="gpt-6.1-sol",
                    max_attempts=permission.max_attempts,
                    time_budget_seconds=seconds,
                )
            )
        else:
            coordinator.enqueue(self.id, role, uuid4(), seconds)
        claim = queue.claim("test-no-provider", uuid4())
        assert claim is not None
        self.auth.check_attempt(claim.attempt.identity)
        proof = PostgresRoutingAuthority(self.engine).current_base(self.id, identifier)
        attempt = PacketAttempt(
            attempt_id=claim.attempt.attempt_id,
            session_id=uuid4(),
            role=role,
            number=claim.attempt.attempt_number,
            correction_round=round_number,
            deadline=claim.attempt.deadline,
            time_budget_seconds=seconds,
            model="gpt-6.1-sol",
            reasoning="xhigh",
            funding_mode="subscription",
            sandbox="workspace-write" if review is None else "read-only",
            policy_pin=pin_batch(self.manifest, load_policy(), proof),
            review_target=review,
        )
        assert self.proposal.supervisor_plan is not None
        task = next(
            t.input.snapshot
            for t in self.proposal.supervisor_plan.ordered_tasks
            if t.input.snapshot.issue_id == identifier
        )
        policy = load_policy()
        packet = compile_packet(
            policy,
            self.manifest,
            claim,
            attempt,
            task,
            self.auth.current_time(),
            lifecycle_round=round_number,
        )
        return PacketContext(policy, self.manifest, claim, attempt, task, packet, round_number)

    def intent(self, seconds: float = 600) -> PreparationIntent:
        context = self.packet_context(seconds)
        packet, attempt = context.packet, context.attempt
        now = self.auth.current_time()
        worktree = WorktreeRecord(
            ownership_id=uuid4(),
            repository=self.manifest.repository,
            issue_id=context.task.issue_id,
            attempt_id=attempt.attempt_id,
            session_id=attempt.session_id,
            role="DEV",
            packet_hash=packet.digest,
            authorized_base_sha=self.run.head_sha,
            checkout_sha=self.run.head_sha,
            path="synthetic-test-worktree",
            branch=context.task.issue_id.lower() + "-test",
            created_at=now,
        )
        intent = PreparationIntent(
            lifecycle_id=uuid4(),
            lifecycle_version=0,
            packet=packet,
            worktree=worktree,
            lease_identity=context.claim.attempt.identity,
            request_hash="a" * 64,
            deadline=context.claim.attempt.deadline,
            remaining_seconds=seconds - 1,
            monotonic_deadline=time.monotonic() + seconds - 1,
            prepared_at=now,
        )
        PostgresLifecycleStore(self.engine).prepare(intent)
        return intent

    def integration(
        self, *, bad: str = "", merge_sha: str = "d" * 40, tree: str = "e" * 40
    ) -> tuple[IntegrationRecord, CIEvidence]:
        assert self.run.active_issue is not None
        operation = uuid4()
        proof = PostgresRoutingAuthority(self.engine).current_base(self.id, self.run.active_issue)
        plan = IntegrationPlan(
            operation_id=operation,
            lifecycle_id=uuid4(),
            lifecycle_version=1,
            policy_pin=pin_batch(self.manifest, load_policy(), proof),
            issue_id=self.run.active_issue,
            kind="issue",
            source=self.run.active_issue.lower() + "-test",
            target=self.run.branch,
            head="c" * 40,
            base=self.run.head_sha,
            pr_number=1,
            route_revision="test-route",
        )
        now = self.auth.current_time()
        merge = MergeProof(
            operation_id=operation,
            pr_number=1,
            source=plan.source,
            target=plan.target,
            head=plan.head,
            base=plan.base,
            merge_sha=merge_sha,
            head_tree=tree,
            merge_tree=tree,
            merge_parent=plan.base,
            target_contains_merge=True,
            observed_at=now,
        )
        if bad == "parent":
            merge = merge.model_copy(update={"merge_parent": "f" * 40})
        record = IntegrationRecord(
            plan=plan,
            version=1,
            phase="done",
            merge_requested=True,
            merge=merge,
            cleanup=CleanupProof(
                remote_absent=True,
                local_absent=True,
                tracking_absent=True,
                target_preserved=True,
                observed_at=now,
            ),
        )
        with self.engine.begin() as c:
            c.execute(
                insert(integrations).values(
                    operation_id=operation,
                    lifecycle_id=plan.lifecycle_id,
                    lifecycle_version=1,
                    source=plan.source,
                    target=plan.target,
                    phase="done",
                    version=1,
                    payload=record.model_dump(mode="json"),
                )
            )
        ci = CIEvidence(
            head_sha=merge.merge_sha,
            base_sha=plan.base,
            run_id="synthetic-parent-CI",
            observed_at=now,
            checks={name: "success" for name in ("quality", "tests (3.12.16)", "tests (3.15)")},
        )
        return record, ci


@contextmanager
def authorized_env(
    engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
    *,
    base_sha: str = "b" * 40,
    two_tasks: bool = False,
    issue_content_rule: IssueContentRule | None = REQUIREMENTS_V1,
) -> Iterator[Env]:
    value = Env(
        engine,
        monkeypatch,
        base_sha=base_sha,
        two_tasks=two_tasks,
        issue_content_rule=issue_content_rule,
    )
    try:
        yield value
    finally:
        with engine.begin() as c:
            assert c.scalar(text("SELECT current_database()")) == "orchestrator_test"
            c.execute(
                text("ALTER TABLE audit.control_events DISABLE TRIGGER preserve_control_events")
            )
            c.execute(delete(control_events).where(control_events.c.batch_id == value.id))
            c.execute(
                text("ALTER TABLE audit.control_events ENABLE TRIGGER preserve_control_events")
            )


@pytest.fixture
def env(queue_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> Iterator[Env]:
    with authorized_env(queue_engine, monkeypatch) as value:
        value.run = value.store.ready(value.id, value.run.version, value.manifest.base_sha)
        yield value


@pytest.fixture
def other_env(env: Env, monkeypatch: pytest.MonkeyPatch) -> Iterator[Env]:
    # Independently authorized, with the same issue set and immutable anchor.
    with authorized_env(env.engine, monkeypatch) as value:
        value.run = value.store.ready(value.id, value.run.version, value.manifest.base_sha)
        yield value


def reservation_state(engine: Engine) -> dict[str, list[str]]:
    """Observe both projections, budget holds, journals and existing lease/preparation."""
    with engine.connect() as c:
        return {
            table.fullname: sorted(repr(dict(row)) for row in c.execute(select(table)).mappings())
            for table in (
                batch_runs,
                batch_attempts,
                batch_events,
                jobs,
                attempts,
                execution_slot,
                preparation_intents,
                preparation_events,
                authorized_attempts,
            )
        }


def git_coordinator(env: Env, repository: Path) -> BatchCoordinator:
    intake, lifecycle = Mock(), Mock()
    intake._current.return_value.tasks = env.proposal.tasks
    intake._current.return_value.issue_content_rule = env.proposal.issue_content_rule

    def observed_issue(_manifest: IntakeManifest, task: IntakeTask) -> LinearIssue:
        issue = env.c.safety.issues[task.identity.id]
        if task.identity.identifier in env.store.get(env.id).completed:
            return issue.model_copy(update={"state": "Done", "state_type": "completed"})
        return issue

    intake.read_approved_issue.side_effect = observed_issue
    lifecycle.handoffs.authoritative_now.side_effect = env.auth.current_time
    return BatchCoordinator(
        PostgresBatchStore(env.engine),
        GitBatchBranches(repository),
        intake,
        lifecycle,
        Mock(),
        Mock(),
    )


@pytest.fixture
def selected_git(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Iterator[tuple[Env, BatchCoordinator]]:
    git(tmp_path, "init", "-b", "develop")
    git(tmp_path, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
    git(tmp_path, "commit", "--allow-empty", "-m", "approved anchor")
    with authorized_env(
        queue_engine, monkeypatch, base_sha=git(tmp_path, "rev-parse", "HEAD")
    ) as env:
        coordinator = git_coordinator(env, tmp_path)
        env.run = coordinator.open(env.id)
        env.select("LLM-101")
        yield env, coordinator


def integrated_git(
    env: Env, coordinator: BatchCoordinator, repository: Path
) -> tuple[IntegrationRecord, CIEvidence]:
    (repository / "accepted.txt").write_text("Reviewed fixture content\n")
    git(repository, "add", "accepted.txt")
    git(repository, "commit", "-m", "verified squash")
    merge = git(repository, "rev-parse", "HEAD")
    assert git(repository, "rev-parse", "HEAD^") == env.run.head_sha
    git(repository, "update-ref", f"refs/heads/{env.run.branch}", merge, env.run.head_sha)
    record, ci = env.integration(merge_sha=merge, tree=git(repository, "rev-parse", "HEAD^{tree}"))
    cast(Mock, coordinator.ci).observe.return_value = ci
    return record, ci


@pytest.mark.parametrize("target", ["anchor", "missing", "unexpected", "symbolic"])
def test_complete_rejects_unverified_actual_git_target_after_ci(
    selected_git: tuple[Env, BatchCoordinator], tmp_path: Path, target: str
) -> None:
    env, coordinator = selected_git
    record, ci = integrated_git(env, coordinator, tmp_path)
    assert record.merge is not None
    merge_sha = record.merge.merge_sha
    before = reservation_state(env.engine)
    ref = f"refs/heads/{env.run.branch}"

    def observe(*_: str) -> CIEvidence:
        if target == "missing":
            git(tmp_path, "update-ref", "-d", ref, merge_sha)
        elif target == "symbolic":
            git(tmp_path, "symbolic-ref", ref, "refs/heads/develop")
        else:
            target_head = env.run.anchor_sha
            if target == "unexpected":
                git(tmp_path, "commit", "--allow-empty", "-m", "unapproved later commit")
                target_head = git(tmp_path, "rev-parse", "HEAD")
            git(tmp_path, "update-ref", ref, target_head, merge_sha)
        return ci

    cast(Mock, coordinator.ci).observe.side_effect = observe
    with pytest.raises(BatchRejected):
        coordinator.complete(env.id, record.plan.operation_id)
    assert env.store.get(env.id) == env.run
    assert reservation_state(env.engine) == before
    assert env.store.integration(record.plan.operation_id) == record
    assert cast(Mock, coordinator.sync).mock_calls == []


def test_complete_holds_exact_git_ref_through_commit_and_sync(
    selected_git: tuple[Env, BatchCoordinator], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env, coordinator = selected_git
    record, _ = integrated_git(env, coordinator, tmp_path)
    assert record.merge is not None
    merge_sha = record.merge.merge_sha
    blocked: list[str] = []

    def try_move(when: str) -> None:
        result = subprocess.run(
            [
                "git",
                "-C",
                str(tmp_path),
                "-c",
                "core.filesRefLockTimeout=0",
                "update-ref",
                f"refs/heads/{env.run.branch}",
                env.run.anchor_sha,
                merge_sha,
            ],
            capture_output=True,
            text=True,
            timeout=5,
        )
        assert result.returncode != 0 and "cannot lock ref" in result.stderr
        blocked.append(when)

    store = cast(PostgresBatchStore, coordinator.store)
    save = store._save

    def save_with_competing_writer(
        connection: Connection, previous: BatchRun, value: BatchRun, event_id: UUID
    ) -> BatchRun:
        result = save(connection, previous, value, event_id)
        if value.sync_pending is not None:
            event.listen(connection, "commit", lambda _: try_move("commit"), once=True)
        return result

    monkeypatch.setattr(store, "_save", save_with_competing_writer)
    sync = cast(Mock, coordinator.sync)
    sync.reconcile_completion.side_effect = lambda *_, **__: try_move("sync")
    before = reservation_state(env.engine)
    completed = coordinator.complete(env.id, record.plan.operation_id)
    assert blocked == ["commit", "sync"]
    assert completed.completed == ("LLM-101",)
    assert completed.head_sha == coordinator.branches.head(env.run.branch) == merge_sha
    assert completed.sync_pending is None
    assert completed.version == env.run.version + 2
    after = reservation_state(env.engine)
    assert len(after[batch_events.fullname]) == len(before[batch_events.fullname]) + 2
    assert set(before[batch_events.fullname]) < set(after[batch_events.fullname])
    sync.reconcile_completion.assert_called_once()
    sync.verify_completed_requirements.assert_called_once()
    with pytest.raises(BatchRejected):
        coordinator.complete(env.id, record.plan.operation_id)
    assert reservation_state(env.engine) == after
    sync.reconcile_completion.assert_called_once()


def test_completion_sync_retry_rechecks_target_after_restart(
    selected_git: tuple[Env, BatchCoordinator], tmp_path: Path
) -> None:
    env, coordinator = selected_git
    record, _ = integrated_git(env, coordinator, tmp_path)
    assert record.merge is not None
    merge = record.merge.merge_sha
    ref = f"refs/heads/{env.run.branch}"
    cast(Mock, coordinator.sync).reconcile_completion.side_effect = InterruptedError
    with pytest.raises(InterruptedError):
        coordinator.complete(env.id, record.plan.operation_id)
    pending = env.store.get(env.id)
    assert pending.sync_pending == "LLM-101" and pending.head_sha == merge
    before = reservation_state(env.engine)

    env.engine.dispose()
    restarted = git_coordinator(env, tmp_path)
    sync = cast(Mock, restarted.sync)
    git(tmp_path, "update-ref", ref, env.run.anchor_sha, merge)
    with pytest.raises(BatchRejected):
        restarted.synchronize(env.id)
    assert sync.mock_calls == []
    assert reservation_state(env.engine) == before

    git(tmp_path, "update-ref", ref, merge, env.run.anchor_sha)
    completed = restarted.synchronize(env.id)
    assert completed.sync_pending is None and completed.completed == pending.completed
    assert completed.version == pending.version + 1
    assert restarted.synchronize(env.id) == completed
    sync.reconcile_completion.assert_called_once()
    sync.verify_completed_requirements.assert_called_once()


def test_enqueue_retry_reuses_schedule_after_restart_and_rejects_conflict(
    selected_git: tuple[Env, BatchCoordinator], tmp_path: Path
) -> None:
    env, coordinator = selected_git
    operation = uuid4()
    first = coordinator.enqueue(env.id, "DEV", operation, 300)
    before = reservation_state(env.engine)

    env.engine.dispose()
    restarted = git_coordinator(env, tmp_path)
    lifecycle = cast(Mock, restarted.lifecycle)
    assert env.auth.current_time() > first.available_at
    assert restarted.enqueue(env.id, "DEV", operation, 300) == first
    with pytest.raises(IdempotencyConflict, match="enqueue_key_conflict"):
        restarted.enqueue(env.id, "DEV", operation, 301)
    assert reservation_state(env.engine) == before
    assert len(before[jobs.fullname]) == 1
    assert before[attempts.fullname] == []
    lifecycle.dispatch_prepared.assert_not_called()


def test_concurrent_identical_enqueues_keep_one_original_schedule(
    selected_git: tuple[Env, BatchCoordinator],
    tmp_path: Path,
) -> None:
    env, _ = selected_git
    operation = uuid4()
    barrier = Barrier(4)

    def enqueue(_: int) -> JobRecord:
        adapter = git_coordinator(env, tmp_path)
        barrier.wait(timeout=10)
        record = adapter.enqueue(env.id, "DEV", operation, 300)
        cast(Mock, adapter.lifecycle).dispatch_prepared.assert_not_called()
        return record

    before = reservation_state(env.engine)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(enqueue, range(4)))
    assert all(record == results[0] for record in results)
    after = reservation_state(env.engine)
    assert len(after.pop(jobs.fullname)) == 1
    assert not before.pop(jobs.fullname)
    assert after == before


@pytest.mark.parametrize("change", ["revoked", "target"])
def test_enqueue_rechecks_authority_and_target_at_write(
    selected_git: tuple[Env, BatchCoordinator],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    env, coordinator = selected_git
    head = coordinator.branches.head

    def observe(branch: str) -> str:
        observed = head(branch)
        if change == "revoked":
            env.auth.revoke(env.manifest.approval_id)
        else:
            git(tmp_path, "update-ref", "-d", f"refs/heads/{branch}", observed)
        return observed

    before = reservation_state(env.engine)
    monkeypatch.setattr(coordinator.branches, "head", observe)
    with pytest.raises(BatchRejected):
        coordinator.enqueue(env.id, "DEV", uuid4(), 300)
    assert reservation_state(env.engine) == before
    cast(Mock, coordinator.lifecycle).dispatch_prepared.assert_not_called()


@pytest.mark.parametrize("interrupt_after_creation", [False, True])
def test_open_recovers_interrupted_branch_creation(
    queue_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    interrupt_after_creation: bool,
) -> None:
    git(tmp_path, "init", "-b", "develop")
    git(tmp_path, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
    git(tmp_path, "commit", "--allow-empty", "-m", "approved anchor")
    anchor = git(tmp_path, "rev-parse", "HEAD")
    git(tmp_path, "commit", "--allow-empty", "-m", "different commit")
    unrelated_head = git(tmp_path, "rev-parse", "HEAD")

    with authorized_env(queue_engine, monkeypatch, base_sha=anchor) as env:
        intent = env.run
        before = reservation_state(queue_engine)
        refs_before = git(tmp_path, "branch", "--list")
        branches = GitBatchBranches(tmp_path)
        coordinator = BatchCoordinator(env.store, branches, Mock(), Mock(), Mock(), Mock())
        with monkeypatch.context() as fault:
            target, method = (
                (env.store, "ready") if interrupt_after_creation else (branches, "ensure")
            )
            fault.setattr(target, method, Mock(side_effect=InterruptedError))
            with pytest.raises(InterruptedError):
                coordinator.open(env.id)

        assert env.store.get(env.id) == intent
        assert reservation_state(queue_engine) == before
        if interrupt_after_creation:
            assert branches.head(intent.branch) == anchor
        else:
            assert git(tmp_path, "branch", "--list") == refs_before

        checkpoint = CheckpointSpec(
            checkpoint_id=uuid4(), artifact_ref="checkpoints/test.json", content_hash="a" * 64
        )
        with pytest.raises(BatchRejected, match="preparation.*open"):
            env.store.checkpoint(env.id, intent.version, checkpoint, "interrupted branch creation")
        with pytest.raises(BatchRejected):
            env.store.resume(env.id, intent.version, anchor)
        with pytest.raises(BatchRejected):
            env.store.select(env.id, intent.version, ("LLM-101",), anchor)
        assert reservation_state(queue_engine) == before

        # Reconnect with fresh adapters. Neither needs in-memory progress from the
        # interrupted coordinator or a second branch name.
        queue_engine.dispose()
        store = PostgresBatchStore(queue_engine)
        restarted_branches = GitBatchBranches(tmp_path)
        restarted = BatchCoordinator(store, restarted_branches, Mock(), Mock(), Mock(), Mock())
        if not interrupt_after_creation:
            git(tmp_path, "branch", intent.branch, unrelated_head)
            wrong_refs = git(tmp_path, "show-ref", "--heads")
            with pytest.raises(BatchRejected, match="differs from approved anchor"):
                restarted.open(env.id)
            assert git(tmp_path, "show-ref", "--heads") == wrong_refs
            assert reservation_state(queue_engine) == before
            # Remove only the conflicting ref deliberately planted by this fixture.
            git(tmp_path, "update-ref", "-d", f"refs/heads/{intent.branch}", unrelated_head)

        ready = restarted.open(env.id)
        assert ready == intent.model_copy(update={"version": intent.version + 1, "state": "READY"})
        with pytest.raises(BatchRejected):
            store.ready(env.id, intent.version, anchor)
        assert restarted.open(env.id) == ready
        assert git(tmp_path, "for-each-ref", "--format=%(refname) %(objectname)", "refs/heads") == (
            f"refs/heads/{intent.branch} {anchor}\nrefs/heads/develop {unrelated_head}"
        )
        assert git(tmp_path, "branch", "--show-current") == "develop"
        after = reservation_state(queue_engine)
        events = after.pop(batch_events.fullname)
        assert set(before.pop(batch_events.fullname)) < set(events)
        assert len(events) == 2
        assert after.pop(batch_runs.fullname) != before.pop(batch_runs.fullname)
        assert after == before


@pytest.mark.parametrize("via_dispatch", [False, True])
def test_foreign_preparation_cannot_reserve_or_dispatch(
    env: Env, other_env: Env, via_dispatch: bool
) -> None:
    env.select("LLM-101")
    other_env.select("LLM-101")
    intent = other_env.intent()
    assert env.id != other_env.id
    assert env.run.active_issue == other_env.run.active_issue
    assert env.run.head_sha == other_env.run.head_sha
    routing = PostgresRoutingAuthority(env.engine)
    assert routing.current_base(env.id, "LLM-101") is None
    assert intent.packet.attempt.policy_pin.integration_base is None
    before = reservation_state(env.engine)
    lifecycle = Mock(spec=CorrectionLifecycle)
    lifecycle.store = PostgresLifecycleStore(env.engine)
    lifecycle.dispatch_prepared = AsyncMock()
    branches = Mock()
    branches.head.return_value = env.run.head_sha
    branches.guard_startup.return_value = nullcontext()
    coordinator = BatchCoordinator(env.store, branches, Mock(), lifecycle, Mock(), Mock())
    with pytest.raises(BatchRejected, match="receiving batch"):
        if via_dispatch:
            asyncio.run(
                coordinator.dispatch(env.id, intent.lease_identity.attempt_id, BoundaryEvidence())
            )
        else:
            env.store.reserve(env.id, intent)
    assert reservation_state(env.engine) == before
    lifecycle.dispatch_prepared.assert_not_awaited()
    assert env.store.get(env.id).reserved_seconds == 0
    assert other_env.store.get(other_env.id).reserved_seconds == 0
    # Rejection leaves the original trusted preparation usable by its own batch.
    accepted = other_env.store.reserve(other_env.id, intent)
    assert accepted.reserved_seconds == intent.packet.attempt.time_budget_seconds
    assert env.store.get(env.id) == env.run


@pytest.mark.parametrize(
    "field,value",
    [
        ("manifest_revision", 2),
        ("manifest_hash", "f" * 64),
        ("policy_hash", "f" * 64),
        ("routing_configuration_hash", "f" * 64),
    ],
)
def test_reservation_rejects_stale_manifest_and_policy_pin(
    env: Env, field: str, value: object
) -> None:
    env.select("LLM-101")
    intent = env.intent()
    pin = intent.packet.attempt.policy_pin.model_copy(update={field: value})
    attempt = intent.packet.attempt.model_copy(update={"policy_pin": pin})
    packet = intent.packet.model_copy(update={"attempt": attempt})
    stale = intent.model_copy(
        update={
            "packet": packet,
            "worktree": intent.worktree.model_copy(update={"packet_hash": packet.digest}),
        }
    )
    before = reservation_state(env.engine)
    with pytest.raises(BatchRejected, match="receiving batch"):
        env.store.reserve(env.id, stale)
    assert reservation_state(env.engine) == before


def test_reservation_rejects_superseded_current_manifest(env: Env) -> None:
    env.select("LLM-101")
    intent = env.intent()
    env.service.execute(env.c.owner, command("pause", env.proposal, 2))
    assert env.proposal.supervisor_plan is not None
    revised = plan_evening(
        env.proposal.supervisor_plan.request.model_copy(update={"revision": 2}),
        tuple(env.c.safety.issues.values()),
        env.source.value,
        load_policy(),
        env.auth.current_time(),
    )
    env.service.execute(env.c.owner, command("plan", revised, 3))
    env.service.execute(env.c.owner, command("authorize", revised, 4))
    current = env.service.approved_manifest(env.c.owner, env.id)
    env.auth.approve_manifest(current)
    assert current.revision == 2 and current.digest != env.manifest.digest
    before = reservation_state(env.engine)
    with pytest.raises(BatchRejected, match="stale batch"):
        env.store.reserve(env.id, intent)
    assert reservation_state(env.engine) == before


@pytest.mark.parametrize("changed", ["attempt", "lease", "role", "preparation"])
def test_reservation_retains_existing_attempt_lease_and_preparation_binding(
    env: Env, changed: str
) -> None:
    env.select("LLM-101")
    intent = env.intent()
    if changed == "attempt":
        packet = intent.packet.model_copy(
            update={"attempt": intent.packet.attempt.model_copy(update={"attempt_id": uuid4()})}
        )
        intent = intent.model_copy(update={"packet": packet})
    elif changed == "lease":
        lease = intent.lease_identity.model_copy(
            update={"fencing_token": intent.lease_identity.fencing_token + 1}
        )
        intent = intent.model_copy(update={"lease_identity": lease})
    elif changed == "role":
        packet = intent.packet.model_copy(
            update={"attempt": intent.packet.attempt.model_copy(update={"role": "REV"})}
        )
        intent = intent.model_copy(
            update={
                "packet": packet,
                "worktree": intent.worktree.model_copy(update={"packet_hash": packet.digest}),
            }
        )
    else:
        intent = intent.model_copy(update={"request_hash": "f" * 64})
    before = reservation_state(env.engine)
    with pytest.raises((BatchRejected, LifecycleRejected)):
        env.store.reserve(env.id, intent)
    assert reservation_state(env.engine) == before


def test_concurrent_selection_and_restart_has_one_active_task(env: Env) -> None:
    def select(_: int) -> str:
        try:
            return (
                env.store.select(
                    env.id, env.run.version, ("LLM-101", "LLM-103"), env.run.head_sha
                ).active_issue
                or "none"
            )
        except BatchRejected:
            return "denied"

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(select, (1, 2))) == ["LLM-101", "denied"]
    assert PostgresBatchStore(env.engine).get(env.id).active_issue == "LLM-101"
    with pytest.raises(BatchRejected):
        env.store.select(env.id, env.run.version + 1, ("LLM-103",), env.run.head_sha)


def test_order_dependency_filter_and_unapproved_backlog_cannot_enter(env: Env) -> None:
    with pytest.raises(BatchRejected):
        env.store.select(env.id, env.run.version, ("LLM-9999",), env.run.head_sha)
    env.select("LLM-102", "LLM-103")
    assert env.run.active_issue == "LLM-103"


def test_attempt_reservation_is_atomic_not_refunded_or_replayed(env: Env) -> None:
    env.select("LLM-101")
    intent = env.intent()
    assert env.auth.check_attempt(intent.lease_identity).batch_reserved is False
    env.run = env.store.reserve(env.id, intent)
    decision = env.auth.check_attempt(intent.lease_identity)
    assert decision.batch_reserved and decision.batch_time_allowance == 600
    assert PostgresBatchStore(env.engine).get(env.id).reserved_seconds == 600
    with pytest.raises(BatchRejected):
        PostgresBatchStore(env.engine).reserve(env.id, intent)
    checkpoint = CheckpointSpec(
        checkpoint_id=uuid4(), artifact_ref="checkpoints/test.json", content_hash="a" * 64
    )
    env.run = env.store.checkpoint(env.id, env.run.version, checkpoint, "unknown external outcome")
    assert env.run.active_issue == "LLM-101" and env.run.reserved_seconds == 600
    with pytest.raises(AuthorizationDenied):
        env.auth.check_attempt(intent.lease_identity)
    env.auth.revoke(env.manifest.approval_id)
    with pytest.raises(BatchRejected):
        env.store.resume(env.id, env.run.version, env.run.head_sha)
    assert PostgresBatchStore(env.engine).get(env.id).checkpoint == checkpoint


def test_revocation_between_read_and_select_is_denied(env: Env) -> None:
    env.auth.revoke(env.manifest.approval_id)
    with pytest.raises(BatchRejected):
        env.store.select(env.id, env.run.version, ("LLM-101",), env.run.head_sha)


@pytest.mark.parametrize("bad", ["parent", "stale_ci", "missing_ci", "branch"])
def test_integration_advance_rejects_bad_provenance_without_losing_active_task(
    env: Env, bad: str
) -> None:
    env.select("LLM-101")
    record, ci = env.integration(bad=bad)
    if bad == "stale_ci":
        ci = ci.model_copy(update={"observed_at": ci.observed_at - timedelta(minutes=2)})
    elif bad == "missing_ci":
        ci = ci.model_copy(update={"checks": {}})
    elif bad == "branch":
        with pytest.raises(BatchRejected):
            env.store.select(env.id, env.run.version, ("LLM-103",), "f" * 40)
        return
    with pytest.raises((BatchRejected, AuthorizationDenied)):
        env.store.complete(
            env.id, env.run.version, record.plan.operation_id, ci, lambda *_: nullcontext()
        )
    assert env.store.get(env.id).active_issue == "LLM-101"


def test_verified_anchor_chain_allows_next_task_but_never_changes_manifest(env: Env) -> None:
    original_hash = env.manifest.digest
    env.select("LLM-101")
    record, ci = env.integration()
    env.run = env.store.complete(
        env.id, env.run.version, record.plan.operation_id, ci, lambda *_: nullcontext()
    )
    with pytest.raises(BatchRejected):
        env.store.select(env.id, env.run.version, ("LLM-102",), env.run.head_sha)
    env.run = env.store.acknowledge_sync(env.id, env.run.version, "LLM-101")
    env.select("LLM-102")
    proof = PostgresRoutingAuthority(env.engine).current_base(env.id, "LLM-102")
    assert (
        proof is not None
        and proof.head_sha == "d" * 40
        and proof.anchor_sha == env.manifest.base_sha
    )
    assert env.manifest.digest == original_hash
    intent = env.intent()
    assert intent.packet.base_sha == proof.head_sha
    assert env.auth.check_attempt(intent.lease_identity).integration_base == proof
    assert not intent.packet.funding.live_dispatch_enabled


def test_database_history_is_protected(env: Env) -> None:
    with pytest.raises(DBAPIError):
        with env.engine.begin() as c:
            c.execute(delete(batch_runs).where(batch_runs.c.batch_id == env.id))


def test_budget_exhaustion_preserves_prior_holds(
    selected_git: tuple[Env, BatchCoordinator],
) -> None:
    env, coordinator = selected_git
    with env.engine.begin() as c:
        env.run = env.store._save(
            c,
            env.run,
            env.run.model_copy(
                update={
                    "version": env.run.version + 1,
                    "reserved_seconds": 3900,
                }
            ),
            uuid4(),
        )
    intent = env.intent()
    before = reservation_state(env.engine)
    with pytest.raises(BatchRejected, match="aggregate time reservation"):
        env.store.reserve(env.id, intent)
    lifecycle = cast(Mock, coordinator.lifecycle)
    lifecycle.store.get_preparation.return_value = intent
    lifecycle.dispatch_prepared = AsyncMock()
    with pytest.raises(BatchRejected, match="aggregate time reservation"):
        asyncio.run(
            coordinator.dispatch(env.id, intent.lease_identity.attempt_id, BoundaryEvidence())
        )
    assert reservation_state(env.engine) == before
    lifecycle.dispatch_prepared.assert_not_awaited()
    assert env.store.get(env.id).reserved_seconds == 3900
    with coordinator.branches.guard_head(env.run.branch, env.run.head_sha):
        pass


def test_missing_aggregate_on_revised_legacy_manifest_defers(env: Env) -> None:
    legacy = env.manifest.model_copy(
        update={
            "revision": 2,
            "approval_id": uuid4(),
            "approved_at": env.auth.current_time(),
            "total_time_budget_seconds": None,
        }
    )
    env.auth.approve_manifest(legacy)
    with pytest.raises(BatchRejected):
        env.store.context(env.id)


def test_dispatch_rejects_target_moved_after_preliminary_validation(
    selected_git: tuple[Env, BatchCoordinator], tmp_path: Path
) -> None:
    env, coordinator = selected_git
    intent = env.intent()
    attempt_id = intent.lease_identity.attempt_id
    git(tmp_path, "commit", "--allow-empty", "-m", "unapproved integration head")
    moved = git(tmp_path, "rev-parse", "HEAD")
    ref = f"refs/heads/{env.run.branch}"
    lifecycle = cast(Mock, coordinator.lifecycle)
    store = PostgresLifecycleStore(env.engine)

    def load_then_move(attempt_id: UUID) -> PreparationIntent:
        preparation = store.get_preparation(attempt_id)
        git(tmp_path, "update-ref", ref, moved, env.run.head_sha)
        return preparation

    lifecycle.store.get_preparation.side_effect = load_then_move
    lifecycle.dispatch_prepared = AsyncMock()
    before = reservation_state(env.engine)
    try:
        with pytest.raises(BatchRejected):
            asyncio.run(coordinator.dispatch(env.id, attempt_id, BoundaryEvidence()))
    finally:
        assert reservation_state(env.engine) == before
        lifecycle.dispatch_prepared.assert_not_awaited()
        assert coordinator.branches.head(env.run.branch) == moved


@pytest.mark.parametrize("invalid_target", ["missing", "symbolic", "non-commit"])
def test_dispatch_rejects_invalid_ref_without_reserving(
    selected_git: tuple[Env, BatchCoordinator], tmp_path: Path, invalid_target: str
) -> None:
    env, coordinator = selected_git
    intent = env.intent()
    ref = f"refs/heads/{env.run.branch}"
    lifecycle = cast(Mock, coordinator.lifecycle)
    lifecycle.dispatch_prepared = AsyncMock()
    lifecycle.store.get_preparation.return_value = intent
    if invalid_target == "missing":
        git(tmp_path, "update-ref", "-d", ref, env.run.head_sha)
    elif invalid_target == "symbolic":
        # Resolves to the approved SHA. A plain rev-parse accepts this alias.
        git(tmp_path, "symbolic-ref", ref, "refs/heads/develop")
    else:
        tree = git(tmp_path, "rev-parse", "HEAD^{tree}")
        # Simulate a corrupt loose branch that Git's branch writer cannot make.
        (tmp_path / ".git" / ref).write_text(tree + "\n")
    before = reservation_state(env.engine)
    with pytest.raises(BatchRejected):
        asyncio.run(
            coordinator.dispatch(env.id, intent.lease_identity.attempt_id, BoundaryEvidence())
        )
    assert reservation_state(env.engine) == before
    lifecycle.dispatch_prepared.assert_not_awaited()


@pytest.fixture
def prepared_git(
    selected_git: tuple[Env, BatchCoordinator],
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> tuple[Env, BatchCoordinator, PacketContext, OwnedRunner]:
    env, coordinator = selected_git
    context, runner = prepare_git(env, coordinator, tmp_path, tmp_path_factory)
    return env, coordinator, context, runner


def prepare_git(
    env: Env,
    coordinator: BatchCoordinator,
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    *,
    prepare_attempt: bool = True,
    enqueue_through_coordinator: bool = False,
) -> tuple[PacketContext, OwnedRunner]:
    context = env.packet_context(coordinator=coordinator if enqueue_through_coordinator else None)
    private_root = tmp_path_factory.mktemp("batch-dispatch-control").resolve()
    records = FileWorktreeRecords(private_root / "records")
    worktrees = GitWorktrees(
        tmp_path.resolve(), private_root / "worktrees", records, env.run.branch, env.run.head_sha
    )
    runner = OwnedRunner()
    scheduler = Scheduler(
        PostgresJobQueue(env.engine),
        PostgresLeaseStore(env.engine),
        env.auth,
        PostgresQuotaStore(env.engine),
        PostgresCreditStore(env.engine),
        PostgresSchedulerJournal(env.engine),
        runner,
    )
    lifecycle = CorrectionLifecycle(
        PostgresLifecycleStore(env.engine),
        WorktreeHandoffs(worktrees, records, env.auth, runner, scheduler.clock),
        scheduler,
        coordinator.ci,
        frozenset({"quality"}),
    )
    coordinator.lifecycle = lifecycle
    if prepare_attempt:
        coordinator.prepare(env.id, uuid4(), context)
    return context, runner


def test_dispatch_holds_target_through_reservation_and_registration_then_releases(
    prepared_git: tuple[Env, BatchCoordinator, PacketContext, OwnedRunner],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env, coordinator, context, runner = prepared_git
    lifecycle = coordinator.lifecycle
    scheduler = lifecycle.scheduler
    attempt_id = context.attempt.attempt_id
    git(tmp_path, "commit", "--allow-empty", "-m", "competing integration commit")
    moved = git(tmp_path, "rev-parse", "HEAD")
    ref = f"refs/heads/{env.run.branch}"
    blocked: list[str] = []

    def try_move(when: str) -> None:
        result = subprocess.run(
            [
                "git",
                "-C",
                str(tmp_path),
                "-c",
                "core.filesRefLockTimeout=0",
                "update-ref",
                ref,
                moved,
                env.run.head_sha,
            ],
            capture_output=True,
            text=True,
            timeout=5,
        )
        assert result.returncode != 0 and "cannot lock ref" in result.stderr
        blocked.append(when)

    store = cast(PostgresBatchStore, coordinator.store)
    save = store._save

    def observe_commit(c: Connection, previous: BatchRun, value: BatchRun, key: UUID) -> BatchRun:
        result = save(c, previous, value, key)
        event.listen(c, "commit", lambda _: try_move("reservation commit"), once=True)
        return result

    monkeypatch.setattr(store, "_save", observe_commit)
    real_evaluate = scheduler._evaluate
    make_event = scheduler._event

    def simulate_disabled_start_branch(*args: Any) -> Any:
        reasons, funding, _ = real_evaluate(*args)
        assert "funding_capability_gap" in reasons
        assert "batch_target_guard_required_at_dispatch" not in reasons
        assert "batch_aggregate_time_not_reserved" not in reasons
        assert funding is not None and not funding.dispatch_enabled
        # Only this scheduler instance enters the dormant branch, with a local
        # handle and no provider transport or enabled production funding record.
        return (), SimpleNamespace(dispatch_enabled=True), None

    def record_synthetic_decision(*args: Any) -> Any:
        return make_event(*args[:5])

    async def start(request: ExecutionRequest) -> Any:
        assert env.store.get(env.id).reserved_seconds == context.attempt.time_budget_seconds
        assert lifecycle.store.get_preparation(attempt_id).phase == "dispatching"
        try_move("worker startup")
        # Exercise the opposite DB-to-Git ordering while startup owns the ref.
        with pytest.raises(BatchRejected, match="cannot lock exact current batch target"):
            coordinator.enqueue(env.id, "DEV", uuid4(), 60)
        return runner.attach(request)

    register = lifecycle.start_dev

    def register_while_locked(*args: Any, **kwargs: Any) -> Any:
        try_move("registration")
        result = register(*args, **kwargs)
        try_move("registered before acknowledgment")
        return result

    monkeypatch.setattr(scheduler, "_evaluate", simulate_disabled_start_branch)
    monkeypatch.setattr(scheduler, "_event", record_synthetic_decision)
    monkeypatch.setattr(runner, "start", start)
    monkeypatch.setattr(lifecycle, "start_dev", register_while_locked)

    async def exercise() -> None:
        monitoring = asyncio.Event()
        finish_monitoring = asyncio.Event()
        monitor_result = object()

        async def monitor(*_: Any) -> Any:
            monitoring.set()
            await finish_monitoring.wait()
            return monitor_result

        monkeypatch.setattr(scheduler, "continue_owned", monitor)
        pending = asyncio.create_task(coordinator.dispatch(env.id, attempt_id, BoundaryEvidence()))
        reached_monitor = asyncio.create_task(monitoring.wait())
        try:
            await asyncio.wait(
                (pending, reached_monitor), timeout=10, return_when=asyncio.FIRST_COMPLETED
            )
            if pending.done():
                await pending
            assert reached_monitor.done()
            assert lifecycle.store.get_preparation(attempt_id).phase == "registered"
            assert blocked == [
                "reservation commit",
                "worker startup",
                "registration",
                "registered before acknowledgment",
            ]
            assert list(runner.handles) == [attempt_id]
            # Monitoring is suspended, so this succeeds only after startup
            # released its Git lock and before dispatch returns.
            git(tmp_path, "update-ref", ref, moved, env.run.head_sha)
        finally:
            finish_monitoring.set()
            reached_monitor.cancel()
        assert await pending is monitor_result

    asyncio.run(exercise())
    after = reservation_state(env.engine)
    assert len(after[batch_attempts.fullname]) == 1
    assert len(after[jobs.fullname]) == 1
    assert coordinator.branches.head(env.run.branch) == moved


@pytest.mark.parametrize("terminal", ["rejection", "exception", "timeout", "cancellation"])
def test_dispatch_releases_target_and_retains_uncertain_reservation(
    selected_git: tuple[Env, BatchCoordinator], tmp_path: Path, terminal: str
) -> None:
    env, coordinator = selected_git
    intent = env.intent()
    attempt_id = intent.lease_identity.attempt_id
    ref = f"refs/heads/{env.run.branch}"
    git(tmp_path, "commit", "--allow-empty", "-m", "post-startup integration commit")
    moved = git(tmp_path, "rev-parse", "HEAD")
    lifecycle = cast(Mock, coordinator.lifecycle)
    lifecycle.store = PostgresLifecycleStore(env.engine)
    failure = {
        "rejection": LifecycleRejected,
        "exception": OSError,
        "timeout": TimeoutError,
        "cancellation": asyncio.CancelledError,
    }[terminal]

    async def exercise() -> None:
        entered_startup = asyncio.Event()

        async def dispatch(*_: Any, **__: Any) -> None:
            entered_startup.set()
            if terminal == "timeout":
                async with asyncio.timeout(0):
                    await asyncio.Event().wait()
            if terminal == "cancellation":
                await asyncio.Event().wait()
            raise failure("synthetic startup result")

        lifecycle.dispatch_prepared = AsyncMock(side_effect=dispatch)
        with pytest.raises(failure):
            if terminal == "cancellation":
                pending = asyncio.create_task(
                    coordinator.dispatch(env.id, attempt_id, BoundaryEvidence())
                )
                await asyncio.wait_for(entered_startup.wait(), 10)
                pending.cancel()
                await pending
            else:
                await coordinator.dispatch(env.id, attempt_id, BoundaryEvidence())

    asyncio.run(exercise())
    git(tmp_path, "update-ref", ref, moved, env.run.head_sha)
    lifecycle.dispatch_prepared.assert_awaited_once()
    held = env.store.get(env.id)
    assert held.reserved_seconds == intent.packet.attempt.time_budget_seconds
    assert held.active_issue == env.run.active_issue
    assert held.state == ("ACTIVE" if terminal == "cancellation" else "DEFERRED")
    assert lifecycle.store.get_preparation(attempt_id) == intent

    # Restore the fixture target, restart both adapters and prove the same
    # preparation cannot be dispatched a second time even after resumption.
    git(tmp_path, "update-ref", ref, env.run.head_sha, moved)
    env.engine.dispose()
    restarted = git_coordinator(env, tmp_path)
    restarted_lifecycle = cast(Mock, restarted.lifecycle)
    restarted_lifecycle.store = PostgresLifecycleStore(env.engine)
    restarted_lifecycle.dispatch_prepared = AsyncMock()
    if held.state == "DEFERRED":
        restarted.store.resume(env.id, held.version, restarted.branches.head(held.branch))
    before = reservation_state(env.engine)
    with pytest.raises(BatchRejected, match="already consumed"):
        asyncio.run(restarted.dispatch(env.id, attempt_id, BoundaryEvidence()))
    assert reservation_state(env.engine) == before
    restarted_lifecycle.dispatch_prepared.assert_not_awaited()
    git(tmp_path, "update-ref", ref, moved, env.run.head_sha)


def test_dispatch_keeps_production_funding_denial_and_reconciliation(
    prepared_git: tuple[Env, BatchCoordinator, PacketContext, OwnedRunner],
) -> None:
    env, coordinator, context, runner = prepared_git
    attempt_id = context.attempt.attempt_id
    result = asyncio.run(coordinator.dispatch(env.id, attempt_id, BoundaryEvidence()))
    assert result.action == "blocked" and "funding_capability_gap" in result.reasons
    assert not runner.handles
    assert coordinator.lifecycle.store.get_preparation(attempt_id).phase == "reconciling"
    assert env.store.get(env.id).reserved_seconds == context.attempt.time_budget_seconds
    with coordinator.branches.guard_head(env.run.branch, env.run.head_sha):
        pass


def test_autonomous_preparation_cannot_use_unguarded_dispatch_path(
    prepared_git: tuple[Env, BatchCoordinator, PacketContext, OwnedRunner],
) -> None:
    env, coordinator, context, runner = prepared_git
    lifecycle = coordinator.lifecycle
    attempt_id = context.attempt.attempt_id
    intent = lifecycle.store.get_preparation(attempt_id)
    before = reservation_state(env.engine)
    with pytest.raises(LifecycleRejected, match="batch_target_guard_required"):
        asyncio.run(lifecycle.dispatch_prepared(attempt_id, BoundaryEvidence()))
    assert reservation_state(env.engine) == before

    # Even a trusted internal direct reservation is not sufficient for a bare
    # scheduler caller to bypass the coordinated Git startup path.
    scheduler = lifecycle.scheduler
    scheduler.dispatch_guard = None
    env.store.reserve(env.id, intent)
    request = lifecycle.handoffs.execution_request(context, intent.worktree)
    result = asyncio.run(scheduler.dispatch(intent.lease_identity, request, BoundaryEvidence()))
    assert (
        result.action == "blocked" and "batch_target_guard_required_at_dispatch" in result.reasons
    )
    assert not runner.handles


@pytest.mark.parametrize("authority_loss", ["revoked", "deadline"])
def test_dispatch_rechecks_current_authority_and_original_deadline(
    prepared_git: tuple[Env, BatchCoordinator, PacketContext, OwnedRunner],
    monkeypatch: pytest.MonkeyPatch,
    authority_loss: str,
) -> None:
    env, coordinator, context, runner = prepared_git
    attempt_id = context.attempt.attempt_id
    lifecycle = coordinator.lifecycle
    intent = lifecycle.store.get_preparation(attempt_id)
    if authority_loss == "revoked":
        original_get = lifecycle.store.get_preparation

        def revoke_after_read(attempt_id: UUID) -> PreparationIntent:
            saved = original_get(attempt_id)
            env.auth.revoke(env.manifest.approval_id)
            return saved

        monkeypatch.setattr(lifecycle.store, "get_preparation", revoke_after_read)
        before = reservation_state(env.engine)
        with pytest.raises(BatchRejected, match="current unrevoked"):
            asyncio.run(coordinator.dispatch(env.id, attempt_id, BoundaryEvidence()))
        assert reservation_state(env.engine) == before
    else:
        # Advance only the scheduler clock so the persisted original monotonic
        # deadline expires at its startup boundary, with no sleeping or renewal.
        monkeypatch.setattr(lifecycle.scheduler, "clock", Mock(wraps=lifecycle.scheduler.clock))
        cast(Mock, lifecycle.scheduler.clock).monotonic.return_value = intent.monotonic_deadline
        with pytest.raises(SchedulerUnavailable, match="deadline_expired"):
            asyncio.run(coordinator.dispatch(env.id, attempt_id, BoundaryEvidence()))
        assert env.store.get(env.id).reserved_seconds == context.attempt.time_budget_seconds
        assert lifecycle.store.get_preparation(attempt_id).phase == "reconciling"
    assert not runner.handles
    with coordinator.branches.guard_head(env.run.branch, env.run.head_sha):
        pass


def test_autonomous_start_rejects_empty_callback_with_moved_reserved_target(
    prepared_git: tuple[Env, BatchCoordinator, PacketContext, OwnedRunner],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env, coordinator, context, runner = prepared_git
    lifecycle = coordinator.lifecycle
    scheduler = lifecycle.scheduler
    attempt_id = context.attempt.attempt_id
    saved = lifecycle.store.get_preparation(attempt_id)
    env.store.reserve(env.id, saved)
    git(tmp_path, "commit", "--allow-empty", "-m", "unexpected target advance")
    git(tmp_path, "update-ref", f"refs/heads/{env.run.branch}", "HEAD", env.run.head_sha)
    before = reservation_state(env.engine)
    make_event = scheduler._event
    monkeypatch.setattr(
        scheduler, "_evaluate", lambda *a: ((), SimpleNamespace(dispatch_enabled=True), None)
    )
    monkeypatch.setattr(scheduler, "_event", lambda *a: make_event(*a[:5]))
    monkeypatch.setattr(scheduler, "continue_owned", AsyncMock())

    async def attach(request: ExecutionRequest) -> Any:
        return runner.attach(request)

    monkeypatch.setattr(runner, "start", attach)
    with pytest.raises(LifecycleRejected, match="batch_target_guard"):
        asyncio.run(
            lifecycle.dispatch_prepared(
                attempt_id, BoundaryEvidence(), startup=cast(GitBatchStartup, lambda: None)
            )
        )
    request = lifecycle.handoffs.execution_request(context, saved.worktree)
    with pytest.raises(LeaseRejected, match="batch_target_guard"):
        asyncio.run(
            scheduler.dispatch(
                saved.lease_identity,
                request,
                BoundaryEvidence(),
                startup=cast(GitBatchStartup, lambda: None),
            )
        )
    assert reservation_state(env.engine) == before
    assert not runner.handles


def test_autonomous_preparation_rejects_another_batch_branch_at_same_commit(
    selected_git: tuple[Env, BatchCoordinator],
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    env, _ = selected_git
    context = env.packet_context()
    root = tmp_path_factory.mktemp("wrong-batch-worktree").resolve()
    records = FileWorktreeRecords(root / "records")
    wrong_branch = f"batch/{uuid4()}"
    git(tmp_path, "branch", wrong_branch, env.run.head_sha)
    worktrees = GitWorktrees(
        tmp_path.resolve(), root / "worktrees", records, wrong_branch, env.run.head_sha
    )
    handoffs = WorktreeHandoffs(worktrees, records, env.auth, OwnedRunner())
    before = reservation_state(env.engine)
    with pytest.raises(HandoffRejected, match="autonomous_work_requires_authorized_batch_target"):
        handoffs.prepare(context)
    assert reservation_state(env.engine) == before
    assert not list(worktrees.root.iterdir())
    assert not list((records.root / "worktrees").iterdir())


@pytest.mark.parametrize(
    "invalid",
    [
        "unentered",
        "released",
        "dead",
        "batch",
        "checkout",
        "sha",
        "attempt",
        "unreserved",
        "reacquired",
    ],
)
def test_live_startup_scope_is_checked_by_lifecycle_and_direct_scheduler(
    prepared_git: tuple[Env, BatchCoordinator, PacketContext, OwnedRunner],
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    invalid: str,
) -> None:
    env, coordinator, context, runner = prepared_git
    lifecycle = coordinator.lifecycle
    attempt_id = context.attempt.attempt_id
    saved = lifecycle.store.get_preparation(attempt_id)
    if invalid == "reacquired":
        with coordinator.branches.guard_startup(env.id, env.run.head_sha, attempt_id) as owner:
            env.store.reserve(env.id, saved, startup=owner)
            owner.require_reservation()
    else:
        env.store.reserve(env.id, saved)
    request = lifecycle.handoffs.execution_request(context, saved.worktree)
    batch, head, attempt, repository = env.id, env.run.head_sha, attempt_id, tmp_path
    if invalid == "batch":
        batch = uuid4()
        git(tmp_path, "branch", f"batch/{batch}", head)
    elif invalid == "checkout":
        repository = tmp_path_factory.mktemp("foreign-batch-repo") / "repository"
        git(tmp_path, "clone", "--no-hardlinks", str(tmp_path), str(repository))
        git(
            repository,
            "remote",
            "set-url",
            "origin",
            "https://github.com/slavch3g/Orchestrator.git",
        )
        git(repository, "branch", env.run.branch, head)
    elif invalid == "sha":
        git(tmp_path, "commit", "--allow-empty", "-m", "different branch tip")
        head = git(tmp_path, "rev-parse", "HEAD")
        git(tmp_path, "update-ref", f"refs/heads/{env.run.branch}", head, env.run.head_sha)
    elif invalid == "attempt":
        attempt = uuid4()
    startup = GitBatchBranches(repository).guard_startup(batch, head, attempt)
    if invalid == "released":
        with startup:
            pass
        with pytest.raises(BatchRejected, match="already_used"), startup:
            pytest.fail("released startup reopened")
    manager = nullcontext(startup) if invalid in {"unentered", "released"} else startup
    before = reservation_state(env.engine)
    with manager as ownership:
        if invalid == "dead":
            assert ownership._process is not None
            ownership._process.terminate()
            ownership._process.wait(timeout=5)
        with pytest.raises(LifecycleRejected, match="batch_target_guard"):
            lifecycle.begin_dispatch(attempt_id, startup=ownership)
        with pytest.raises(LifecycleRejected, match="batch_target_guard"):
            asyncio.run(
                lifecycle.dispatch_prepared(attempt_id, BoundaryEvidence(), startup=ownership)
            )
        with pytest.raises(LeaseRejected, match="batch_target_guard"):
            asyncio.run(
                lifecycle.scheduler.dispatch(
                    saved.lease_identity,
                    request,
                    BoundaryEvidence(),
                    startup=ownership,
                )
            )
    assert not runner.handles
    assert reservation_state(env.engine) == before
    assert lifecycle.store.get_preparation(attempt_id) == saved


def install_synthetic_startup(
    scheduler: Scheduler, runner: OwnedRunner, monkeypatch: pytest.MonkeyPatch
) -> AsyncMock:
    real_evaluate, make_event = scheduler._evaluate, scheduler._event

    def dormant_evaluation(*args: Any) -> Any:
        reasons, funding, _ = real_evaluate(*args)
        assert funding is not None and not funding.dispatch_enabled
        assert "batch_target_guard_required_at_dispatch" not in reasons
        assert "batch_aggregate_time_not_reserved" not in reasons
        assert not any(reason.startswith("authorization_") for reason in reasons)
        return (), SimpleNamespace(dispatch_enabled=True), None

    async def attach(request: ExecutionRequest) -> Any:
        return runner.attach(request)

    monitor = AsyncMock()
    monkeypatch.setattr(scheduler, "_evaluate", dormant_evaluation)
    monkeypatch.setattr(scheduler, "_event", lambda *a: make_event(*a[:5]))
    monkeypatch.setattr(scheduler, "continue_owned", monitor)
    monkeypatch.setattr(runner, "start", attach)
    return monitor


def test_direct_scheduler_cannot_substitute_callback_for_durable_registration(
    prepared_git: tuple[Env, BatchCoordinator, PacketContext, OwnedRunner],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env, coordinator, context, runner = prepared_git
    lifecycle = coordinator.lifecycle
    monitor = install_synthetic_startup(lifecycle.scheduler, runner, monkeypatch)
    attempt = context.attempt.attempt_id
    saved = lifecycle.store.get_preparation(attempt)
    with coordinator.branches.guard_startup(env.id, env.run.head_sha, attempt) as startup:
        env.store.reserve(env.id, saved, startup=startup)
        request = lifecycle.begin_dispatch(attempt, startup=startup)
        with pytest.raises(LeaseRejected, match="batch_target_guard_required_at_dispatch"):
            asyncio.run(
                lifecycle.scheduler.dispatch(
                    saved.lease_identity,
                    request,
                    BoundaryEvidence(),
                    on_started=lambda _: None,
                    startup=startup,
                )
            )
        startup.require_live()
    monitor.assert_not_awaited()
    assert not runner.handles
    assert lifecycle.store.get_preparation(attempt).phase == "dispatching"
    assert env.store.get(env.id).reserved_seconds == context.attempt.time_budget_seconds
    with env.engine.connect() as c:
        assert c.scalar(select(execution_slot.c.active_attempt_id)) == attempt


def test_autonomous_dev_then_independent_rev_register_under_their_own_locks(
    prepared_git: tuple[Env, BatchCoordinator, PacketContext, OwnedRunner],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env, coordinator, dev, runner = prepared_git
    start_batch_review(env, coordinator, dev, runner, monkeypatch)


def start_batch_review(
    env: Env,
    coordinator: BatchCoordinator,
    dev: PacketContext,
    runner: OwnedRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Lifecycle, DEVRecord, PacketContext]:
    lifecycle = coordinator.lifecycle
    monitor = install_synthetic_startup(lifecycle.scheduler, runner, monkeypatch)
    dev_id = dev.attempt.attempt_id
    dev_intent = lifecycle.store.get_preparation(dev_id)
    asyncio.run(coordinator.dispatch(env.id, dev_id, BoundaryEvidence()))
    state = lifecycle.store.get(dev_intent.lifecycle_id)
    assert state.phase == "DEV"
    assert lifecycle.store.get_preparation(dev_id).phase == "registered"

    path = Path(dev_intent.worktree.path)
    (path / "change.txt").write_text("disposable DEV candidate\n")
    git(path, "add", "change.txt")
    git(path, "commit", "-m", "synthetic DEV candidate")
    candidate = git(path, "rev-parse", "HEAD")
    report = DEVHandoff(
        context=HandoffContext.from_packet(dev.packet),
        outcome="completed",
        candidate_sha=candidate,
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
    handle = runner.handles[dev_id]
    runner.output(handle, report)
    now = env.auth.current_time()
    runner.results[dev_id] = runner.results[dev_id].model_copy(
        update={"started_at": now, "ended_at": now}
    )
    record = asyncio.run(lifecycle.handoffs.accept_dev(handle, report))
    state = lifecycle.submit_dev(state.lifecycle_id, state.version, uuid4(), record.record_id)
    verification = uuid4()
    state = lifecycle.reconcile(
        state.lifecycle_id, state.version, uuid4(), verification, Verifier(env.engine, verification)
    )
    cast(Mock, coordinator.ci).observe.return_value = CIEvidence(
        head_sha=candidate,
        base_sha=dev.packet.base_sha,
        run_id="synthetic-review-ci",
        observed_at=env.auth.current_time(),
        checks={"quality": "success"},
    )
    state = lifecycle.check_ci(state.lifecycle_id, state.version, uuid4())
    rev = env.packet_context(
        review=ReviewTarget(
            implementation_attempt_id=dev_id,
            implementation_session_id=dev.attempt.session_id,
            head_sha=candidate,
            base_sha=dev.packet.base_sha,
        )
    )
    rev_id = rev.attempt.attempt_id
    coordinator.prepare(env.id, state.lifecycle_id, rev, state.version)
    asyncio.run(coordinator.dispatch(env.id, rev_id, BoundaryEvidence()))
    state = lifecycle.store.get(state.lifecycle_id)
    assert state.phase == "REV" and state.used_attempts == (dev_id, rev_id)
    assert lifecycle.store.get_preparation(rev_id).phase == "registered"
    assert runner.handles[rev_id].request.base_sha == candidate != env.run.head_sha
    assert list(runner.handles) == [dev_id, rev_id]
    assert monitor.await_count == 2
    assert env.store.get(env.id).reserved_seconds == 1200
    assert len(reservation_state(env.engine)[batch_attempts.fullname]) == 2
    with pytest.raises((BatchRejected, LifecycleRejected)):
        asyncio.run(coordinator.dispatch(env.id, rev_id, BoundaryEvidence()))
    assert monitor.await_count == 2
    return state, record, rev


@pytest.mark.parametrize("termination", ["cancelled", "timeout"])
def test_running_startup_unwinds_owned_lock_and_preserves_ambiguous_intent(
    prepared_git: tuple[Env, BatchCoordinator, PacketContext, OwnedRunner],
    monkeypatch: pytest.MonkeyPatch,
    termination: str,
) -> None:
    env, coordinator, context, runner = prepared_git
    lifecycle = coordinator.lifecycle
    monitor = install_synthetic_startup(lifecycle.scheduler, runner, monkeypatch)
    attempt = context.attempt.attempt_id

    async def interrupted_start(_: ExecutionRequest) -> Any:
        entered.set()
        if termination == "timeout":
            async with asyncio.timeout(0):
                await asyncio.Event().wait()
        await asyncio.Event().wait()

    async def exercise() -> None:
        task = asyncio.create_task(coordinator.dispatch(env.id, attempt, BoundaryEvidence()))
        await asyncio.wait_for(entered.wait(), 10)
        if termination == "cancelled":
            task.cancel()
        with pytest.raises(asyncio.CancelledError if termination == "cancelled" else TimeoutError):
            await task

    entered = asyncio.Event()
    monkeypatch.setattr(runner, "start", interrupted_start)
    asyncio.run(exercise())
    monitor.assert_not_awaited()
    assert not runner.handles
    assert lifecycle.store.get_preparation(attempt).phase == "reconciling"
    assert env.store.get(env.id).reserved_seconds == context.attempt.time_budget_seconds
    with env.engine.connect() as c:
        assert c.scalar(select(execution_slot.c.active_attempt_id)) == attempt
    with coordinator.branches.guard_head(env.run.branch, env.run.head_sha):
        pass
