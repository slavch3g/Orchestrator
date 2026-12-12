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
from typing import cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, Engine, delete, event, insert, select, text
from sqlalchemy.exc import DBAPIError

from orchestrator.application.batch import BatchCoordinator
from orchestrator.application.control import ControlService
from orchestrator.application.lifecycle import CorrectionLifecycle
from orchestrator.application.policy_packets import compile_packet, pin_batch
from orchestrator.application.supervisor import plan_evening
from orchestrator.domain.authorization import AuthorizationDenied
from orchestrator.domain.batch import BatchRejected, BatchRun
from orchestrator.domain.handoffs import WorktreeRecord
from orchestrator.domain.integration_completion import (
    CleanupProof,
    IntegrationPlan,
    IntegrationRecord,
    MergeProof,
)
from orchestrator.domain.jobs import CheckpointSpec, IdempotencyConflict, JobClaim, JobRecord
from orchestrator.domain.lifecycle import CIEvidence, LifecycleRejected, PreparationIntent
from orchestrator.domain.policy import PacketAttempt
from orchestrator.domain.scheduler import BoundaryEvidence
from orchestrator.integrations.batch import GitBatchBranches
from orchestrator.persistence.authorization import PostgresAuthorizationStore
from orchestrator.persistence.authorization_tables import authorized_attempts
from orchestrator.persistence.batch import PostgresBatchStore
from orchestrator.persistence.batch_tables import batch_attempts, batch_events, batch_runs
from orchestrator.persistence.completion_tables import integrations
from orchestrator.persistence.control_events import PostgresControlStore, control_events
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.lifecycle_tables import preparation_events, preparation_intents
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.routing import PostgresRoutingAuthority
from orchestrator.policies import load_policy
from tests.integration.test_job_queue import spec
from tests.unit import test_control_plane, test_supervisor_planning
from tests.unit.test_supervisor_planning import command, prepared_control
from tests.unit.test_worktree_handoffs import git


class Env:
    def __init__(self, engine: Engine, monkeypatch: pytest.MonkeyPatch, *, base_sha: str) -> None:
        self.engine = engine
        self.auth = PostgresAuthorizationStore(engine)
        now = self.auth.current_time()
        monkeypatch.setattr(test_control_plane, "NOW", now)
        monkeypatch.setattr(test_supervisor_planning, "NOW", now)
        self.c, source, self.proposal = prepared_control(base_sha=base_sha)
        self.source = source
        service = self.service = ControlService(
            PostgresControlStore(engine), self.c.auth, self.c.safety, self.auth.current_time, source
        )
        service.execute(self.c.owner, command("plan", self.proposal))
        service.execute(self.c.owner, command("authorize", self.proposal, 1))
        self.manifest = service.approved_manifest(self.c.owner, self.proposal.batch_id)
        self.auth.approve_manifest(self.manifest)
        self.store = PostgresBatchStore(engine)
        self.id = self.manifest.batch_id
        self.run = self.store.create(self.id)

    def select(self, *eligible: str) -> None:
        self.run = self.store.select(self.id, self.run.version, tuple(eligible), self.run.head_sha)

    def intent(self, seconds: float = 600) -> PreparationIntent:
        identifier = self.run.active_issue
        assert identifier is not None
        permission = next(
            t for t in self.manifest.tasks if t.issue_id == identifier and t.role == "DEV"
        )
        queue = PostgresJobQueue(self.engine)
        queue.enqueue(
            spec(
                issue_id=identifier,
                batch_id=self.id,
                manifest_revision=self.manifest.revision,
                manifest_hash=self.manifest.digest,
                policy_revision=self.manifest.policy_revision,
                base_sha=self.run.head_sha,
                scope_hash=permission.scope_hash,
                model="gpt-6.1-sol",
                max_attempts=permission.max_attempts,
                time_budget_seconds=seconds,
            )
        )
        claim = queue.claim("test-no-provider", uuid4())
        assert claim is not None
        self.auth.check_attempt(claim.attempt.identity)
        proof = PostgresRoutingAuthority(self.engine).current_base(self.id, identifier)
        attempt = PacketAttempt(
            attempt_id=claim.attempt.attempt_id,
            session_id=uuid4(),
            role="DEV",
            number=1,
            correction_round=0,
            deadline=claim.attempt.deadline,
            time_budget_seconds=seconds,
            model="gpt-6.1-sol",
            reasoning="xhigh",
            funding_mode="subscription",
            sandbox="workspace-write",
            policy_pin=pin_batch(self.manifest, load_policy(), proof),
        )
        assert self.proposal.supervisor_plan is not None
        task = next(
            t.input.snapshot
            for t in self.proposal.supervisor_plan.ordered_tasks
            if t.input.snapshot.issue_id == identifier
        )
        packet = compile_packet(
            load_policy(),
            self.manifest,
            JobClaim(job=claim.job, attempt=claim.attempt),
            attempt,
            task,
            self.auth.current_time(),
        )
        now = self.auth.current_time()
        worktree = WorktreeRecord(
            ownership_id=uuid4(),
            repository=self.manifest.repository,
            issue_id=identifier,
            attempt_id=attempt.attempt_id,
            session_id=attempt.session_id,
            role="DEV",
            packet_hash=packet.digest,
            authorized_base_sha=self.run.head_sha,
            checkout_sha=self.run.head_sha,
            path="synthetic-test-worktree",
            branch=identifier.lower() + "-test",
            created_at=now,
        )
        intent = PreparationIntent(
            lifecycle_id=uuid4(),
            lifecycle_version=0,
            packet=packet,
            worktree=worktree,
            lease_identity=claim.attempt.identity,
            request_hash="a" * 64,
            deadline=claim.attempt.deadline,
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
    engine: Engine, monkeypatch: pytest.MonkeyPatch, *, base_sha: str = "b" * 40
) -> Iterator[Env]:
    value = Env(engine, monkeypatch, base_sha=base_sha)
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
    sync.reconcile.side_effect = lambda *_: try_move("sync")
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
    sync.reconcile.assert_called_once()
    sync.verify_synchronized.assert_called_once()
    with pytest.raises(BatchRejected):
        coordinator.complete(env.id, record.plan.operation_id)
    assert reservation_state(env.engine) == after
    sync.reconcile.assert_called_once()


def test_completion_sync_retry_rechecks_target_after_restart(
    selected_git: tuple[Env, BatchCoordinator], tmp_path: Path
) -> None:
    env, coordinator = selected_git
    record, _ = integrated_git(env, coordinator, tmp_path)
    assert record.merge is not None
    merge = record.merge.merge_sha
    ref = f"refs/heads/{env.run.branch}"
    cast(Mock, coordinator.sync).reconcile.side_effect = InterruptedError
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
    sync.reconcile.assert_called_once()
    sync.verify_synchronized.assert_called_once()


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


def test_budget_exhaustion_preserves_prior_holds(env: Env) -> None:
    env.select("LLM-101")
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
    with pytest.raises(BatchRejected):
        env.store.reserve(env.id, intent)
    assert env.store.get(env.id).reserved_seconds == 3900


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
