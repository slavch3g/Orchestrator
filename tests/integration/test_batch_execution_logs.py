"""Consecutive batch selection through durable Linear synchronization."""

import asyncio
import hashlib
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, delete, text

from orchestrator.application.batch import BatchCoordinator
from orchestrator.application.control import ControlService
from orchestrator.application.integration_completion import IntegrationCompletion
from orchestrator.application.linear_sync import BEGIN, SyncConflict, canonical_projection
from orchestrator.control.hosted import create_hosted_app
from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.control import ControlCommand
from orchestrator.domain.handoffs import HandoffContext, REVHandoff
from orchestrator.domain.intake import (
    REQUIREMENTS_V1,
    BacklogPage,
    IssueContentRule,
    IssueIdentity,
    LinearIssue,
    acceptance_content_digest,
)
from orchestrator.domain.integration_completion import IntegrationPlan
from orchestrator.domain.lifecycle import CIEvidence
from orchestrator.domain.linear_sync import (
    AuthorizedIssueProjection,
    IssueProjection,
    LinearSyncPatch,
    LinearSyncView,
    PhaseCatalog,
    SyncGrant,
)
from orchestrator.domain.scheduler import BoundaryEvidence
from orchestrator.integrations.batch import BatchIntakeAuthority
from orchestrator.integrations.linear_intake import IntakeRejected, LinearIntakeAdapter
from orchestrator.integrations.linear_sync import LinearSyncAdapter
from orchestrator.integrations.source_cleanup import GitSourceCleanup
from orchestrator.persistence.batch import PostgresBatchStore
from orchestrator.persistence.batch_tables import batch_attempts, batch_events
from orchestrator.persistence.control_events import PostgresControlStore
from orchestrator.persistence.integration_completion import PostgresIntegrationStore
from orchestrator.persistence.sync_checkpoints import PostgresSyncCheckpointStore, sync_checkpoints
from tests.integration.test_batch_store import (
    Env,
    authorized_env,
    git_coordinator,
    prepare_git,
    reservation_state,
    start_batch_review,
)
from tests.integration.test_integration_completion import Boundary
from tests.integration.test_leases import Verifier
from tests.integration.test_lifecycle import Environment
from tests.unit.test_control_plane import WORKER_TOKEN
from tests.unit.test_linear_sync import Client, proof, record
from tests.unit.test_worktree_handoffs import evidence, git, validation


class LinearRemote:
    def __init__(self, env: Env, checkpoints: PostgresSyncCheckpointStore) -> None:
        template = Client()
        task = env.proposal.tasks[0]
        self.durable = checkpoints
        self.identity = task.identity
        self.issues = env.c.safety.issues
        source = self.issues[task.identity.id]
        self.view = template.view.model_copy(
            update={
                "identity": self.identity,
                "title": source.title,
                "description": source.description,
                "status": source.state,
            }
        )
        self.catalog = template.catalog
        self.writes: list[LinearSyncPatch] = []
        self.failure = ""
        self.current_projection: AuthorizedIssueProjection | None = None

    def current(self, identity: IssueIdentity) -> AuthorizedIssueProjection | None:
        return self.current_projection if identity == self.identity else None

    def issue(self, identity: IssueIdentity) -> LinearSyncView:
        assert identity == self.identity
        return self.view

    def read_issue(self, identity: UUID) -> LinearIssue | None:
        issue = self.issues.get(identity)
        if identity != self.identity.id or issue is None:
            return issue
        return issue.model_copy(
            update={
                "title": self.view.title,
                "description": self.view.description,
                "state": self.view.status,
                "state_type": {"Todo": "unstarted", "In Progress": "started", "Done": "completed"}[
                    self.view.status
                ],
            }
        )

    def phase_catalog(self) -> PhaseCatalog:
        return self.catalog

    def apply_if_unchanged(
        self, expected: LinearSyncView, patch: LinearSyncPatch, grant: SyncGrant
    ) -> bool:
        current = self.current(grant.identity)
        checkpoint = self.durable.read(grant.identity)
        if (
            current is None
            or current.grant != grant
            or expected != self.view
            or checkpoint is None
            or checkpoint.generation != patch.checkpoint_generation
            or patch.projection_revision != current.projection.revision
            or patch.projection_sha256
            != hashlib.sha256(
                canonical_projection(current.projection).model_dump_json().encode()
            ).hexdigest()
        ):
            return False
        self.writes.append(patch)
        self.view = self.view.model_copy(
            update={
                "status": patch.status,
                "description": patch.description,
                "label_ids": patch.label_ids,
                "version": str(len(self.writes) + 1),
            }
        )
        if self.failure == "readback":
            self.view = self.view.model_copy(update={"status": "In Progress"})
        elif self.failure == "lost_ack":
            raise ConnectionError("simulated lost Linear response")
        return True


class ReadRemote:
    def __init__(self, remote: LinearRemote) -> None:
        self.remote = remote

    def issue(self, issue_id: UUID) -> LinearIssue | None:
        return self.remote.read_issue(issue_id)

    def backlog(self, project_id: UUID, *, first: int, after: str | None) -> BacklogPage:
        raise AssertionError("batch intake must use explicitly authorized issues")


@pytest.fixture(autouse=True)
def clear_checkpoint(queue_engine: Engine) -> Iterator[None]:
    def clear() -> None:
        with queue_engine.begin() as connection:
            assert connection.scalar(text("SELECT current_database()")) == "orchestrator_test"
            connection.execute(
                text(
                    "ALTER TABLE audit.linear_sync_checkpoints "
                    "DISABLE TRIGGER preserve_linear_sync_history"
                )
            )
            connection.execute(
                delete(sync_checkpoints).where(sync_checkpoints.c.issue_id == UUID(int=101))
            )
            connection.execute(
                text(
                    "ALTER TABLE audit.linear_sync_checkpoints "
                    "ENABLE TRIGGER preserve_linear_sync_history"
                )
            )

    clear()
    try:
        yield
    finally:
        clear()


def reconnect(
    env: Env, coordinator: BatchCoordinator, monkeypatch: pytest.MonkeyPatch, remote: LinearRemote
) -> int:
    monkeypatch.setattr(env.c.safety, "issue", remote.read_issue)
    service = ControlService(
        PostgresControlStore(env.engine),
        env.c.auth,
        env.c.safety,
        env.auth.current_time,
        env.source,
        coordinator,
    )
    command = ControlCommand(
        request_id=uuid4(),
        action="worker_connect",
        manifest=env.proposal.reference(),
        expected_version=0,
        worker_id=env.c.worker.worker_id,
    )
    with TestClient(
        create_hosted_app(service, env.c.auth), base_url="https://control.example"
    ) as client:
        response = client.post(
            "/v1/commands",
            json=command.model_dump(mode="json"),
            headers={"Authorization": f"Bearer {WORKER_TOKEN}"},
        )
    if response.status_code == 200:
        assert response.json()["execution_allowed"] is False
        assert response.json()["stop_required"] is False
    return response.status_code


def integrate_a(
    env: Env,
    coordinator: BatchCoordinator,
    repository: Path,
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
    remote: LinearRemote,
) -> UUID:
    dev, runner = prepare_git(env, coordinator, repository, tmp_path_factory)
    state, dev_record, rev = start_batch_review(env, coordinator, dev, runner, monkeypatch)
    lifecycle = coordinator.lifecycle
    handle = runner.handles[rev.attempt.attempt_id]
    candidate = dev_record.report.candidate_sha
    report = REVHandoff(
        context=HandoffContext.from_packet(rev.packet),
        reviewed_head_sha=candidate,
        reviewed_base_sha=dev.packet.base_sha,
        dev_record_id=dev_record.record_id,
        verdict="PASS",
        findings=(),
        validations=(validation(),),
        evidence=(evidence(),),
        blockers=(),
        limitations=(),
    )
    runner.output(handle, report)
    now = env.auth.current_time()
    runner.results[rev.attempt.attempt_id] = runner.results[rev.attempt.attempt_id].model_copy(
        update={"started_at": now, "ended_at": now}
    )
    rev_record = asyncio.run(lifecycle.handoffs.accept_rev(handle, report))
    state = lifecycle.submit_rev(state.lifecycle_id, state.version, uuid4(), rev_record.record_id)
    verification = uuid4()
    state = lifecycle.reconcile(
        state.lifecycle_id, state.version, uuid4(), verification, Verifier(env.engine, verification)
    )
    assert state.phase == "VALIDATED"
    task = env.proposal.tasks[0]
    plan = IntegrationPlan(
        operation_id=uuid4(),
        lifecycle_id=state.lifecycle_id,
        lifecycle_version=state.version,
        policy_pin=rev.packet.attempt.policy_pin,
        issue_id=task.identity.identifier,
        kind="issue",
        source=dev_record.session.worktree.branch,
        target=env.run.branch,
        head=candidate,
        base=dev.packet.base_sha,
        pr_number=1,
        route_revision="synthetic-batch-route",
    )
    # Reuse the simulated GitHub transport. The integration store, independent
    # receipts, deterministic checks and owned local Git cleanup are real.
    remote_facts = Boundary(
        cast(
            Environment,
            SimpleNamespace(
                h=SimpleNamespace(repo=repository),
                clock=SimpleNamespace(utcnow=env.auth.current_time),
            ),
        ),
        plan,
    )
    git(repository, "switch", env.run.branch)
    git(repository, "update-ref", "refs/remotes/origin/" + plan.source, plan.head)
    integration = IntegrationCompletion(
        PostgresIntegrationStore(env.engine),
        lifecycle.handoffs.records,
        remote_facts,
        remote_facts,
        GitSourceCleanup(lifecycle.handoffs.worktrees, env.auth.current_time),
        remote_facts,
        env.auth.current_time,
    ).run(plan)
    assert integration.phase == "done", integration
    assert remote_facts.merges == remote_facts.deletes == 1
    assert integration.merge is not None and integration.cleanup is not None
    assert not Path(dev_record.session.worktree.path).exists()
    merge = integration.merge
    cast(Mock, coordinator.ci).observe.return_value = CIEvidence(
        head_sha=merge.merge_sha,
        base_sha=merge.base,
        run_id="synthetic-parent-CI",
        observed_at=env.auth.current_time(),
        checks={name: "success" for name in ("quality", "tests (3.12.16)", "tests (3.15)")},
    )
    dev_id, rev_id, cleanup_id = map(
        str, (dev.attempt.attempt_id, rev.attempt.attempt_id, plan.operation_id)
    )
    remote.current_projection = AuthorizedIssueProjection(
        grant=SyncGrant(
            manifest=env.run.reference,
            identity=task.identity,
            project_id=env.proposal.project_id,
            repository=env.proposal.repository,
            valid_from=env.proposal.valid_from,
            expires_at=env.proposal.expires_at,
            allow_sync=True,
            approved_content_sha256=task.content_sha256,
            issue_content_rule=env.proposal.issue_content_rule,
        ),
        projection=canonical_projection(
            IssueProjection(
                revision=1,
                stage="merged",
                attempts=(
                    record(dev_id, outcome="passed", candidate_sha=merge.head, base_sha=merge.base),
                    record(
                        rev_id,
                        role="REV",
                        outcome="passed",
                        candidate_sha=merge.head,
                        base_sha=merge.base,
                    ),
                    record(
                        cleanup_id,
                        operation="cleanup",
                        outcome="passed",
                        merge_sha=merge.merge_sha,
                        candidate_sha=merge.head,
                        base_sha=merge.base,
                    ),
                ),
                integration=proof(
                    head_sha=merge.head,
                    base_sha=merge.base,
                    merge_sha=merge.merge_sha,
                    dev_attempt_id=dev_id,
                    rev_attempt_id=rev_id,
                    cleanup_attempt_id=cleanup_id,
                    remote_cleanup_verified=integration.cleanup.remote_absent,
                    local_cleanup_verified=integration.cleanup.local_absent,
                    cleanup_logged=True,
                ),
            )
        ),
    )
    return plan.operation_id


@contextmanager
def two_task_batch(
    queue_engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    rule: IssueContentRule | None = REQUIREMENTS_V1,
) -> Iterator[tuple[Env, BatchCoordinator, LinearRemote]]:
    git(tmp_path, "init", "-b", "develop")
    git(tmp_path, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
    git(tmp_path, "commit", "--allow-empty", "-m", "approved anchor")
    anchor = git(tmp_path, "rev-parse", "HEAD")
    with authorized_env(
        queue_engine, monkeypatch, base_sha=anchor, two_tasks=True, issue_content_rule=rule
    ) as env:
        durable = PostgresSyncCheckpointStore(env.engine)
        remote = LinearRemote(env, durable)
        coordinator = git_coordinator(env, tmp_path)
        coordinator.intake = LinearIntakeAdapter(
            ReadRemote(remote), BatchIntakeAuthority(env.store), env.auth.current_time
        )
        coordinator.sync = LinearSyncAdapter(remote, remote, env.auth.current_time, durable)
        env.run = coordinator.open(env.id)
        yield env, coordinator, remote


@pytest.mark.parametrize(
    "case",
    [
        "legacy",
        "lost_ack",
        "lost_batch_ack",
        "readback",
        "stale_ref",
        "revoked",
        "tampered",
        "title",
        "outside",
        "removed",
        "duplicated",
        "phase",
    ],
)
def test_two_task_completion(
    queue_engine: Engine,
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    rule = None if case == "legacy" else REQUIREMENTS_V1
    with two_task_batch(queue_engine, tmp_path, monkeypatch, rule=rule) as (
        env,
        coordinator,
        remote,
    ):
        anchor = env.run.anchor_sha
        durable = remote.durable
        first, second = env.proposal.tasks
        with pytest.raises(IntakeRejected, match="dependency not ready"):
            coordinator.intake.intake(env.run.reference, second.identity)
        assert reconnect(env, coordinator, monkeypatch, remote) == 200
        remote.view = remote.view.model_copy(update={"status": "Done"})
        assert reconnect(env, coordinator, monkeypatch, remote) == 403
        with pytest.raises(BatchRejected, match="no currently eligible approved task"):
            coordinator.select(env.id)
        remote.view = remote.view.model_copy(update={"status": "Todo"})
        env.run = coordinator.select(env.id)
        assert env.run.active_issue == first.identity.identifier
        operation = integrate_a(env, coordinator, tmp_path, tmp_path_factory, monkeypatch, remote)
        before = reservation_state(env.engine)
        initial = remote.view

        if case == "lost_batch_ack":

            def lose_batch_ack(*_: object) -> None:
                raise ConnectionError("simulated loss before batch acknowledgment commits")

            monkeypatch.setattr(coordinator.store, "acknowledge_sync", lose_batch_ack)
        if case == "readback":
            remote.failure = "readback"
            with pytest.raises(SyncConflict, match="readback mismatch"):
                coordinator.complete(env.id, operation)
        elif case == "legacy":
            with pytest.raises(SyncConflict, match="explicit approved manifest refresh required"):
                coordinator.complete(env.id, operation)
        else:
            remote.failure = "lost_ack" if case != "lost_batch_ack" else ""
            with pytest.raises(ConnectionError):
                coordinator.complete(env.id, operation)

        pending = env.store.get(env.id)
        assert pending.sync_pending == first.identity.identifier
        assert pending.completed == (first.identity.identifier,)
        assert pending.head_sha != anchor
        checkpoint = durable.read(first.identity)
        assert checkpoint is not None and checkpoint.confirmed == (
            case in {"legacy", "lost_batch_ack"}
        )
        assert len(remote.writes) == 1
        assert reconnect(env, coordinator, monkeypatch, remote) == 403
        with pytest.raises(BatchRejected):
            coordinator.select(env.id)
        assert env.store.get(env.id) == pending

        env.engine.dispose()
        store = PostgresBatchStore(env.engine)
        remote.durable = PostgresSyncCheckpointStore(env.engine)
        restarted = BatchCoordinator(
            store,
            coordinator.branches,
            LinearIntakeAdapter(
                ReadRemote(remote), BatchIntakeAuthority(store), env.auth.current_time
            ),
            coordinator.lifecycle,
            LinearSyncAdapter(remote, remote, env.auth.current_time, remote.durable),
            coordinator.ci,
        )
        if case == "stale_ref":
            git(tmp_path, "update-ref", f"refs/heads/{pending.branch}", anchor, pending.head_sha)
        if case == "revoked":
            env.auth.revoke(env.manifest.approval_id)
        changes = {
            "tampered": {
                "description": remote.view.description.replace("Agent execution log", "Forged log")
            },
            "title": {"title": remote.view.title + " changed"},
            "outside": {"description": "changed requirement\n" + remote.view.description},
            "removed": {"description": initial.description},
            "duplicated": {"description": remote.view.description + "\n" + BEGIN},
            "phase": {"status": "In Progress"},
        }
        if case in changes:
            remote.view = remote.view.model_copy(update=changes[case])
        if case not in {"lost_ack", "lost_batch_ack"}:
            with pytest.raises((BatchRejected, SyncConflict)):
                restarted.synchronize(env.id)
            assert reconnect(env, restarted, monkeypatch, remote) == 403
            assert store.get(env.id) == pending
            assert len(remote.writes) == 1
            return

        resumed = restarted.synchronize(env.id)
        assert resumed.sync_pending is None and resumed.version == pending.version + 1
        assert remote.view.status == "Done" and len(remote.writes) == 1
        assert restarted.synchronize(env.id) == resumed
        after = reservation_state(env.engine)
        assert len(after[batch_events.fullname]) == len(before[batch_events.fullname]) + 2
        assert after[batch_attempts.fullname] == before[batch_attempts.fullname]
        assert resumed.reserved_seconds == pending.reserved_seconds == 1200
        assert reconnect(env, restarted, monkeypatch, remote) == 200
        original = remote.view
        remote.view = remote.view.model_copy(update={"description": initial.description})
        with pytest.raises(SyncConflict):
            restarted.select(env.id)
        assert reconnect(env, restarted, monkeypatch, remote) == 403
        remote.view = original
        second_original = remote.issues[second.identity.id]
        remote.issues[second.identity.id] = second_original.model_copy(
            update={"description": second_original.description + "\nChanged acceptance"}
        )
        with pytest.raises(BatchRejected, match="no currently eligible approved task"):
            restarted.select(env.id)
        remote.issues[second.identity.id] = second_original
        selected = restarted.select(env.id)
        assert selected.active_issue == second.identity.identifier
        assert selected.head_sha == pending.head_sha
        operation_id = uuid4()
        job = restarted.enqueue(env.id, "DEV", operation_id, 300)
        assert restarted.enqueue(env.id, "DEV", operation_id, 300) == job
        assert job.issue_id == second.identity.identifier
        assert job.base_sha == pending.head_sha and job.manifest_hash == env.manifest.digest
        assert store.get(env.id).reserved_seconds == 1200


@pytest.mark.parametrize(
    "change",
    ["legacy_rule", "legacy_refresh", "legacy_text", "versioned_rule", "versioned_digest"],
)
def test_completion_requires_the_approved_rule_and_digest(
    queue_engine: Engine,
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    rule = None if change.startswith("legacy") else REQUIREMENTS_V1
    with two_task_batch(queue_engine, tmp_path, monkeypatch, rule=rule) as (
        env,
        coordinator,
        remote,
    ):
        env.run = coordinator.select(env.id)
        operation = integrate_a(env, coordinator, tmp_path, tmp_path_factory, monkeypatch, remote)
        current = remote.current_projection
        assert current is not None
        original = remote.view

        if change == "legacy_refresh":
            with pytest.raises(SyncConflict, match="explicit approved manifest refresh"):
                coordinator.complete(env.id, operation)
            assert remote.view.status == "Done" and len(remote.writes) == 1
        elif change == "legacy_text":
            remote.view = original.model_copy(update={"description": original.description + " "})
            with pytest.raises(SyncConflict, match="explicit approved manifest refresh"):
                coordinator.complete(env.id, operation)
            assert not remote.writes and remote.durable.read(remote.identity) is None
        else:
            replacement = {
                "legacy_rule": REQUIREMENTS_V1,
                "versioned_rule": None,
                "versioned_digest": REQUIREMENTS_V1,
            }[change]
            digest = acceptance_content_digest(
                original.title, original.description, rule=replacement
            )
            if change == "versioned_digest":
                digest = "f" * 64
            remote.current_projection = current.model_copy(
                update={
                    "grant": current.grant.model_copy(
                        update={
                            "issue_content_rule": replacement,
                            "approved_content_sha256": digest,
                        }
                    )
                }
            )
            with pytest.raises(
                SyncConflict, match="sync grant does not match approved issue content"
            ):
                coordinator.complete(env.id, operation)
            assert remote.view == original
            assert not remote.writes and remote.durable.read(remote.identity) is None

        pending = env.store.get(env.id)
        assert pending.sync_pending == env.proposal.tasks[0].identity.identifier
        assert pending.reference == env.run.reference and pending.reserved_seconds == 1200
        ledger = reservation_state(env.engine)
        checkpoint = remote.durable.read(remote.identity)
        write_count = len(remote.writes)
        if change == "legacy_refresh":
            digest = acceptance_content_digest(remote.view.title, remote.view.description)
            remote.current_projection = current.model_copy(
                update={
                    "grant": current.grant.model_copy(update={"approved_content_sha256": digest})
                }
            )
        expected = (
            "explicit approved manifest refresh"
            if change == "legacy_text"
            else "sync grant does not match"
        )
        with pytest.raises(SyncConflict, match=expected):
            coordinator.synchronize(env.id)
        with pytest.raises(BatchRejected, match="completion synchronization is pending"):
            coordinator.select(env.id)
        assert reservation_state(env.engine) == ledger
        assert remote.durable.read(remote.identity) == checkpoint
        assert len(remote.writes) == write_count


@pytest.mark.parametrize(
    ("when", "change"),
    [
        ("before_write", "dependency"),
        ("during_write", "dependency"),
        ("after_ack", "dependency"),
        ("after_ack", "dependency_status"),
        ("after_ack", "parent"),
        ("after_ack", "project"),
    ],
)
def test_completed_issue_scope_must_still_match_approval(
    queue_engine: Engine,
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
    when: str,
    change: str,
) -> None:
    with two_task_batch(queue_engine, tmp_path, monkeypatch) as (env, coordinator, remote):
        first, second = env.proposal.tasks
        env.run = coordinator.select(env.id)
        operation = integrate_a(env, coordinator, tmp_path, tmp_path_factory, monkeypatch, remote)
        original = remote.issues[first.identity.id]
        ready_dependency = remote.issues[first.dependencies[0].id]
        write = remote.apply_if_unchanged

        def drift() -> None:
            added = IssueIdentity(id=uuid4(), identifier="LLM-901")
            if change == "dependency_status":
                remote.issues[ready_dependency.identity.id] = ready_dependency.model_copy(
                    update={"state": "Todo", "state_type": "unstarted"}
                )
            else:
                changes: dict[str, dict[str, object]] = {
                    "dependency": {"dependencies": (*original.dependencies, added)},
                    "parent": {"parent_id": added.id},
                    "project": {"project_id": uuid4()},
                }
                remote.issues[first.identity.id] = original.model_copy(update=changes[change])

        if when == "after_ack":
            before = coordinator.complete(env.id, operation)
            ledger = reservation_state(env.engine)
            checkpoint = remote.durable.read(first.identity)
            drift()
            with pytest.raises(IntakeRejected):
                coordinator.select(env.id)
            assert reservation_state(env.engine) == ledger
            assert remote.durable.read(first.identity) == checkpoint
            assert env.store.get(env.id) == before
            assert env.store.get(env.id).sync_pending is None
        else:
            if when == "during_write":

                def drift_after_write(
                    expected: LinearSyncView, patch: LinearSyncPatch, grant: SyncGrant
                ) -> bool:
                    applied = write(expected, patch, grant)
                    drift()
                    return applied

                monkeypatch.setattr(remote, "apply_if_unchanged", drift_after_write)
            else:
                drift()
            with pytest.raises(IntakeRejected, match="dependency snapshot changed"):
                coordinator.complete(env.id, operation)
            before = env.store.get(env.id)
            assert before.sync_pending == first.identity.identifier
            assert before.completed == (first.identity.identifier,)
            ledger = reservation_state(env.engine)
            with pytest.raises(IntakeRejected, match="dependency snapshot changed"):
                coordinator.synchronize(env.id)
            assert reservation_state(env.engine) == ledger
            assert len(remote.writes) == int(when == "during_write")
            if when == "before_write":
                assert remote.durable.read(first.identity) is None

        remote.issues[first.identity.id] = original
        remote.issues[ready_dependency.identity.id] = ready_dependency
        if when == "during_write":
            monkeypatch.setattr(remote, "apply_if_unchanged", write)
        synced = coordinator.synchronize(env.id)
        assert synced.sync_pending is None and synced.reserved_seconds == before.reserved_seconds
        assert len(remote.writes) == 1
        assert coordinator.select(env.id).active_issue == second.identity.identifier


@pytest.mark.parametrize("action", ["enqueue", "prepare", "dispatch"])
@pytest.mark.parametrize("change", ["text", "dependency"])
def test_selected_task_drift_stops_before_new_actions(
    queue_engine: Engine,
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
    action: str,
    change: str,
) -> None:
    with two_task_batch(queue_engine, tmp_path, monkeypatch) as (env, coordinator, remote):
        _, second = env.proposal.tasks
        env.run = coordinator.select(env.id)
        operation = integrate_a(env, coordinator, tmp_path, tmp_path_factory, monkeypatch, remote)
        assert coordinator.complete(env.id, operation).sync_pending is None
        env.run = coordinator.select(env.id)
        assert env.run.active_issue == second.identity.identifier
        lifecycle_id, enqueue_id = uuid4(), uuid4()
        if action in {"prepare", "dispatch"}:
            context, runner = prepare_git(
                env, coordinator, tmp_path, tmp_path_factory, prepare_attempt=action == "dispatch"
            )
        original = remote.issues[second.identity.id]
        added = IssueIdentity(id=uuid4(), identifier="LLM-902")
        update = (
            {"description": original.description + " "}
            if change == "text"
            else {"dependencies": (*original.dependencies, added)}
        )
        remote.issues[second.identity.id] = original.model_copy(update=update)
        ledger = reservation_state(env.engine)
        with pytest.raises(
            (IntakeRejected, SyncConflict), match="snapshot changed|requirements changed"
        ):
            if action == "enqueue":
                coordinator.enqueue(env.id, "DEV", enqueue_id, 300)
            elif action == "prepare":
                coordinator.prepare(env.id, lifecycle_id, context)
            else:
                asyncio.run(
                    coordinator.dispatch(env.id, context.attempt.attempt_id, BoundaryEvidence())
                )
        assert reservation_state(env.engine) == ledger
        assert env.store.get(env.id).reserved_seconds == 1200
        assert len(remote.writes) == 1
        remote.issues[second.identity.id] = original

        if action == "enqueue":
            job = coordinator.enqueue(env.id, "DEV", enqueue_id, 300)
            assert coordinator.enqueue(env.id, "DEV", enqueue_id, 300) == job
            assert job.issue_id == second.identity.identifier and job.base_sha == env.run.head_sha
        elif action == "prepare":
            coordinator.prepare(env.id, lifecycle_id, context)
            preparation = coordinator.lifecycle.store.get_preparation(context.attempt.attempt_id)
            assert preparation.lifecycle_id == lifecycle_id and preparation.phase == "prepared"
            assert not runner.handles
            assert env.store.get(env.id).reserved_seconds == 1200
        else:
            result = asyncio.run(
                coordinator.dispatch(env.id, context.attempt.attempt_id, BoundaryEvidence())
            )
            assert result.action == "blocked" and not runner.handles
            assert env.store.get(env.id).reserved_seconds == 1800


def test_selected_verified_in_progress_log_allows_authorized_work(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with two_task_batch(queue_engine, tmp_path, monkeypatch) as (env, coordinator, remote):
        first = env.proposal.tasks[0]
        env.run = coordinator.select(env.id)
        remote.current_projection = AuthorizedIssueProjection(
            grant=SyncGrant(
                manifest=env.run.reference,
                identity=first.identity,
                project_id=env.proposal.project_id,
                repository=env.proposal.repository,
                valid_from=env.proposal.valid_from,
                expires_at=env.proposal.expires_at,
                allow_sync=True,
                approved_content_sha256=first.content_sha256,
                issue_content_rule=env.proposal.issue_content_rule,
            ),
            projection=IssueProjection(revision=1, stage="dev"),
        )
        assert coordinator.sync.reconcile(first.identity, env.run.reference).changed
        assert remote.view.status == "In Progress"
        with pytest.raises(IntakeRejected, match="not eligible for new intake"):
            coordinator.intake.intake(env.run.reference, first.identity)
        op = uuid4()
        original = coordinator.enqueue(env.id, "DEV", op, 300)
        assert coordinator.enqueue(env.id, "DEV", op, 300) == original
        assert reconnect(env, coordinator, monkeypatch, remote) == 200
        ledger = reservation_state(env.engine)
        remote.view = remote.view.model_copy(update={"description": remote.view.description + " "})
        with pytest.raises(SyncConflict, match="registered suffix"):
            coordinator.enqueue(env.id, "DEV", uuid4(), 300)
        assert reservation_state(env.engine) == ledger
        assert len(remote.writes) == 1
