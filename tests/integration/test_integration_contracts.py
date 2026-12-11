"""One PostgreSQL schema supports the four scoped contracts without live dispatch."""

from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import Engine, text

from orchestrator.application.control import ControlService
from orchestrator.application.github import GitHubRejected
from orchestrator.application.linear_sync import SyncConflict
from orchestrator.domain.control import Action, ControlCommand
from orchestrator.domain.intake import IntakeTask, acceptance_content_digest, issue_content_digest
from orchestrator.domain.linear_sync import LinearSyncPatch, LinearSyncView, SyncGrant
from orchestrator.integrations.control_intake import ControlIntakeAuthority
from orchestrator.integrations.github import GitHubOperationsAdapter
from orchestrator.integrations.github_workflow import SyncGitHubWorkflow
from orchestrator.integrations.linear_intake import IntakeRejected, LinearIntakeAdapter
from orchestrator.integrations.linear_sync import LinearSyncAdapter
from orchestrator.persistence.control_events import PostgresControlStore
from orchestrator.persistence.sync_checkpoints import PostgresSyncCheckpointStore
from tests.unit.test_control_plane import BATCH, NOW, Context, draft, issue
from tests.unit.test_github_operations import Authority, GitHub, Local, Reviews, grant
from tests.unit.test_github_workflow import Records
from tests.unit.test_linear_intake import MockLinear
from tests.unit.test_linear_sync import IDENTITY, Client, Source, proof, record


class DurableClient(Client):
    def __init__(self, checkpoints: PostgresSyncCheckpointStore) -> None:
        super().__init__()
        self.persisted = checkpoints

    def apply_if_unchanged(
        self, expected: LinearSyncView, patch: LinearSyncPatch, permission: SyncGrant
    ) -> bool:
        self.checkpoints.state = self.persisted.read(IDENTITY)
        return super().apply_if_unchanged(expected, patch, permission)


def test_control_intake_sync_and_github_preserve_explicit_approval_boundaries(
    queue_engine: Engine,
) -> None:
    context = Context()
    context.safety.base_sha = lambda: "c" * 40  # type: ignore[method-assign]
    control = PostgresControlStore(queue_engine)
    service = ControlService(control, context.auth, context.safety, lambda: NOW)
    source = Source()
    assert source.value is not None
    source.value = source.value.model_copy(
        update={
            "grant": source.value.grant.model_copy(
                update={
                    "valid_from": NOW - timedelta(minutes=1),
                    "expires_at": NOW + timedelta(hours=1),
                }
            )
        }
    )
    dev, rev = record(outcome="passed"), record("rev-1", role="REV", outcome="passed")
    source.advance(
        stage="review_passed", current_attempt_id="rev-1", attempts=(dev, rev), integration=proof()
    )
    checkpoints = PostgresSyncCheckpointStore(queue_engine)
    client = DurableClient(checkpoints)
    client.source = source
    linear = issue(55).model_copy(
        update={"title": client.view.title, "description": client.view.description}
    )
    context.safety.issues = {IDENTITY.id: linear}
    candidate = draft().model_copy(
        update={
            "base_sha": "c" * 40,
            "tasks": (
                IntakeTask(
                    identity=IDENTITY,
                    content_sha256=issue_content_digest(linear),
                    dependencies=(),
                    risk="low",
                    kind="ordinary",
                ),
            ),
        }
    )

    def command(action: Action, manifest: object = None) -> ControlCommand:
        current = control.read(BATCH)
        return ControlCommand.model_validate(
            {
                "request_id": uuid4(),
                "action": action,
                "expected_version": current.version if current else 0,
                "draft": candidate if action == "plan" else None,
                "manifest": None if action == "plan" else manifest,
            }
        )

    try:
        service.execute(context.owner, command("plan"))
        approved = service.execute(
            context.owner, command("authorize", candidate.reference())
        ).reference
        authority = ControlIntakeAuthority(control, lambda: NOW, context.safety)
        reader = MockLinear((linear,))
        intake = LinearIntakeAdapter(reader, authority, lambda: NOW)
        assert intake.intake(approved, IDENTITY).manifest == approved
        github, local, reviews, github_authority = GitHub(), Local(), Reviews(), Authority()
        permission = grant().model_copy(
            update={
                "identity": IDENTITY,
                "route": grant().route.model_copy(update={"head_branch": "llm-55-linear-sync"}),
            }
        )
        github_authority.value = permission
        github.snapshot = github.snapshot.model_copy(
            update={"head_branch": permission.route.head_branch}
        )
        github.receipt = github.receipt.model_copy(
            update={"source_branch": permission.route.head_branch}
        )
        github.runs = tuple(
            run.model_copy(update={"head_branch": permission.route.head_branch})
            for run in github.runs
        )
        github.refs[permission.route.head_branch] = permission.head_sha
        local.state = local.state.model_copy(update={"branch": permission.route.head_branch})
        reviews.value = reviews.value.model_copy(
            update={"head_branch": permission.route.head_branch, "dev": dev, "rev": rev}
        )
        sync = LinearSyncAdapter(source, client, lambda: NOW, checkpoints)
        workflow = SyncGitHubWorkflow(source, Records(source), sync, lambda: NOW, github_authority)
        adapter = GitHubOperationsAdapter(
            github_authority, github, reviews, local, workflow, lambda: NOW
        )
        with pytest.raises(GitHubRejected):
            adapter.squash(
                IDENTITY, approved, permission.operation_id
            )  # Control approval does not grant GitHub writes.
        # Trusted explicit synchronization permission is independent of control approval.
        source.value = source.value.model_copy(
            update={"grant": source.value.grant.model_copy(update={"manifest": approved})}
        )
        assert sync.reconcile(IDENTITY, approved).manifest_refresh_required
        linear = linear.model_copy(
            update={
                "description": client.view.description,
                "state": "In Review",
                "state_type": "started",
            }
        )
        reader.issues[IDENTITY.id] = linear
        context.safety.issues[IDENTITY.id] = linear
        with pytest.raises(IntakeRejected):
            intake.intake(approved, IDENTITY)  # Started work cannot re-enter fresh intake.
        service.execute(context.owner, command("pause", approved))
        candidate = candidate.model_copy(
            update={
                "revision": 2,
                "tasks": (
                    candidate.tasks[0].model_copy(
                        update={"content_sha256": issue_content_digest(linear)}
                    ),
                ),
            }
        )
        service.execute(context.owner, command("plan"))
        refreshed = service.execute(
            context.owner, command("authorize", candidate.reference())
        ).reference
        # Distinct trusted write grants are explicitly refreshed;
        # the control command never generates them.
        source.value = source.value.model_copy(
            update={
                "grant": source.value.grant.model_copy(
                    update={
                        "manifest": refreshed,
                        "approved_content_sha256": acceptance_content_digest(
                            client.view.title, client.view.description
                        ),
                    }
                )
            }
        )
        permission = permission.model_copy(update={"manifest": refreshed})
        github_authority.value = permission
        merged = adapter.squash(IDENTITY, refreshed, permission.operation_id)
        assert merged.synchronization.manifest_refresh_required and github.merges == 1
        with pytest.raises(SyncConflict):
            adapter.cleanup(IDENTITY, refreshed, permission.operation_id)
        assert not github.deletes and not local.deleted
        with queue_engine.connect() as connection:
            assert connection.scalar(text("SELECT count(*) FROM orchestration.jobs")) == 0
            assert (
                connection.scalar(
                    text("SELECT active_attempt_id FROM orchestration.execution_slot")
                )
                is None
            )
        checkpoint = checkpoints.read(IDENTITY)
        assert checkpoint is not None and checkpoint.confirmed
        assert len(control.evidence(BATCH)) == 5
    finally:
        with queue_engine.begin() as connection:
            assert connection.scalar(text("SELECT current_database()")) == "orchestrator_test"
            for table, trigger in [
                ("control_events", "preserve_control_events"),
                ("linear_sync_checkpoints", "preserve_linear_sync_history"),
            ]:
                connection.execute(text(f"ALTER TABLE audit.{table} DISABLE TRIGGER {trigger}"))
                connection.execute(text(f"TRUNCATE audit.{table}"))
                connection.execute(text(f"ALTER TABLE audit.{table} ENABLE TRIGGER {trigger}"))
