"""Crash/revalidation regressions through the actual GitHub and sync adapters."""

from datetime import timedelta
from typing import Literal

import pytest

from orchestrator.application.github import GitHubRejected
from orchestrator.application.linear_sync import SyncConflict
from orchestrator.domain.github import CleanupEvidence, GitHubGrant
from orchestrator.domain.linear_sync import (
    LinearSyncPatch,
    LinearSyncView,
    SyncCheckpoint,
    SyncGrant,
    SyncResult,
)
from orchestrator.integrations.github import GitHubOperationsAdapter
from orchestrator.integrations.github_workflow import SyncGitHubWorkflow
from orchestrator.integrations.linear_sync import LinearSyncAdapter
from tests.unit.test_github_operations import Authority, GitHub, Local, Reviews, grant
from tests.unit.test_github_workflow import Records, approve
from tests.unit.test_linear_sync import IDENTITY, NOW, Client, Source, proof, record


class Harness:
    def __init__(self) -> None:
        self.source, self.client = Source(), Client()
        self.client.source = self.source
        dev, rev = record(outcome="passed"), record("rev-1", role="REV", outcome="passed")
        self.source.advance(
            stage="review_passed",
            attempts=(dev, rev),
            current_attempt_id="rev-1",
            integration=proof(),
        )
        self.authority, self.github, self.local, self.reviews = (
            Authority(),
            GitHub(),
            Local(),
            Reviews(),
        )
        assert self.source.value is not None
        self.permission = grant().model_copy(
            update={
                "identity": IDENTITY,
                "manifest": self.source.value.grant.manifest,
                "valid_from": NOW - timedelta(seconds=30),
                "expires_at": NOW + timedelta(minutes=20),
                "route": grant().route.model_copy(update={"head_branch": "llm-55-linear-sync"}),
            }
        )
        branch = self.permission.route.head_branch
        self.github.snapshot = self.github.snapshot.model_copy(
            update={
                "head_branch": branch,
                "route_changed_at": NOW - timedelta(seconds=20),
                "observed_at": NOW,
            }
        )
        self.github.scope = self.github.scope.model_copy(
            update={
                "observed_at": NOW,
                "expires_at": NOW + timedelta(minutes=30),
            }
        )
        self.github.runs = tuple(
            run.model_copy(
                update={
                    "head_branch": branch,
                    "observed_at": NOW,
                    "completed_at": NOW - timedelta(seconds=10),
                }
            )
            for run in self.github.runs
        )
        self.github.receipt = self.github.receipt.model_copy(
            update={
                "source_branch": branch,
                "observed_at": NOW,
            }
        )
        self.github.refs[branch] = self.permission.head_sha
        self.local.state = self.local.state.model_copy(
            update={"branch": branch, "observed_at": NOW}
        )
        self.reviews.value = self.reviews.value.model_copy(
            update={
                "head_branch": branch,
                "observed_at": NOW,
                "reviewed_at": NOW,
                "dev": dev,
                "rev": rev,
            }
        )
        self.sync = LinearSyncAdapter(
            self.source, self.client, lambda: NOW, self.client.checkpoints
        )
        self.records = Records(self.source)
        self.bridge = SyncGitHubWorkflow(
            self.source, self.records, self.sync, lambda: NOW, self.authority
        )
        self.adapter = GitHubOperationsAdapter(
            self.authority,
            self.github,
            self.reviews,
            self.local,
            self.bridge,
            lambda: NOW,
        )
        self.sync.reconcile(IDENTITY, self.permission.manifest)
        self.approve()

    def approve(self) -> None:
        self.permission = approve(self.source, self.client, self.permission).model_copy(
            update={
                "actions": grant().actions,
                "content_authorization_current": True,
            }
        )
        self.authority.value = self.permission

    def recovery(self) -> None:
        """Explicit operator authorization of metadata recovery, not changed acceptance."""
        assert self.source.value is not None
        self.source.value = self.source.value.model_copy(
            update={
                "grant": self.source.value.grant.model_copy(update={"allow_recovery": True}),
            }
        )
        self.permission = self.permission.model_copy(
            update={
                "actions": frozenset({"recover"}),
                "content_authorization_current": False,
            }
        )
        self.authority.value = self.permission

    def call(self, operation: str) -> object:
        return getattr(self.adapter, operation)(
            IDENTITY,
            self.permission.manifest,
            self.permission.operation_id,
        )

    def ready_cleanup(self) -> None:
        self.call("squash")
        self.approve()
        self.call("cleanup")  # Durable Clean-up intent needs a new approved digest.
        assert not self.github.deletes
        self.approve()


def interrupt(
    h: Harness,
    monkeypatch: pytest.MonkeyPatch,
    boundary: str,
    operation: str,
) -> None:
    def applicable() -> bool:
        assert h.source.value is not None
        p = h.source.value.projection
        return p.stage == "merged" and (
            operation == "squash" or (p.integration is not None and p.integration.cleanup_logged)
        )

    if boundary == "after_cas":
        original = h.sync.reconcile

        def fail_reconcile(identity: object, manifest: object) -> object:
            if applicable():
                raise ConnectionError("after authoritative CAS")
            return original(identity, manifest)  # type: ignore[arg-type]

        monkeypatch.setattr(h.sync, "reconcile", fail_reconcile)
    elif boundary == "before_write":
        original_write = h.client.apply_if_unchanged

        def fail_write(view: LinearSyncView, patch: LinearSyncPatch, permission: SyncGrant) -> bool:
            if applicable():
                raise ConnectionError("pending intent before Linear write")
            return original_write(view, patch, permission)

        monkeypatch.setattr(h.client, "apply_if_unchanged", fail_write)
    else:
        original_confirm = h.client.checkpoints.confirm

        def fail_confirm(expected: SyncCheckpoint) -> SyncCheckpoint:
            if applicable():
                raise ConnectionError("after Linear write before confirmation")
            return original_confirm(expected)

        monkeypatch.setattr(h.client.checkpoints, "confirm", fail_confirm)


@pytest.mark.parametrize("operation", ["squash", "cleanup"])
@pytest.mark.parametrize("boundary", ["after_cas", "before_write", "after_write"])
def test_explicit_recovery_replays_recorded_facts_without_destructive_repeats(
    monkeypatch: pytest.MonkeyPatch,
    boundary: str,
    operation: str,
) -> None:
    h = Harness()
    if operation == "cleanup":
        h.ready_cleanup()
    with monkeypatch.context() as patch:
        interrupt(h, patch, boundary, operation)
        with pytest.raises(ConnectionError):
            h.call(operation)
    counts = (h.github.merges, len(h.github.deletes), len(h.local.deleted), h.records.writes)
    with pytest.raises(SyncConflict):
        h.call(operation)  # Strict execution preflight stays fail-closed.
    with pytest.raises(GitHubRejected):
        h.call("recover_workflow")  # No implicit recovery permission.
    h.recovery()
    result = h.call("recover_workflow")
    assert isinstance(result, SyncResult) and result.manifest_refresh_required
    h.call("recover_workflow")
    assert counts == (
        h.github.merges,
        len(h.github.deletes),
        len(h.local.deleted),
        h.records.writes,
    )
    assert h.client.checkpoints.state is not None and h.client.checkpoints.state.confirmed
    assert h.client.view.status == ("Done" if operation == "cleanup" else "In Progress")
    with pytest.raises(GitHubRejected):
        h.call("cleanup")  # Metadata recovery did not authorize changed content.
    assert h.github.refs["main"] == "1" * 40 and h.github.refs["unrelated"] == "3" * 40


@pytest.mark.parametrize("failure", ["unsafe", "authorization", "readback"])
def test_initial_local_absence_never_survives_failed_final_revalidation(
    monkeypatch: pytest.MonkeyPatch,
    failure: Literal["unsafe", "authorization", "readback"],
) -> None:
    h = Harness()
    h.ready_cleanup()
    h.local.state = h.local.state.model_copy(
        update={
            "exists": False,
            "tracking_exists": False,
            "head_sha": None,
            "tree_sha": None,
        }
    )
    original = h.github.delete_source_if_current

    def delete_then_change(sha: str, merge: object, permission: GitHubGrant) -> None:
        original(sha, merge, permission)  # type: ignore[arg-type]
        if failure == "unsafe":
            h.local.state = h.local.state.model_copy(update={"dirty": True})
        elif failure == "authorization":
            h.authority.value = None
        else:

            def unavailable(*args: object) -> object:
                raise OSError("readback unavailable")

            monkeypatch.setattr(h.local, "inspect", unavailable)

    monkeypatch.setattr(h.github, "delete_source_if_current", delete_then_change)
    evidence = h.call("cleanup")
    assert isinstance(evidence, CleanupEvidence)
    assert not evidence.remote_verified_absent and not evidence.local_verified_absent
    assert evidence.observed_remote_absent and evidence.observed_local_absent
    assert h.client.view.status == "In Progress"
    assert h.source.value is not None
    assert (
        next(a for a in h.source.value.projection.attempts if a.operation == "cleanup").outcome
        == "failed"
    )
    assert not h.source.value.projection.integration.complete()  # type: ignore[union-attr]
    assert len(h.github.deletes) == 1 and not h.local.deleted


def test_pending_done_recovery_invalidates_unsafe_cached_success_and_fences_old_intent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness()
    h.ready_cleanup()
    with monkeypatch.context() as patch:
        interrupt(h, patch, "before_write", "cleanup")
        with pytest.raises(ConnectionError):
            h.call("cleanup")
    pending = h.client.checkpoints.state
    assert pending is not None and not pending.confirmed
    h.local.state = h.local.state.model_copy(update={"dirty": True})
    h.recovery()
    h.call("recover_workflow")
    assert h.client.view.status == "In Progress"
    assert h.client.checkpoints.state is not None
    assert h.client.checkpoints.state.generation > pending.generation
    with pytest.raises(SyncConflict):
        h.client.checkpoints.confirm(pending)
    assert h.source.value is not None
    assert (
        next(a for a in h.source.value.projection.attempts if a.operation == "cleanup").outcome
        == "passed"
    )  # Immutable fact retained.
    assert not h.source.value.projection.integration.complete()  # type: ignore[union-attr]
    assert len(h.github.deletes) == 1 and len(h.local.deleted) == 1


@pytest.mark.parametrize(
    "rejection", ["sync_permission", "wrong_candidate", "wrong_attempt", "corrupt_mirror"]
)
def test_recovery_rejects_missing_authority_unrelated_facts_and_corrupted_history(
    monkeypatch: pytest.MonkeyPatch,
    rejection: str,
) -> None:
    h = Harness()
    h.ready_cleanup()
    with monkeypatch.context() as patch:
        interrupt(h, patch, "before_write", "cleanup")
        with pytest.raises(ConnectionError):
            h.call("cleanup")
    h.recovery()
    assert h.source.value is not None
    if rejection == "sync_permission":
        h.source.value = h.source.value.model_copy(
            update={
                "grant": h.source.value.grant.model_copy(update={"allow_recovery": False}),
            }
        )
    elif rejection == "wrong_candidate":
        h.permission = h.permission.model_copy(update={"head_sha": "f" * 40})
        h.authority.value = h.permission
    elif rejection == "wrong_attempt":
        h.permission = h.permission.model_copy(update={"cleanup_attempt_id": "unrelated"})
        h.authority.value = h.permission
    else:
        h.client.view = h.client.view.model_copy(update={"description": "stripped history"})
    old = h.source.value
    writes = len(h.client.writes)
    with pytest.raises((GitHubRejected, SyncConflict)):
        h.call("recover_workflow")
    assert h.source.value == old and len(h.client.writes) == writes
    assert len(h.github.deletes) == 1 and len(h.local.deleted) == 1


def test_started_cleanup_recovery_requires_refresh_before_first_deletion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness()
    h.call("squash")
    h.approve()
    original = h.sync.reconcile

    def fail_active(identity: object, manifest: object) -> object:
        assert h.source.value is not None
        if h.source.value.projection.cleanup_activity == "active":
            raise ConnectionError("cleanup intent CAS persisted")
        return original(identity, manifest)  # type: ignore[arg-type]

    with monkeypatch.context() as patch:
        patch.setattr(h.sync, "reconcile", fail_active)
        with pytest.raises(ConnectionError):
            h.call("cleanup")
    h.recovery()
    result = h.call("recover_workflow")
    assert isinstance(result, SyncResult) and result.manifest_refresh_required
    assert not h.github.deletes and not h.local.deleted
    h.approve()
    h.call("cleanup")
    assert len(h.github.deletes) == 1 and len(h.local.deleted) == 1


def test_completed_retry_invalidates_current_verification_preserving_passed_history() -> None:
    h = Harness()
    h.ready_cleanup()
    h.call("cleanup")
    assert h.client.view.status == "Done"
    h.approve()
    h.local.state = h.local.state.model_copy(update={"dirty": True})
    result = h.call("cleanup")
    assert isinstance(result, CleanupEvidence) and not result.local_verified_absent
    assert h.client.view.status == "In Progress"
    assert h.source.value is not None
    proof_now = h.source.value.projection.integration
    assert proof_now is not None and not proof_now.complete()
    assert (
        next(a for a in h.source.value.projection.attempts if a.operation == "cleanup").outcome
        == "passed"
    )
    assert len(h.github.deletes) == 1 and len(h.local.deleted) == 1


@pytest.mark.parametrize(
    "field", ["final_verified_at", "operation_id", "manifest", "cleanup_attempt_id", "merge"]
)
def test_bridge_rejects_missing_stale_or_unrelated_final_completion_evidence(field: str) -> None:
    h = Harness()
    h.ready_cleanup()
    evidence = CleanupEvidence(
        merge=h.github.receipt,
        remote_verified_absent=True,
        local_verified_absent=True,
        final_verified_at=NOW,
        operation_id=h.permission.operation_id,
        manifest=h.permission.manifest,
        cleanup_attempt_id=h.permission.cleanup_attempt_id,
        checkpoint="untrusted claimed completion",
    )
    replacement = (
        h.github.receipt.model_copy(update={"repository": "other/repository"})
        if field == "merge"
        else None
    )
    evidence = evidence.model_copy(update={field: replacement})
    with pytest.raises(GitHubRejected):
        h.bridge.cleanup_finished(h.permission, evidence)
    assert h.client.view.status == "In Progress"
    assert not h.github.deletes and not h.local.deleted


def test_bridge_authority_loss_invalidates_adapter_success_and_preserves_partial_facts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness()
    h.ready_cleanup()
    original = h.bridge.cleanup_finished

    def lose_authority(permission: GitHubGrant, evidence: CleanupEvidence) -> SyncResult:
        h.authority.value = None
        return original(permission, evidence)

    monkeypatch.setattr(h.bridge, "cleanup_finished", lose_authority)
    result = h.call("cleanup")
    assert isinstance(result, CleanupEvidence)
    assert not result.remote_verified_absent and not result.local_verified_absent
    assert result.observed_remote_absent and result.observed_local_absent
    assert h.client.view.status == "In Progress"
    assert h.source.value is not None
    assert (
        next(a for a in h.source.value.projection.attempts if a.operation == "cleanup").outcome
        == "failed"
    )
