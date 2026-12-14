from datetime import timedelta
from uuid import UUID

import pytest

from orchestrator.application.github import GitHubRejected
from orchestrator.application.linear_sync import SyncConflict
from orchestrator.domain.github import CleanupEvidence, GitHubGrant, ReviewEvidence
from orchestrator.domain.intake import REQUIREMENTS_V1, acceptance_content_digest
from orchestrator.domain.linear_sync import AuthorizedIssueProjection, IssueProjection
from orchestrator.integrations.github_workflow import SyncGitHubWorkflow
from orchestrator.integrations.linear_sync import LinearSyncAdapter
from tests.unit.test_github_operations import Authority, GitHub, grant
from tests.unit.test_linear_sync import (
    IDENTITY,
    NOW,
    Client,
    Source,
    proof,
    record,
)


class Records:
    def __init__(self, source: Source) -> None:
        self.source = source
        self.writes = 0

    def compare_and_record(
        self,
        expected: AuthorizedIssueProjection,
        projection: IssueProjection,
        permission: GitHubGrant,
    ) -> bool:
        if self.source.value != expected:
            return False
        self.source.value = expected.model_copy(update={"projection": projection})
        self.writes += 1
        return True


def approve(source: Source, client: Client, permission: GitHubGrant) -> GitHubGrant:
    """Simulate a NEW explicit founder-approved manifest, never the adapter."""
    assert source.value is not None
    previous = source.value.grant
    reference = previous.manifest.model_copy(
        update={
            "revision": previous.manifest.revision + 1,
            "sha256": f"{previous.manifest.revision + 1:064x}",
        }
    )
    updated = previous.model_copy(
        update={
            "manifest": reference,
            "approved_content_sha256": acceptance_content_digest(
                client.view.title, client.view.description
            ),
        }
    )
    source.value = source.value.model_copy(update={"grant": updated})
    return permission.model_copy(update={"manifest": reference})


@pytest.mark.parametrize("legacy", [True, False])
def test_bridge_uses_persisted_sync_exact_evidence_cleanup_lifecycle(legacy: bool) -> None:
    source, client = Source(), Client()
    client.source = source
    dev = record(outcome="passed")
    rev = record("rev-1", role="REV", outcome="passed")
    source.advance(
        stage="review_passed", attempts=(dev, rev), current_attempt_id="rev-1", integration=proof()
    )
    sync = LinearSyncAdapter(source, client, lambda: NOW, client.checkpoints)
    assert source.value is not None
    if not legacy:
        source.value = source.value.model_copy(
            update={
                "grant": source.value.grant.model_copy(
                    update={
                        "issue_content_rule": REQUIREMENTS_V1,
                        "approved_content_sha256": acceptance_content_digest(
                            client.view.title, client.view.description, rule=REQUIREMENTS_V1
                        ),
                    }
                )
            }
        )
    permission = grant().model_copy(
        update={
            "identity": IDENTITY,
            "valid_from": NOW - timedelta(seconds=30),
            "expires_at": NOW + timedelta(minutes=20),
            "manifest": source.value.grant.manifest,
        }
    )
    evidence = ReviewEvidence(
        repository=permission.repository,
        pr_number=12,
        head_branch="llm-55-linear-sync",
        base_branch=permission.route.base_branch,
        route_revision="r1",
        reviewed_at=NOW,
        observed_at=NOW,
        independent=True,
        verdict="PASS",
        dev=dev,
        rev=rev,
    )
    permission = permission.model_copy(
        update={"route": permission.route.model_copy(update={"head_branch": "llm-55-linear-sync"})}
    )
    records = Records(source)
    authority = Authority()
    bridge = SyncGitHubWorkflow(source, records, sync, lambda: NOW, authority)
    with pytest.raises(SyncConflict, match="persisted"):
        bridge.preflight(permission, evidence)
    assert sync.reconcile(IDENTITY, permission.manifest).manifest_refresh_required == legacy
    if legacy:
        with pytest.raises(SyncConflict, match="manifest refresh"):
            bridge.preflight(permission, evidence)
        permission = approve(source, client, permission)
    else:
        original = client.view
        client.view = original.model_copy(
            update={"description": "changed\n" + original.description}
        )
        with pytest.raises(SyncConflict, match="manifest refresh"):
            bridge.preflight(permission, evidence)
        client.view = original
    bridge.preflight(permission, evidence)
    merge = GitHub().receipt.model_copy(
        update={"source_branch": permission.route.head_branch, "observed_at": NOW}
    )
    result = bridge.merged(permission, merge, evidence)
    assert result.manifest_refresh_required == legacy
    assert client.view.status == "In Progress"
    assert source.value is not None and source.value.projection.integration is not None
    assert source.value.projection.integration.dev_attempt_id == dev.attempt_id
    count = records.writes
    if legacy:
        permission = approve(source, client, permission)
    assert not bridge.merged(permission, merge, evidence).changed and records.writes == count
    active, result = bridge.cleanup_started(permission, merge)
    assert active and result.phase is not None and result.phase.value == "Clean-up"
    assert result.manifest_refresh_required == legacy
    if legacy:
        permission = approve(source, client, permission)
    partial = CleanupEvidence(
        merge=merge,
        remote_verified_absent=True,
        local_verified_absent=False,
        checkpoint="dirty local source",
    )
    result = bridge.cleanup_finished(permission, partial)
    assert (
        result.phase is not None and result.phase.value == "Idle" and result.status == "In Progress"
    )
    assert source.value.projection.attempts[-1].elapsed_seconds is None
    with pytest.raises(GitHubRejected, match="fresh"):
        bridge.cleanup_started(permission, merge)
    if legacy:
        permission = approve(source, client, permission)
    permission = permission.model_copy(
        update={"cleanup_attempt_id": "cleanup-next", "correction": 1}
    )
    bridge.cleanup_started(permission, merge)
    if legacy:
        permission = approve(source, client, permission)
    complete = partial.model_copy(
        update={
            "local_verified_absent": True,
            "checkpoint": "both verified",
            "final_verified_at": NOW,
            "operation_id": permission.operation_id,
            "manifest": permission.manifest,
            "cleanup_attempt_id": permission.cleanup_attempt_id,
        }
    )
    authority.value = permission
    result = bridge.cleanup_finished(permission, complete)
    assert result.status == "Done" and result.phase is None
    assert result.manifest_refresh_required == legacy
    assert source.value.projection.integration.cleanup_attempt_id == "cleanup-next"
    assert source.value.projection.integration.merge_sha == merge.merge_sha
    count = records.writes
    assert not bridge.cleanup_finished(permission, complete).changed and records.writes == count
    assert (
        "failed" in client.view.description
        and "Issue effort total: Unknown" in client.view.description
    )
    assert client.checkpoints.state is not None and client.checkpoints.state.confirmed


def test_workflow_facts_cannot_bypass_authoritative_review_or_pending_decisions() -> None:
    source, client = Source(), Client()
    client.source = source
    assert source.value is not None
    permission = grant().model_copy(
        update={"identity": IDENTITY, "manifest": source.value.grant.manifest}
    )
    sync = LinearSyncAdapter(source, client, lambda: NOW, client.checkpoints)
    records = Records(source)
    authority = Authority()
    bridge = SyncGitHubWorkflow(source, records, sync, lambda: NOW, authority)
    source.advance(
        stage="approval",
        pending_decision="Unresolved exact scope",
        pending_decision_id=UUID(int=99),
    )
    permission = permission.model_copy(
        update={"route": permission.route.model_copy(update={"head_branch": "llm-55-linear-sync"})}
    )
    sync.reconcile(IDENTITY, permission.manifest)
    permission = approve(source, client, permission)
    from tests.unit.test_github_operations import review

    with pytest.raises(GitHubRejected, match="founder"):
        bridge.preflight(
            permission, review().model_copy(update={"head_branch": permission.route.head_branch})
        )
    assert records.writes == 0
