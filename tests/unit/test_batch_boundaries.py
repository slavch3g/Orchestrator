from pathlib import Path
from uuid import uuid4

import pytest

from orchestrator.application.authorization import evaluate_authorization
from orchestrator.application.policy_packets import compile_packet, pin_batch
from orchestrator.domain.authorization import AuthorizationDenied, DispatchBaseProof
from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.jobs import JobClaim
from orchestrator.integrations.batch import GitBatchBranches
from tests.unit.test_authorization import NOW
from tests.unit.test_policy_packets import prepared
from tests.unit.test_worktree_handoffs import git


def test_advanced_base_requires_bound_proof_and_preserves_original_manifest_hash() -> None:
    policy, manifest, claim, attempt, task = prepared()
    advanced = claim.job.model_copy(update={"base_sha": "d" * 40})
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(manifest, advanced, claim.attempt, NOW)
    original_hash = manifest.digest
    proof = DispatchBaseProof(
        batch_id=manifest.batch_id,
        manifest_revision=manifest.revision,
        manifest_hash=manifest.digest,
        issue_id=task.issue_id,
        branch=f"batch/{manifest.batch_id}",
        anchor_sha=manifest.base_sha,
        head_sha=advanced.base_sha,
        operations=(uuid4(),),
    )
    decision = evaluate_authorization(
        manifest, advanced, claim.attempt, NOW, integration_base=proof
    )
    assert decision.integration_base == proof and manifest.digest == original_hash
    attempt = attempt.model_copy(update={"policy_pin": pin_batch(manifest, policy, proof)})
    packet = compile_packet(
        policy, manifest, JobClaim(job=advanced, attempt=claim.attempt), attempt, task, NOW
    )
    assert packet.base_sha == advanced.base_sha and not packet.grants_execution_authority
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(
            manifest,
            advanced,
            claim.attempt,
            NOW,
            integration_base=proof.model_copy(update={"manifest_hash": "f" * 64}),
        )


def test_scoped_git_branch_creation_is_idempotent_and_preserves_checkout(tmp_path: Path) -> None:
    git(tmp_path, "init", "-b", "develop")
    git(tmp_path, "config", "user.name", "Disposable fixture")
    git(tmp_path, "config", "user.email", "fixture@example.invalid")
    git(tmp_path, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
    git(tmp_path, "commit", "--allow-empty", "-m", "test base")
    anchor = git(tmp_path, "rev-parse", "HEAD")
    branch = f"batch/{uuid4()}"
    adapter = GitBatchBranches(tmp_path)
    assert adapter.ensure(branch, anchor) == adapter.ensure(branch, anchor) == anchor
    assert git(tmp_path, "branch", "--show-current") == "develop"
    with pytest.raises((BatchRejected, ValueError)):
        adapter.ensure("main", anchor)
    git(tmp_path, "remote", "set-url", "origin", "https://github.com/unapproved/project.git")
    with pytest.raises(BatchRejected):
        adapter.head(branch)
