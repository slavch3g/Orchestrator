"""LLM-15 DTOs compose with real Git/PostgreSQL ownership and cleanup guards."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine

from orchestrator.application.github import GitHubRejected
from orchestrator.application.integration_completion import (
    IntegrationCompletion,
    IntegrationGitHubPort,
)
from orchestrator.domain.github import (
    CheckJob,
    CIRun,
    CredentialScope,
    GitHubGrant,
    PullRequest,
    RefObservation,
    ReviewEvidence,
    RoutePlan,
    SquashEvidence,
)
from orchestrator.domain.intake import ORCHESTRATOR_PROJECT, IssueIdentity, ManifestReference
from orchestrator.domain.integration_completion import (
    CleanupStopProof,
    IntegrationPlan,
    IntegrationRecord,
)
from orchestrator.domain.linear_sync import AttemptRecord
from orchestrator.integrations.github import GitHubOperationsAdapter
from tests.integration.test_integration_completion import Boundary, prepared
from tests.integration.test_lifecycle import Environment
from tests.unit.test_github_operations import Authority, GitHub, Local, Reviews, Workflow


class Transport(GitHub):
    def __init__(
        self, boundary: Boundary, plan: IntegrationPlan, clock: Callable[[], datetime]
    ) -> None:
        super().__init__()
        self.boundary, self.plan, self.clock = boundary, plan, clock
        self.route_at = clock() - timedelta(minutes=1)
        self.completed_at = clock()
        self.depth = 0
        self.atomic = True
        self.before_delete: Callable[[], None] = lambda: None
        self.omit_boundary = False
        self.delete_ack_lost = False

    def supports_atomic_preconditions(self) -> bool:
        return self.atomic

    def branch_sha(self, branch: str) -> str | None:
        if branch == self.plan.source:
            return self.boundary.source
        if branch == self.plan.target:
            proof = self.boundary.proof
            return proof.merge_sha if proof else self.plan.base
        return None

    def pr(self, number: int) -> PullRequest:
        b, p = self.boundary, self.plan
        return PullRequest(
            repository="slavch3g/Orchestrator",
            head_repository="slavch3g/Orchestrator",
            number=p.pr_number,
            head_branch=p.source,
            base_branch=p.target,
            head_sha=p.head,
            base_sha=p.base,
            route_revision=p.route_revision,
            route_changed_at=self.route_at,
            observed_at=self.clock(),
            draft=False,
            state="merged" if b.proof else "open",
            merge_sha=b.proof.merge_sha if b.proof else None,
        )

    def credential_scope(self) -> CredentialScope:
        return self.scope.model_copy(
            update={
                "observed_at": self.clock(),
                "expires_at": self.clock() + timedelta(minutes=30),
            }
        )

    def checks(self, pr: PullRequest) -> tuple[CIRun, ...]:
        return tuple(
            CIRun(
                run_id=n + 1,
                event=event,
                repository=pr.repository,
                pr_number=pr.number,
                head_sha=pr.head_sha,
                base_sha=pr.base_sha,
                head_branch=pr.head_branch,
                base_branch=pr.base_branch,
                route_revision=pr.route_revision,
                completed_at=self.completed_at,
                observed_at=self.clock(),
                route_guard_passed=True,
                jobs=tuple(
                    CheckJob(name=name, status="completed", conclusion="success")
                    for name in (
                        "quality",
                        "tests (3.12.16)",
                        "tests (3.15)",
                    )
                ),
            )
            for n, event in enumerate(("push", "pull_request"))
        )

    def source_observation(self, branch: str) -> RefObservation:
        return RefObservation(
            branch=branch,
            sha=self.boundary.source,
            generation=self.boundary.generation,
            observed_at=self.clock(),
        )

    def source_dependencies(self, branch: str) -> tuple[int, ...]:
        return self.dependencies

    def squash_evidence(self, pr: PullRequest) -> SquashEvidence:
        m = self.boundary.proof
        assert m is not None
        return SquashEvidence(
            repository=pr.repository,
            pr_number=pr.number,
            source_branch=pr.head_branch,
            target_branch=pr.base_branch,
            head_sha=pr.head_sha,
            base_sha=pr.base_sha,
            merge_sha=m.merge_sha,
            head_tree_sha=m.head_tree,
            merge_tree_sha=m.merge_tree,
            merge_parent_sha=m.merge_parent,
            target_contains_merge=True,
            observed_at=self.clock(),
        )

    def fenced_squash_if_current(
        self,
        expected: PullRequest,
        source: RefObservation,
        grant: GitHubGrant,
        checks: tuple[CIRun, ...],
        review: ReviewEvidence,
        authorize: Callable[[], None],
    ) -> PullRequest:
        assert (source.sha, source.generation) == (self.boundary.source, self.boundary.generation)
        self.boundary.squash_if_current(
            self.boundary.inspect(self.plan),
            self.plan,
            self.boundary.current(self.plan, "merge"),
            self.boundary.checks(self.boundary.inspect(self.plan)),
            review,
            authorize,
        )
        return self.pr(expected.number)

    def fenced_delete_source_if_current(
        self,
        expected: PullRequest,
        source: RefObservation,
        merge: SquashEvidence,
        grant: GitHubGrant,
        authorize: Callable[[], None],
    ) -> None:
        assert self.depth > 0, "durable PostgreSQL ownership lock must cover the transport call"
        self.before_delete()
        if self.omit_boundary:
            return
        authorize()
        remote = self.boundary.inspect(self.plan).model_copy(
            update={
                "source_sha": source.sha,
                "source_generation": source.generation,
            }
        )
        self.boundary._delete(remote)
        if self.delete_ack_lost:
            self.delete_ack_lost = False
            raise OSError("synthetic lost deletion acknowledgement")


class CurrentReview(Reviews):
    def __init__(self, value: ReviewEvidence, clock: Callable[[], datetime]) -> None:
        self.value, self.clock = value, clock

    def current(self, pr: PullRequest) -> ReviewEvidence:
        return self.value.model_copy(update={"observed_at": self.clock()})


def bound(
    root: Path, engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> tuple[Environment, IntegrationPlan, Boundary, IntegrationCompletion, Transport, Authority]:
    e, plan, b, app = prepared(root, engine)
    _, dev, rev = app._receipts(plan, current=True)
    now = e.clock.utcnow()
    identity = IssueIdentity(id=UUID(int=58), identifier=plan.issue_id)
    authority = Authority()
    authority.value = GitHubGrant(
        operation_id=plan.operation_id,
        identity=identity,
        manifest=ManifestReference(
            batch_id=plan.policy_pin.batch_id,
            revision=plan.policy_pin.manifest_revision,
            sha256=plan.policy_pin.manifest_hash,
        ),
        project_id=ORCHESTRATOR_PROJECT,
        repository="slavch3g/Orchestrator",
        actor_role="CONTROL",
        credential_subject="slavch3g",
        actions=frozenset({"inspect", "squash", "cleanup", "recover"}),
        route=RoutePlan(
            head_branch=plan.source,
            base_branch=plan.target,
            mode="supervised",
            kind="flat",
            risk="low",
            task_kind="ordinary",
        ),
        head_sha=plan.head,
        base_sha=plan.base,
        pr_number=plan.pr_number,
        route_revision=plan.route_revision,
        valid_from=now - timedelta(seconds=1),
        expires_at=now + timedelta(minutes=20),
        worktree=dev.session.worktree.path,
        cleanup_attempt_id="cleanup-fixture",
        cleanup_role="REV",
        content_authorization_current=True,
    )
    review = ReviewEvidence(
        repository="slavch3g/Orchestrator",
        pr_number=plan.pr_number,
        head_branch=plan.source,
        base_branch=plan.target,
        route_revision=plan.route_revision,
        reviewed_at=rev.accepted_at,
        observed_at=now,
        independent=True,
        verdict="PASS",
        dev=AttemptRecord(
            attempt_id=str(dev.session.lease_identity.attempt_id),
            revision=1,
            role="DEV",
            correction=0,
            outcome="passed",
            candidate_sha=plan.head,
            base_sha=plan.base,
        ),
        rev=AttemptRecord(
            attempt_id=str(rev.session.lease_identity.attempt_id),
            revision=1,
            role="REV",
            correction=0,
            outcome="passed",
            candidate_sha=plan.head,
            base_sha=plan.base,
        ),
    )
    transport = Transport(b, plan, e.clock.utcnow)
    adapter = GitHubOperationsAdapter(
        authority,
        transport,
        CurrentReview(review, e.clock.utcnow),
        Local(),
        Workflow(),
        e.clock.utcnow,
    )
    github: IntegrationGitHubPort = adapter.orchestration_port(identity, plan, transport)
    app.github = github
    original = app.store.cleanup_mutation

    @contextmanager
    def ownership(record: IntegrationRecord) -> Iterator[None]:
        with original(record):
            transport.depth += 1
            try:
                yield
            finally:
                transport.depth -= 1

    monkeypatch.setattr(app.store, "cleanup_mutation", ownership)
    return e, plan, b, app, transport, authority


def test_shared_adapter_runs_existing_durable_coordinator(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, plan, b, app, _, _ = bound(tmp_path, queue_engine, monkeypatch)
    result = app.run(plan)
    assert result.phase == "done", result
    assert b.merges == b.deletes == 1
    assert result.cleanup and result.cleanup.remote_absent and result.cleanup.local_absent


@pytest.mark.parametrize(
    "attack",
    [
        "replacement",
        "revoked",
        "no-boundary",
        "unsupported",
        "merge-base",
        "merge-route",
        "swapped-receipt",
    ],
)
def test_binding_preserves_owner_refs_and_safe_recovery_on_denial(
    queue_engine: Engine,
    tmp_path: Path,
    attack: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, plan, b, app, t, authority = bound(tmp_path, queue_engine, monkeypatch)
    if attack == "replacement":
        b.race = "replacement"
    elif attack == "revoked":
        t.before_delete = lambda: setattr(authority, "value", None)
    elif attack == "no-boundary":
        t.omit_boundary = True
    elif attack == "unsupported":
        t.atomic = False
    elif attack.startswith("merge-"):
        b.race = attack.removeprefix("merge-")
    else:
        from orchestrator.integrations.orchestration_github import OrchestrationGitHubBinding

        assert isinstance(app.github, OrchestrationGitHubBinding)
        current = app.github.reviews
        assert isinstance(current, CurrentReview)
        current.value = current.value.model_copy(
            update={"dev": current.value.dev.model_copy(update={"attempt_id": str(uuid4())})}
        )
    result = app.run(plan)
    assert result.phase == "blocked", result
    assert b.deletes == 0 and b.source is not None
    if attack in {"replacement", "revoked", "no-boundary"}:
        assert result.cleanup_owner is not None
    else:
        assert b.merges == 0


def test_lost_merge_ack_recovers_by_observation_without_second_squash(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, plan, b, app, _, _ = bound(tmp_path, queue_engine, monkeypatch)
    b.ack_lost = True
    assert app.run(plan).phase == "blocked"
    result = app.run(plan)
    assert result.phase == "done", result
    assert b.merges == 1 and b.deletes == 1


def test_partial_cleanup_requires_exact_stop_and_higher_original_fence(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    e, plan, b, app, t, _ = bound(tmp_path, queue_engine, monkeypatch)
    t.delete_ack_lost = True
    stopped = app.run(plan)
    assert stopped.phase == "blocked" and stopped.cleanup_owner is not None and b.deletes == 1
    assert app.run(plan) == stopped

    class Stop:
        def verify(self, record: IntegrationRecord) -> CleanupStopProof:
            assert record.cleanup_owner is not None
            return CleanupStopProof(
                operation_id=plan.operation_id,
                owner_id=record.cleanup_owner,
                fencing_token=record.cleanup_fence,
                record_version=record.version,
                remote_stopped=True,
                local_stopped=True,
                observed_at=e.clock.utcnow(),
            )

    result = app.run(plan, cleanup_verifier=Stop())
    assert result.phase == "done", result
    assert result.cleanup_fence == stopped.cleanup_fence + 1 and b.deletes == 1
    assert result.source_generation == stopped.source_generation


def test_quarantined_owner_cannot_reach_transport_mutation(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, plan, b, app, transport, _ = bound(tmp_path, queue_engine, monkeypatch)
    original = app.store.cleanup_mutation

    @contextmanager
    def stale(record: IntegrationRecord) -> Iterator[None]:
        app.store.quarantine_cleanup(record)
        with original(record):
            yield

    monkeypatch.setattr(app.store, "cleanup_mutation", stale)
    result = app.run(plan)
    assert result.cleanup_state == "reconciling"
    assert result.cleanup_owner is not None and b.deletes == 0
    assert transport.depth == 0 and b.source == plan.head


@pytest.mark.parametrize("age", [30, 45, -3600])
def test_old_or_future_transport_observations_cannot_be_freshened(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, age: int
) -> None:
    e, plan, b, app, transport, _ = bound(tmp_path, queue_engine, monkeypatch)
    observed = transport.source_observation(plan.source)
    observed = observed.model_copy(
        update={
            "observed_at": e.clock.utcnow() - timedelta(seconds=age),
        }
    )
    monkeypatch.setattr(transport, "source_observation", lambda branch: observed)
    result = app.run(plan)
    assert result.phase == "blocked" and b.merges == b.deletes == 0
    assert b.source == plan.head


def test_fenced_transport_cannot_bypass_coordinator_through_legacy_facade(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    e, plan, b, _, transport, authority = bound(tmp_path, queue_engine, monkeypatch)
    grant = authority.value
    assert grant is not None
    legacy = GitHubOperationsAdapter(
        authority, transport, Reviews(), Local(), Workflow(), e.clock.utcnow
    )
    for action in (legacy.squash, legacy.cleanup, legacy.recover_workflow):
        with pytest.raises(GitHubRejected, match="requires the durable coordinator"):
            action(grant.identity, grant.manifest, plan.operation_id)
    assert b.merges == b.deletes == 0 and b.source == plan.head
