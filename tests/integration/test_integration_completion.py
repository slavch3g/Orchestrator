import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import Engine, text
from sqlalchemy.exc import DBAPIError

from orchestrator.application.integration_completion import REQUIRED_CHECKS, IntegrationCompletion
from orchestrator.domain.handoffs import DEVRecord, HandoffContext, REVHandoff
from orchestrator.domain.integration_completion import (
    IntegrationChecks,
    IntegrationPermit,
    IntegrationPlan,
    IntegrationRejected,
    MergeProof,
    RemoteIntegrationState,
)
from orchestrator.domain.jobs import QueueUnavailable
from orchestrator.domain.lifecycle import CIEvidence
from orchestrator.integrations.source_cleanup import GitSourceCleanup
from orchestrator.persistence.integration_completion import PostgresIntegrationStore
from tests.integration.test_lifecycle import Environment
from tests.unit.test_worktree_handoffs import evidence, git, validation


class Boundary:
    def __init__(self, e: Environment, plan: IntegrationPlan) -> None:
        self.e, self.plan = e, plan
        self.proof: MergeProof | None = None
        self.source: str | None = plan.head
        self.generation = "original"
        self.role = "CONTROL"
        self.atomic = True
        self.stale = False
        self.fail_local = False
        self.ack_lost = False
        self.race = ""
        self.merges = 0
        self.deletes = 0
        self.statuses: list[tuple[str, str | None]] = []

    def current(self, plan: IntegrationPlan, action: Any) -> IntegrationPermit:
        now = self.e.clock.utcnow()
        return IntegrationPermit(
            operation_id=plan.operation_id,
            plan_hash=plan.digest,
            actor_role=self.role,
            action=action,
            observed_at=now,
            expires_at=now + timedelta(seconds=30),
        )

    def supports_atomic_preconditions(self) -> bool:
        return self.atomic

    def inspect(self, plan: IntegrationPlan) -> RemoteIntegrationState:
        now = self.e.clock.utcnow()
        return RemoteIntegrationState(
            pr_number=plan.pr_number,
            source=plan.source,
            target=plan.target,
            head=plan.head,
            base=plan.base,
            route_revision=plan.route_revision,
            route_changed_at=now - timedelta(minutes=1),
            source_sha=self.source,
            source_generation=self.generation,
            merged=self.proof is not None,
            merge=self.proof.model_copy(update={"observed_at": now}) if self.proof else None,
            observed_at=now,
        )

    def checks(self, expected: RemoteIntegrationState) -> IntegrationChecks:
        now = self.e.clock.utcnow() - timedelta(seconds=40 if self.stale else 0)
        return IntegrationChecks(
            route_revision=expected.route_revision,
            runs={
                event: CIEvidence(
                    head_sha=expected.head,
                    base_sha=expected.base,
                    run_id=event,
                    observed_at=now,
                    checks={key: "success" for key in REQUIRED_CHECKS},
                )
                for event in ("push", "pull_request")
            },
        )

    def squash_if_current(
        self,
        expected: RemoteIntegrationState,
        plan: IntegrationPlan,
        permit: IntegrationPermit,
        checks: IntegrationChecks,
        review: Any,
        authorize: Any,
    ) -> MergeProof:
        authorize()
        if self.race in {"head", "base", "route"}:
            raise IntegrationRejected("atomic_changed_" + self.race)
        assert self.source == expected.source_sha and self.generation == expected.source_generation
        tree = git(self.e.h.repo, "rev-parse", plan.head + "^{tree}")
        commit = git(
            self.e.h.repo, "commit-tree", tree, "-p", plan.base, "-m", "LLM-64 synthetic squash"
        )
        git(self.e.h.repo, "merge", "--ff-only", commit)
        self.merges += 1
        self.proof = MergeProof(
            operation_id=plan.operation_id,
            pr_number=plan.pr_number,
            source=plan.source,
            target=plan.target,
            head=plan.head,
            base=plan.base,
            merge_sha=commit,
            head_tree=tree,
            merge_tree=tree,
            merge_parent=plan.base,
            target_contains_merge=True,
            observed_at=self.e.clock.utcnow(),
        )
        if self.ack_lost:
            raise OSError("synthetic lost merge response")
        return self.proof

    def delete_source_if_current(
        self,
        expected: RemoteIntegrationState,
        merge: MergeProof,
        plan: IntegrationPlan,
        permit: IntegrationPermit,
        authorize: Any,
    ) -> None:
        with authorize():
            self._delete(expected)

    def _delete(self, expected: RemoteIntegrationState) -> None:
        if self.race == "replacement":
            self.source = "f" * 40
            self.generation = "replacement"
        if (self.source, self.generation) != (expected.source_sha, expected.source_generation):
            raise IntegrationRejected("replacement_preserved")
        self.source = None
        self.deletes += 1

    def publish(self, record: Any) -> None:
        self.statuses.append((record.status, record.agent_phase))


def prepared(
    root: Path, engine: Engine, *, flat: bool = True
) -> tuple[Environment, IntegrationPlan, Boundary, IntegrationCompletion]:
    e = Environment(root, engine, flat=flat)
    state, dev = e.dev()
    state = e.app.check_ci(e.id, state.version, uuid4())
    context = e.context("REV", dev=dev)
    _, handle = e.bind(context, dev)
    state = e.app.start_rev(e.id, state.version, uuid4(), handle)
    report = REVHandoff(
        context=HandoffContext.from_packet(context.packet),
        reviewed_head_sha=dev.report.candidate_sha,
        reviewed_base_sha=e.h.base,
        dev_record_id=dev.record_id,
        verdict="PASS",
        findings=(),
        validations=(validation(),),
        evidence=(evidence(),),
        blockers=(),
        limitations=(),
    )
    e.h.runner.output(handle, report)
    rev = asyncio.run(e.h.service.accept_rev(handle, report))
    state = e.app.submit_rev(e.id, state.version, uuid4(), rev.record_id)
    state = e.settle(state)
    assert state.phase == "VALIDATED"
    plan = IntegrationPlan(
        operation_id=uuid4(),
        lifecycle_id=e.id,
        lifecycle_version=state.version,
        policy_pin=context.packet.attempt.policy_pin,
        issue_id="LLM-58",
        kind="issue" if flat else "child",
        source=dev.session.worktree.branch,
        target="develop" if flat else "llm-13-orchestration",
        head=dev.report.candidate_sha,
        base=e.h.base,
        pr_number=1,
        route_revision="synthetic-route-1",
    )
    boundary = Boundary(e, plan)
    app = IntegrationCompletion(
        PostgresIntegrationStore(engine),
        e.h.records,
        boundary,
        boundary,
        GitSourceCleanup(e.h.worktrees, e.clock.utcnow),
        boundary,
        e.clock.utcnow,
    )
    git(e.h.repo, "update-ref", "refs/remotes/origin/" + plan.source, plan.head)
    return e, plan, boundary, app


@pytest.mark.parametrize("flat", [True, False])
def test_merge_cleanup_and_idempotent_done(
    queue_engine: Engine, tmp_path: Path, flat: bool
) -> None:
    e, plan, b, app = prepared(tmp_path, queue_engine, flat=flat)
    result = app.run(plan)
    assert result.phase == "done", result
    assert b.merges == b.deletes == 1
    assert ("In Progress", "Clean-up") in b.statuses and b.statuses[-1] == ("Done", None)
    assert not Path(
        e.h.records.read(
            "dev",
            dev_identity(e),
            DEVRecord,
        ).session.worktree.path
    ).exists()
    b.source = "a" * 40
    assert app.run(plan) == result and b.deletes == 1
    assert git(e.h.repo, "branch", "--show-current") == plan.target


@pytest.mark.parametrize(
    "failure",
    [
        "stale",
        "atomic",
        "head",
        "base",
        "route",
        "replacement",
        "dirty",
        "ignored",
        "local_only",
        "tracking",
        "owned",
        "ack_lost",
    ],
)
def test_adversarial_boundaries_and_recovery(
    queue_engine: Engine, tmp_path: Path, failure: str
) -> None:
    e, plan, b, app = prepared(tmp_path, queue_engine)
    dev = e.h.records.read(
        "dev",
        dev_identity(e),
        DEVRecord,
    )
    path = Path(dev.session.worktree.path)
    if failure == "stale":
        b.stale = True
    elif failure == "atomic":
        b.atomic = False
    elif failure in {"head", "base", "route", "replacement"}:
        b.race = failure
    elif failure == "dirty":
        (path / "preserve.txt").write_text("untracked work")
    elif failure == "ignored":
        exclude = (
            Path(git(path, "rev-parse", "--path-format=absolute", "--git-common-dir"))
            / "info"
            / "exclude"
        )
        exclude.write_text("private.env\n")
        (path / "private.env").write_text("synthetic private data")
    elif failure == "local_only":
        (path / "local-only.txt").write_text("preserve")
        git(path, "add", "local-only.txt")
        git(path, "commit", "-m", "unmerged local work")
    elif failure == "tracking":
        git(e.h.repo, "update-ref", "refs/remotes/origin/" + plan.source, plan.base)
    elif failure == "owned":
        git(path, "checkout", "--detach")
        git(e.h.repo, "worktree", "add", str(tmp_path / "foreign-owner"), plan.source)
    else:
        b.ack_lost = True
    result = app.run(plan)
    assert (
        result.phase == "blocked"
        and result.status == "In Progress"
        and result.agent_phase == "Idle"
    )
    if failure in {"stale", "atomic", "head", "base", "route"}:
        assert b.merges == 0 and b.deletes == 0
    elif failure == "replacement":
        assert b.source == "f" * 40 and b.deletes == 0
    elif failure in {"dirty", "ignored", "local_only", "tracking", "owned"}:
        assert path.exists()
        assert b.merges == 1
        if failure == "dirty":
            (path / "preserve.txt").unlink()
            assert app.run(plan, cleanup_verifier=Stopped(e)).phase == "done" and b.merges == 1
    else:
        assert b.merges == 1 and result.merge is None
        b.ack_lost = False
        assert app.run(plan, cleanup_verifier=Stopped(e)).phase == "done" and b.merges == 1


def test_dev_self_approval_and_substituted_receipt(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    e, plan, b, app = prepared(tmp_path, queue_engine)
    b.role = "DEV"
    with pytest.raises(IntegrationRejected):
        app.run(plan)
    b.role = "CONTROL"
    read = e.h.records.read

    # Alter the actual report, not a separately supplied digest.
    def substituted(kind: Any, key: Any, model: Any) -> Any:
        value = read(kind, key, model)
        return (
            value.model_copy(
                update={"report": value.report.model_copy(update={"verdict": "CHANGES_REQUIRED"})}
            )
            if kind == "reviews"
            else value
        )

    monkeypatch.setattr(e.h.records, "read", substituted)
    with pytest.raises(IntegrationRejected):
        app.run(plan)
    assert b.merges == 0


def test_reservation_CAS_and_immutable_history(queue_engine: Engine, tmp_path: Path) -> None:
    _, plan, _, app = prepared(tmp_path, queue_engine)
    first = app.store.reserve(plan)
    assert app.store.reserve(plan) == first
    with pytest.raises(QueueUnavailable):
        app.store.reserve(plan.model_copy(update={"operation_id": uuid4()}))
    second = app.store.save(
        first, first.model_copy(update={"version": 2, "phase": "blocked", "error": "checkpoint"})
    )
    with pytest.raises(IntegrationRejected):
        app.store.save(first, second)
    for sql in (
        "DELETE FROM orchestration.source_integration_events",
        "UPDATE orchestration.source_integration_events SET version=99",
        "DELETE FROM orchestration.source_integrations",
        "UPDATE orchestration.source_integrations SET source='main'",
    ):
        with pytest.raises(DBAPIError), queue_engine.begin() as c:
            c.execute(text(sql))


def dev_identity(e: Environment) -> Any:
    value = e.app.store.get(e.id).dev_record_id
    assert value is not None
    return value


def test_concurrent_claim_and_authority_loss_recovery(queue_engine: Engine, tmp_path: Path) -> None:
    e, plan, b, app = prepared(tmp_path, queue_engine)
    with ThreadPoolExecutor(max_workers=2) as pool:
        records = list(pool.map(lambda _: app.store.reserve(plan), range(2)))
    assert records[0] == records[1]
    b.ack_lost = True
    assert app.run(plan).phase == "blocked" and b.merges == 1
    current = e.app.store.get(e.id)
    e.auth.revoke(e.h.manifest.approval_id)
    e.app.invalidate(e.id, current.version, uuid4())
    # Cleanup has its own current trusted permission; historical review is provenance,
    # never renewed execution or content-modifying authority.
    b.ack_lost = False
    assert app.run(plan, cleanup_verifier=Stopped(e)).phase == "done" and b.merges == 1


def test_lifecycle_invalidation_at_conditional_merge_boundary(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    e, plan, b, app = prepared(tmp_path, queue_engine)
    original = b.squash_if_current

    def invalidate(*args: Any, **kwargs: Any) -> Any:
        state = e.app.store.get(e.id)
        e.app.invalidate(e.id, state.version, uuid4())
        return original(*args, **kwargs)

    monkeypatch.setattr(b, "squash_if_current", invalidate)
    assert app.run(plan).phase == "blocked" and b.merges == 0


def test_specific_founder_blocker_preserves_merge_and_status(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from orchestrator.domain.integration_completion import FounderDecisionRequired

    e, plan, b, app = prepared(tmp_path, queue_engine)
    current = b.current

    def decision(plan: IntegrationPlan, action: Any) -> IntegrationPermit:
        if action == "cleanup":
            raise FounderDecisionRequired("specific scoped cleanup decision")
        return current(plan, action)

    monkeypatch.setattr(b, "current", decision)
    result = app.run(plan)
    assert result.merge is not None and result.phase == "blocked"
    assert b.statuses[-1] == ("In Progress", "For approval")
    monkeypatch.setattr(b, "current", current)
    assert app.run(plan, cleanup_verifier=Stopped(e)).phase == "done" and b.merges == 1


def test_batch_route_requires_exact_completed_manifest_set(
    queue_engine: Engine, tmp_path: Path
) -> None:
    _, plan, _, app = prepared(tmp_path, queue_engine)
    batch = IntegrationPlan.model_validate(
        plan.model_copy(
            update={"kind": "batch", "source": "batch/synthetic", "required_operations": (uuid4(),)}
        ).model_dump()
    )
    with pytest.raises(IntegrationRejected, match="batch_issue_completion_missing"):
        app.store.reserve(batch)
    with pytest.raises(ValueError):
        IntegrationPlan.model_validate(plan.model_copy(update={"target": "main"}).model_dump())
    with pytest.raises(ValueError):
        IntegrationPlan.model_validate(plan.model_copy(update={"source": "develop"}).model_dump())
    flat_batch = IntegrationPlan.model_validate(
        plan.model_copy(update={"target": "batch/synthetic"}).model_dump()
    )
    assert flat_batch.kind == "issue"


def test_same_sha_remote_recreation_after_merge_is_preserved(
    queue_engine: Engine, tmp_path: Path
) -> None:
    _, plan, b, app = prepared(tmp_path, queue_engine)
    b.ack_lost = True
    assert app.run(plan).phase == "blocked" and b.merges == 1
    b.source = plan.head
    b.generation = "recreated-same-sha"
    result = app.run(plan)
    assert result.phase == "blocked" and result.merge is not None
    assert b.source == plan.head and b.deletes == 0 and b.merges == 1


class Stopped:
    def __init__(self, e: Environment) -> None:
        self.e = e

    def verify(self, record: Any) -> Any:
        from orchestrator.domain.integration_completion import CleanupStopProof

        return CleanupStopProof(
            operation_id=record.plan.operation_id,
            owner_id=record.cleanup_owner,
            fencing_token=record.cleanup_fence,
            record_version=record.version,
            remote_stopped=True,
            local_stopped=True,
            observed_at=self.e.clock.utcnow(),
        )


def takeover(app: IntegrationCompletion, e: Environment, plan: IntegrationPlan) -> Any:
    active = app.store.get(plan.operation_id)
    quarantined = app.store.quarantine_cleanup(active)
    reconciled = app.store.reconcile_cleanup(quarantined, Stopped(e).verify(quarantined))
    claimed = app.store.claim_cleanup(reconciled, uuid4())
    assert claimed.cleanup_fence == active.cleanup_fence + 1
    assert claimed.merge == active.merge
    return claimed


def test_concurrent_coordinators_cannot_take_active_cleanup(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from threading import Event

    _, plan, b, app = prepared(tmp_path, queue_engine)
    entered, release = Event(), Event()
    original = b.delete_source_if_current

    def pause(*args: Any, **kwargs: Any) -> None:
        entered.set()
        assert release.wait(5)
        original(*args, **kwargs)

    monkeypatch.setattr(b, "delete_source_if_current", pause)
    with ThreadPoolExecutor(max_workers=2) as pool:
        running = pool.submit(app.run, plan)
        try:
            assert entered.wait(5)
            active = app.store.get(plan.operation_id)
            concurrent = pool.submit(app.run, plan).result(timeout=2)
            assert concurrent == active and b.deletes == 0
            assert app.store.get(plan.operation_id) == active
        finally:
            release.set()
        assert running.result(timeout=5).phase == "done"
    assert b.deletes == 1 and b.merges == 1


@pytest.mark.parametrize("error", ["stale_guard", "stale_exception"])
def test_stale_owner_before_remote_delete_cannot_mutate_or_overwrite(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: str
) -> None:
    e, plan, b, app = prepared(tmp_path, queue_engine)
    original = b.delete_source_if_current
    newer: list[Any] = []

    def supersede(*args: Any, **kwargs: Any) -> None:
        newer.append(takeover(app, e, plan))
        if error == "stale_exception":
            raise OSError("stale coordinator error")
        original(*args, **kwargs)

    monkeypatch.setattr(b, "delete_source_if_current", supersede)
    result = app.run(plan)
    assert result == newer[0] == app.store.get(plan.operation_id)
    assert result.phase == "cleanup" and result.error is None
    assert result.cleanup_state == "active"
    assert b.deletes == 0 and b.source == plan.head
    assert app.run(plan) == result


@pytest.mark.parametrize("boundary", [1, 2, 3])
def test_stale_owner_at_each_local_destructive_boundary(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, boundary: int
) -> None:
    from contextlib import contextmanager

    e, plan, b, app = prepared(tmp_path, queue_engine)
    original = app.local.cleanup_if_current
    git_call = e.h.worktrees._git
    writes: list[tuple[str, ...]] = []
    newer: list[Any] = []

    def observe(path: Path, *args: str) -> str:
        if args[:2] == ("worktree", "remove") or args[:2] == ("update-ref", "-d"):
            writes.append(args)
        return git_call(path, *args)

    def fenced(p: Any, m: Any, w: Any, authorize: Any) -> None:
        calls = 0

        @contextmanager
        def stale() -> Any:
            nonlocal calls
            calls += 1
            if calls == boundary:
                newer.append(takeover(app, e, plan))
            with authorize():
                yield

        original(p, m, w, stale)

    monkeypatch.setattr(e.h.worktrees, "_git", observe)
    monkeypatch.setattr(app.local, "cleanup_if_current", fenced)
    result = app.run(plan)
    assert result == newer[0] == app.store.get(plan.operation_id)
    assert len(writes) == boundary - 1  # Only earlier, still-owned boundaries wrote.
    assert result.merge is not None and b.merges == 1 and b.deletes == 1
    if boundary == 1:
        dev = e.h.records.read("dev", dev_identity(e), DEVRecord)
        assert Path(dev.session.worktree.path).exists()
    elif boundary == 2:
        assert git(e.h.repo, "rev-parse", "refs/heads/" + plan.source) == plan.head
    else:
        assert git(e.h.repo, "rev-parse", "refs/remotes/origin/" + plan.source) == plan.head


def test_interrupted_cleanup_requires_exact_verified_stop_before_restart(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    e, plan, b, app = prepared(tmp_path, queue_engine)
    original = b.delete_source_if_current

    class Crash(BaseException):
        pass

    def crash(*args: Any, **kwargs: Any) -> None:
        original(*args, **kwargs)
        raise Crash()

    monkeypatch.setattr(b, "delete_source_if_current", crash)
    with pytest.raises(Crash):
        app.run(plan)
    active = app.store.get(plan.operation_id)
    assert active.cleanup_state == "active" and active.merge is not None
    assert app.run(plan) == active and b.deletes == 1
    quarantined = app.store.quarantine_cleanup(active)
    proof = Stopped(e).verify(quarantined)
    for changes in (
        {"owner_id": uuid4()},
        {"fencing_token": active.cleanup_fence + 1},
        {"record_version": active.version},
        {"remote_stopped": False},
        {"local_stopped": False},
        {"observed_at": e.clock.utcnow() - timedelta(seconds=40)},
    ):
        with pytest.raises(IntegrationRejected):
            app.store.reconcile_cleanup(quarantined, proof.model_copy(update=changes))
        assert app.store.get(plan.operation_id) == quarantined
    monkeypatch.setattr(b, "delete_source_if_current", original)
    result = app.run(plan, cleanup_verifier=Stopped(e))
    assert result.phase == "done" and result.cleanup_fence == active.cleanup_fence + 1
    assert result.cleanup_stop_proof is not None
    assert result.merge == active.merge and b.merges == b.deletes == 1


def test_mutation_context_serializes_quarantine_with_destructive_action(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from concurrent.futures import TimeoutError as FutureTimeout

    _, plan, b, app = prepared(tmp_path, queue_engine)
    newer: list[Any] = []

    def locked(expected: Any, merge: Any, p: Any, permit: Any, authorize: Any) -> None:
        active = app.store.get(plan.operation_id)
        with ThreadPoolExecutor(max_workers=1) as pool:
            with authorize():
                future = pool.submit(app.store.quarantine_cleanup, active)
                with pytest.raises(FutureTimeout):
                    future.result(timeout=0.1)
                b._delete(expected)
            newer.append(future.result(timeout=2))

    monkeypatch.setattr(b, "delete_source_if_current", locked)
    result = app.run(plan)
    assert result == newer[0] == app.store.get(plan.operation_id)
    assert result.cleanup_state == "reconciling" and b.deletes == 1
    # The in-flight, still-owned remote write finished before quarantine could
    # commit; every following local write is rejected by the old callback.
    dev = app.records.read("dev", dev_identity(b.e), DEVRecord)
    assert Path(dev.session.worktree.path).exists()
