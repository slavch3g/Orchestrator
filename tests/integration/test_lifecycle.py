import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import Engine, event, select, text
from sqlalchemy.exc import DBAPIError

from orchestrator.application.lifecycle import CorrectionLifecycle
from orchestrator.application.policy_packets import compile_packet, pin_batch
from orchestrator.application.scheduler import Scheduler, SystemSchedulerClock
from orchestrator.application.worktree_handoffs import PacketContext, WorktreeHandoffs
from orchestrator.domain.authorization import AuthorizationDenied
from orchestrator.domain.handoffs import (
    DEVRecord,
    HandoffContext,
    HandoffRejected,
    REVHandoff,
    WorktreeRecord,
)
from orchestrator.domain.jobs import CheckpointSpec, LeaseRejected, QueueUnavailable
from orchestrator.domain.lifecycle import CIEvidence, Lifecycle, LifecycleRejected
from orchestrator.domain.policy import PacketAttempt, ReviewTarget, content_hash
from orchestrator.domain.runner import ExecutionCheckpoint, ExecutionRequest
from orchestrator.domain.scheduler import BoundaryEvidence
from orchestrator.persistence.authorization import PostgresAuthorizationStore
from orchestrator.persistence.clock import PostgresSchedulerClock
from orchestrator.persistence.credits import PostgresCreditStore
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.leases import PostgresLeaseStore
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.lifecycle_tables import (
    lifecycle_events,
    preparation_events,
    preparation_intents,
)
from orchestrator.persistence.queue_tables import execution_slot
from orchestrator.persistence.quota import PostgresQuotaStore
from orchestrator.persistence.scheduler import PostgresSchedulerJournal
from orchestrator.providers.codex_funding import assess_funding
from tests.integration.test_authorization_store import observed_now
from tests.integration.test_job_queue import spec
from tests.integration.test_leases import Verifier
from tests.unit.test_authorization import manifest
from tests.unit.test_worktree_handoffs import Harness, Runner, evidence, git, validation


class OwnedRunner(Runner):
    def funding_assessment(self, request: ExecutionRequest) -> Any:
        return assess_funding(request, SystemSchedulerClock().utcnow())

    async def start(self, request: ExecutionRequest) -> Any:
        raise AssertionError("No live dispatch in lifecycle regression")

    async def resume(
        self,
        checkpoint: ExecutionCheckpoint,
        request: ExecutionRequest,
        *,
        reconciled: bool = False,
    ) -> Any:
        raise AssertionError("No live resume in lifecycle regression")

    async def interrupt(self, handle: Any) -> None:
        pass


class CI:
    def __init__(self, now: Callable[[], datetime]) -> None:
        self.now = now
        self.changes: dict[str, Any] = {}

    def observe(self, issue_id: str, head_sha: str, base_sha: str) -> CIEvidence:
        return CIEvidence(
            head_sha=head_sha,
            base_sha=base_sha,
            run_id="synthetic-trusted-CI",
            observed_at=self.now(),
            checks={"quality": "success", "postgres": "success"},
        ).model_copy(update=self.changes)


class Environment:
    def __init__(
        self,
        root: Path,
        engine: Engine,
        *,
        flat: bool = False,
        max_attempts: int = 4,
        pilot: bool = False,
    ) -> None:
        self.engine, self.max_attempts = engine, max_attempts
        self.h = Harness(
            root, nested=not flat, target="develop" if flat else "llm-13-orchestration"
        )
        self.h.runner = OwnedRunner()
        self.clock = PostgresSchedulerClock(engine)
        self.auth = PostgresAuthorizationStore(engine)
        now = observed_now(engine)
        self.h.manifest = manifest(
            now,
            base_sha=self.h.base,
            policy_revision=self.h.policy.manifest_reference,
            tasks=[
                t.model_copy(
                    update={"deadline": now + timedelta(minutes=25), "max_attempts": max_attempts}
                )
                for t in self.h.manifest.tasks
            ],
        )
        if pilot:
            self.h.manifest = self.h.manifest.model_copy(update={"pilot_attempt_limit": 2})
        self.auth.approve_manifest(self.h.manifest)
        self.q, self.leases = PostgresJobQueue(engine), PostgresLeaseStore(engine)
        self.h.service = WorktreeHandoffs(
            self.h.worktrees, self.h.records, self.auth, self.h.runner, self.clock
        )
        self.scheduler = Scheduler(
            self.q,
            self.leases,
            self.auth,
            PostgresQuotaStore(engine),
            PostgresCreditStore(engine),
            PostgresSchedulerJournal(engine),
            self.h.runner,
            clock=self.clock,
            review_binding=self.h.service.authenticates_review,
        )
        self.ci = CI(self.clock.utcnow)
        self.app = self.restart()
        self.id = uuid4()

    def restart(self) -> CorrectionLifecycle:
        return CorrectionLifecycle(
            PostgresLifecycleStore(self.engine),
            self.h.service,
            self.scheduler,
            self.ci,
            frozenset({"quality", "postgres"}),
        )

    def context(
        self, role: str = "DEV", round_number: int = 0, dev: DEVRecord | None = None
    ) -> PacketContext:
        m = self.h.manifest
        now = observed_now(self.engine)
        self.q.enqueue(
            spec(
                idempotency_key=str(uuid4()),
                issue_id="LLM-58",
                batch_id=m.batch_id,
                manifest_hash=m.digest,
                scope_hash=self.h.task.digest,
                policy_revision=m.policy_revision,
                base_sha=self.h.base,
                role=role,
                model="gpt-6.1-sol",
                reasoning="xhigh",
                max_attempts=self.max_attempts,
                available_at=now,
                expires_at=now + timedelta(minutes=10),
                time_budget_seconds=600,
            )
        )
        claim = self.q.claim("lifecycle-fixture", uuid4())
        assert claim
        target = (
            ReviewTarget(
                implementation_attempt_id=dev.session.lease_identity.attempt_id,
                implementation_session_id=dev.session.packet.attempt.session_id,
                head_sha=dev.report.candidate_sha,
                base_sha=self.h.base,
            )
            if dev
            else None
        )
        attempt = PacketAttempt(
            attempt_id=claim.attempt.attempt_id,
            session_id=uuid4(),
            role=role,
            number=claim.attempt.attempt_number,
            correction_round=round_number,
            deadline=claim.attempt.deadline,
            time_budget_seconds=600,
            model="gpt-6.1-sol",
            reasoning="xhigh",
            funding_mode="subscription",
            sandbox="workspace-write" if role == "DEV" else "read-only",
            policy_pin=pin_batch(m, self.h.policy),
            review_target=target,
        )
        packet = compile_packet(
            self.h.policy,
            m,
            claim,
            attempt,
            self.h.task,
            observed_now(self.engine),
            lifecycle_round=round_number,
        )
        return PacketContext(self.h.policy, m, claim, attempt, self.h.task, packet, round_number)

    def bind(
        self, context: PacketContext, dev: DEVRecord | None = None, version: int = 0
    ) -> tuple[Any, Any]:
        if dev is not None:
            version = self.app.store.get(self.id).version
        w = self.app.prepare_attempt(self.id, context, version=version)
        request = self.app.begin_dispatch(context.attempt.attempt_id)
        handle = self.h.runner.attach(request)
        now = observed_now(self.engine)
        self.h.runner.results[request.attempt_id] = self.h.runner.results[
            request.attempt_id
        ].model_copy(update={"started_at": now, "ended_at": now})
        self.leases.start(context.claim.attempt.identity, "codex/" + str(request.attempt_id))
        self.h.service.bind_runner(context, w, handle)
        return w, handle

    def start(
        self, round_number: int = 0, old: Lifecycle | None = None
    ) -> tuple[PacketContext, Any, Any, Lifecycle]:
        c = self.context(round_number=round_number)
        w, handle = self.bind(c, version=old.version if old else 0)
        state = self.app.start_dev(self.id, uuid4(), handle, version=old.version if old else 0)
        return c, w, handle, state

    def dev(
        self, round_number: int = 0, old: Lifecycle | None = None
    ) -> tuple[Lifecycle, DEVRecord]:
        c, w, handle, state = self.start(round_number, old)
        path = Path(w.path)
        (path / "change.txt").write_text(str(uuid4()))
        git(path, "add", "change.txt")
        git(path, "commit", "-m", "LLM-61 lifecycle fixture")
        report = self.h.report(c, git(path, "rev-parse", "HEAD"))
        self.h.runner.output(handle, report)
        record = asyncio.run(self.h.service.accept_dev(handle, report))
        state = self.app.submit_dev(self.id, state.version, uuid4(), record.record_id)
        state = self.settle(state)
        return state, record

    def settle(self, state: Lifecycle) -> Lifecycle:
        verification = uuid4()
        return self.app.reconcile(
            self.id, state.version, uuid4(), verification, Verifier(self.engine, verification)
        )

    def incomplete_review(self, state: Lifecycle, dev: DEVRecord) -> Lifecycle:
        state = self.app.check_ci(self.id, state.version, uuid4())
        context = self.context("REV", state.corrections, dev)
        _, handle = self.bind(context, dev)
        state = self.app.start_rev(self.id, state.version, uuid4(), handle)
        report = REVHandoff(
            context=HandoffContext.from_packet(context.packet),
            reviewed_head_sha=dev.report.candidate_sha,
            reviewed_base_sha=self.h.base,
            dev_record_id=dev.record_id,
            verdict="INCOMPLETE",
            findings=(),
            validations=(validation(),),
            evidence=(evidence(),),
            blockers=("CI review incomplete",),
            limitations=(),
        )
        self.h.runner.output(handle, report)
        fabricated = report.model_copy(update={"verdict": "PASS", "blockers": ()})
        with pytest.raises(HandoffRejected, match="substituted"):
            asyncio.run(self.h.service.accept_rev(handle, fabricated))
        with pytest.raises(HandoffRejected):
            self.app.submit_rev(self.id, state.version, uuid4(), uuid4())
        record = asyncio.run(self.h.service.accept_rev(handle, report))
        state = self.app.submit_rev(self.id, state.version, uuid4(), record.record_id)
        return self.settle(state)


@pytest.mark.parametrize("authority_loss", ["none", "revoked", "expired", "superseded"])
def test_complete_real_git_postgres_DEV_CI_independent_REV_lifecycle(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, authority_loss: str
) -> None:
    e = Environment(tmp_path, queue_engine)
    state, dev = e.dev()
    assert state.phase == "CI"
    state = e.app.check_ci(e.id, state.version, uuid4())
    assert state.phase == "READY_REV"
    context = e.context("REV", dev=dev)
    _, handle = e.bind(context, dev)
    request = handle.request
    assert request.base_sha == dev.report.candidate_sha and context.packet.base_sha == e.h.base
    assert e.scheduler._load(context.claim.attempt.identity, request)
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
    record = asyncio.run(e.h.service.accept_rev(handle, report))
    state = e.app.submit_rev(e.id, state.version, uuid4(), record.record_id)
    with queue_engine.connect() as c:
        assert (
            c.scalar(select(execution_slot.c.active_attempt_id)) == context.claim.attempt.attempt_id
        )
    read = e.h.records.read

    def missing_review(*args: Any, **kwargs: Any) -> Any:
        if args[0] == "reviews":
            raise HandoffRejected("worker_evidence_unavailable")
        return read(*args, **kwargs)

    monkeypatch.setattr(e.h.records, "read", missing_review)
    with pytest.raises(HandoffRejected):
        e.settle(state)
    assert e.app.store.get(e.id).phase == "RECONCILING"
    monkeypatch.setattr(e.h.records, "read", read)
    state = e.settle(state)
    assert state.phase == "VALIDATED" and state.corrections == 0
    assert e.restart().store.get(e.id) == state
    if authority_loss == "revoked":
        e.auth.revoke(e.h.manifest.approval_id)
    elif authority_loss == "expired":
        monkeypatch.setattr(
            "orchestrator.persistence.lifecycle.database_now", lambda c: e.h.manifest.expires_at
        )
    elif authority_loss == "superseded":
        e.auth.approve_manifest(
            e.h.manifest.model_copy(
                update={
                    "revision": 2,
                    "approval_id": uuid4(),
                    "approved_at": observed_now(queue_engine) - timedelta(seconds=1),
                }
            )
        )
    e.ci.changes = {"base_sha": "f" * 40}
    invalid = e.app.check_ci(e.id, state.version, uuid4())
    assert invalid.phase == "FAILED" and invalid.ci is None and invalid.rev_record_id is None


@pytest.mark.parametrize(
    "attack", ["failure", "stale", "wrong-head", "wrong-base", "missing-check", "pending"]
)
def test_CI_failure_staleness_and_exact_target(
    queue_engine: Engine, tmp_path: Path, attack: str
) -> None:
    e = Environment(tmp_path, queue_engine)
    state, _ = e.dev()
    changes: dict[str, Any] = {
        "failure": {"checks": {"quality": "failure", "postgres": "success"}},
        "stale": {"observed_at": e.clock.utcnow() - timedelta(seconds=30)},
        "wrong-head": {"head_sha": "f" * 40},
        "wrong-base": {"base_sha": "f" * 40},
        "missing-check": {"checks": {"quality": "success"}},
        "pending": {"checks": {"quality": "pending", "postgres": "success"}},
    }
    e.ci.changes = changes[attack]
    if attack in {"stale", "missing-check"}:
        with pytest.raises(LifecycleRejected):
            e.app.check_ci(e.id, state.version, uuid4())
    else:
        got = e.app.check_ci(e.id, state.version, uuid4())
        assert got.phase == (
            "CORRECTION" if attack == "failure" else "CI" if attack == "pending" else "FAILED"
        )


@pytest.mark.parametrize("max_attempts", [1, 2, 4])
def test_approved_retry_exhaustion_ends_after_exact_stop(
    queue_engine: Engine, tmp_path: Path, max_attempts: int
) -> None:
    e = Environment(tmp_path, queue_engine, max_attempts=max_attempts)
    old = None
    for number in range(max_attempts):
        _, _, _, state = e.start(number, old)
        pending = e.app.interrupt(e.id, state.version, uuid4())
        e.app = e.restart()
        old = e.settle(pending)
        assert old.phase == ("FAILED" if number == max_attempts - 1 else "CORRECTION")
    assert old is not None and old.corrections == max_attempts - 1


def test_combined_correction_exhaustion_persists_across_restart(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    old = None
    for round_number in range(4):
        state, _ = e.dev(round_number, old)
        e.app = e.restart()
        e.ci.changes = {"checks": {"quality": "failure", "postgres": "success"}}
        old = e.app.check_ci(e.id, state.version, uuid4())
        assert old.corrections == min(round_number + 1, 3)
    assert old is not None and old.phase == "FAILED"
    assert e.restart().store.get(e.id).corrections == 3


def test_duplicate_concurrent_transition_and_atomic_journal(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    state, _ = e.dev()

    def transition() -> str:
        try:
            return e.restart().check_ci(e.id, state.version, uuid4()).phase
        except LifecycleRejected:
            return "conflict"

    with ThreadPoolExecutor(max_workers=2) as pool:
        out = list(pool.map(lambda _: transition(), range(2)))
    assert sorted(out) == ["READY_REV", "conflict"]
    with queue_engine.connect() as c:
        assert len(c.execute(select(lifecycle_events)).all()) == 4
    e.ci.changes = {"head_sha": "f" * 40}
    before = e.app.store.get(e.id)

    def fail_insert(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> None:
        if statement.startswith("INSERT INTO orchestration.lifecycle_events"):
            raise RuntimeError("crash before journal")

    event.listen(queue_engine, "before_cursor_execute", fail_insert)
    try:
        with pytest.raises(RuntimeError):
            e.app.check_ci(e.id, before.version, uuid4())
    finally:
        event.remove(queue_engine, "before_cursor_execute", fail_insert)
    assert e.app.store.get(e.id) == before


def test_checkpoint_interruption_unresolved_stop_and_recovery(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    context, w, handle, state = e.start()
    (Path(w.path) / "partial.txt").write_text("preserve")
    checkpoint = CheckpointSpec(
        checkpoint_id=uuid4(), artifact_ref="checkpoint.json", content_hash="b" * 64
    )
    state = e.app.interrupt(e.id, state.version, uuid4(), checkpoint)
    e.app = e.restart()
    with pytest.raises(LeaseRejected):
        e.app.reconcile(e.id, state.version, uuid4(), uuid4())
    with queue_engine.connect() as c:
        assert (
            c.scalar(select(execution_slot.c.active_attempt_id)) == context.claim.attempt.attempt_id
        )
    assert e.leases.get_checkpoint(context.claim.attempt.attempt_id)
    state = e.settle(state)
    assert state.phase == "CORRECTION" and state.corrections == 1
    assert (Path(w.path) / "partial.txt").read_text() == "preserve"


@pytest.mark.parametrize("attack", ["revoked", "deadline", "forged-dev", "self-review", "pin"])
def test_authority_time_and_provenance_fail_closed(
    queue_engine: Engine, tmp_path: Path, attack: str
) -> None:
    e = Environment(tmp_path, queue_engine)
    context, _, handle, state = e.start()
    if attack == "revoked":
        e.auth.revoke(e.h.manifest.approval_id)
        with pytest.raises(AuthorizationDenied):
            e.h.service.bound_session(handle)
    elif attack == "deadline":
        from unittest.mock import patch

        with patch.object(e.auth, "current_time", return_value=context.attempt.deadline):
            with pytest.raises(HandoffRejected):
                e.h.service.bound_session(handle)
    elif attack == "forged-dev":
        with pytest.raises(HandoffRejected):
            e.app.submit_dev(e.id, state.version, uuid4(), uuid4())
    elif attack == "self-review":
        with pytest.raises(LifecycleRejected):
            e.app.start_rev(e.id, state.version, uuid4(), handle)
    else:
        modified = state.model_copy(
            update={
                "phase": "RECONCILING",
                "session": state.session.model_copy(
                    update={
                        "packet": state.session.packet.model_copy(update={"base_sha": "f" * 40})
                    }
                ),
            }
        )
        with pytest.raises(LifecycleRejected):
            e.app.store.save(modified.model_copy(update={"version": 2}), 1, uuid4(), "b" * 64)
    assert e.q.claim("competitor", uuid4()) is None


def test_history_constraints_and_idempotency(queue_engine: Engine, tmp_path: Path) -> None:
    e = Environment(tmp_path, queue_engine)
    _, _, _, state = e.start()
    event_id = uuid4()
    value = state.model_copy(
        update={"phase": "RECONCILING", "version": 2, "pending_outcome": "interrupted"}
    )
    digest = content_hash(value.model_dump(mode="json"))
    saved = e.app.store.save(value, 1, event_id, digest)
    assert e.app.store.save(value, 1, event_id, digest) == saved
    for sql in [
        "DELETE FROM orchestration.lifecycle_events",
        "TRUNCATE orchestration.lifecycle_events",
        "UPDATE orchestration.lifecycle_events SET command_hash='x'",
        "UPDATE orchestration.issue_lifecycles SET corrections=0",
        "DELETE FROM orchestration.issue_lifecycles",
    ]:
        with pytest.raises(DBAPIError), queue_engine.begin() as c:
            c.execute(text(sql))


def test_one_combined_limit_for_mixed_DEV_CI_REV_failures(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    state, dev = e.dev()
    old = e.incomplete_review(state, dev)
    assert old.phase == "CORRECTION" and old.corrections == 1
    state, _ = e.dev(1, old)
    e.ci.changes = {"checks": {"quality": "failure", "postgres": "success"}}
    old = e.app.check_ci(e.id, state.version, uuid4())
    assert old.corrections == 2
    _, _, _, state = e.start(2, old)
    old = e.settle(e.app.interrupt(e.id, state.version, uuid4()))
    assert old.corrections == 3
    e.ci.changes = {}
    state, dev = e.dev(3, old)
    final = e.incomplete_review(state, dev)
    assert final.phase == "FAILED" and final.corrections == 3


def test_pilot_counts_mixed_dev_and_rev_against_one_shared_allowance(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine, max_attempts=2, pilot=True)
    state, dev = e.dev()
    rejected = e.incomplete_review(state, dev)
    assert rejected.phase == "FAILED" and rejected.corrections == 0
    assert len(rejected.used_attempts) == 2
    assert e.restart().store.get(e.id) == rejected


def test_stop_commit_crash_restarts_from_trusted_exact_attempt_proof(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    _, _, _, active = e.start()
    pending = e.app.interrupt(e.id, active.version, uuid4())

    def crash(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> None:
        if statement.startswith("INSERT INTO orchestration.lifecycle_events"):
            raise RuntimeError("crash after exact stop commit")

    event.listen(queue_engine, "before_cursor_execute", crash)
    try:
        with pytest.raises(RuntimeError):
            e.settle(pending)
    finally:
        event.remove(queue_engine, "before_cursor_execute", crash)
    saved = e.app.store.get(e.id)
    assert saved.phase == "RECONCILING"
    attempt = e.q.get_attempt(saved.session.lease_identity.attempt_id)
    assert attempt and attempt.verification_id and attempt.stop_verification
    e.app = e.restart()
    recovered = e.app.reconcile(e.id, saved.version, uuid4(), uuid4())
    assert recovered.phase == "CORRECTION" and recovered.corrections == 1


def test_CI_is_required_before_REV_worktree_or_runner_preparation(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    state, dev = e.dev()
    context = e.context("REV", dev=dev)
    with pytest.raises(LifecycleRejected, match="before_REV_preparation"):
        e.app.prepare_attempt(e.id, context, version=state.version)
    assert not any(
        w.role == "REV"
        for w in e.h.records.all(
            "worktrees",
            WorktreeRecord,
        )
    )


def test_scheduler_stop_after_revocation_retains_exact_reservation(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    context, _, handle, state = e.start()
    e.auth.revoke(e.h.manifest.approval_id)
    saved = asyncio.run(e.app.stop_owned(e.id, state.version, uuid4(), handle, BoundaryEvidence()))
    assert saved.phase == "RECONCILING" and saved.ci is None
    with queue_engine.connect() as c:
        assert (
            c.scalar(select(execution_slot.c.active_attempt_id)) == context.claim.attempt.attempt_id
        )
    attempt = e.q.get_attempt(context.claim.attempt.attempt_id)
    assert attempt is not None and attempt.verification_id is None


def test_stale_successful_CI_is_durably_invalidated(queue_engine: Engine, tmp_path: Path) -> None:
    e = Environment(tmp_path, queue_engine)
    state, _ = e.dev()
    ready = e.app.check_ci(e.id, state.version, uuid4())
    e.ci.changes = {"observed_at": e.clock.utcnow() - timedelta(seconds=30)}
    failed = e.app.check_ci(e.id, ready.version, uuid4())
    assert failed.phase == "FAILED" and failed.ci is None and failed.rev_record_id is None


def test_active_REV_CI_invalidation_keeps_unresolved_slot(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    state, dev = e.dev()
    ready = e.app.check_ci(e.id, state.version, uuid4())
    context = e.context("REV", dev=dev)
    _, handle = e.bind(context, dev)
    review = e.app.start_rev(e.id, ready.version, uuid4(), handle)
    e.ci.changes = {"head_sha": "f" * 40}
    invalid = e.app.check_ci(e.id, review.version, uuid4())
    assert invalid.phase == "RECONCILING" and invalid.ci is None
    with queue_engine.connect() as c:
        assert (
            c.scalar(select(execution_slot.c.active_attempt_id)) == context.claim.attempt.attempt_id
        )


def test_changed_DEV_receipt_cannot_authenticate_REV_preparation(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    e = Environment(tmp_path, queue_engine)
    state, dev = e.dev()
    ready = e.app.check_ci(e.id, state.version, uuid4())
    context = e.context("REV", dev=dev)
    read = e.h.records.read

    def changed(*args: Any, **kwargs: Any) -> Any:
        record = read(*args, **kwargs)
        if args[0] == "dev":
            return record.model_copy(
                update={
                    "report": record.report.model_copy(update={"limitations": ("substituted",)})
                }
            )
        return record

    monkeypatch.setattr(e.h.records, "read", changed)
    with pytest.raises(LifecycleRejected, match="receipt_changed"):
        e.app.prepare_attempt(e.id, context, version=ready.version)


def test_concurrent_preparation_and_consumption_are_single_use(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    context = e.context()

    def prepare() -> str:
        try:
            e.app.prepare_attempt(e.id, context)
            return "prepared"
        except (HandoffRejected, LifecycleRejected, QueueUnavailable):
            return "denied"

    with ThreadPoolExecutor(max_workers=2) as pool:
        out = list(pool.map(lambda _: prepare(), range(2)))
    assert sorted(out) == ["denied", "prepared"]

    def dispatch() -> str:
        try:
            e.app.begin_dispatch(context.attempt.attempt_id)
            return "consumed"
        except LifecycleRejected:
            return "denied"

    with ThreadPoolExecutor(max_workers=2) as pool:
        out = list(pool.map(lambda _: dispatch(), range(2)))
    assert sorted(out) == ["consumed", "denied"]
    with queue_engine.connect() as c:
        assert len(c.execute(select(preparation_intents)).all()) == 1
        assert (
            len(
                c.execute(
                    select(preparation_events).where(preparation_events.c.phase == "dispatching")
                ).all()
            )
            == 1
        )


@pytest.mark.parametrize("crash_stage", ["prepared", "dispatching", "running"])
def test_preparation_restart_retains_slot_and_never_renews_execution(
    queue_engine: Engine, tmp_path: Path, crash_stage: str
) -> None:
    e = Environment(tmp_path, queue_engine)
    context = e.context()
    e.app.prepare_attempt(e.id, context)
    attempt_id = context.attempt.attempt_id
    original = e.app.store.get_preparation(attempt_id)
    if crash_stage != "prepared":
        e.app.begin_dispatch(attempt_id)
    if crash_stage == "running":
        e.leases.start(context.claim.attempt.identity, "codex/" + str(attempt_id))
    restarted = e.restart()
    with pytest.raises(LifecycleRejected):
        restarted.begin_dispatch(attempt_id)
    with pytest.raises(LeaseRejected):
        restarted.recover_preparation(attempt_id, uuid4())
    with queue_engine.connect() as c:
        assert c.scalar(select(execution_slot.c.active_attempt_id)) == attempt_id
    verification = uuid4()
    resolved = restarted.recover_preparation(
        attempt_id, verification, Verifier(queue_engine, verification)
    )
    assert resolved.phase == "resolved" and resolved.deadline == original.deadline
    assert (
        resolved.remaining_seconds == original.remaining_seconds
        and resolved.monotonic_deadline == original.monotonic_deadline
    )
    with pytest.raises(LifecycleRejected):
        restarted.begin_dispatch(attempt_id)


def test_registration_rejection_after_start_is_durable_and_retained(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    context = e.context()
    w, handle = e.bind(context)

    def crash(
        conn: Any, cursor: Any, statement: str, parameters: Any, ctx: Any, executemany: bool
    ) -> None:
        if statement.startswith("INSERT INTO orchestration.lifecycle_events"):
            raise RuntimeError("crash at registration")

    event.listen(queue_engine, "before_cursor_execute", crash)
    try:
        with pytest.raises(RuntimeError):
            e.app.start_dev(e.id, uuid4(), handle)
    finally:
        event.remove(queue_engine, "before_cursor_execute", crash)
    intent = e.app.store.get_preparation(context.attempt.attempt_id)
    assert (
        intent.phase == "reconciling" and e.app.store.find(e.h.manifest.batch_id, "LLM-58") is None
    )
    with queue_engine.connect() as c:
        assert c.scalar(select(execution_slot.c.active_attempt_id)) == context.attempt.attempt_id
    assert Path(w.path).exists()


def test_dispatch_api_tracks_funding_denial_without_starting_runner(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    context = e.context()
    e.app.prepare_attempt(e.id, context)
    result = asyncio.run(e.app.dispatch_prepared(context.attempt.attempt_id, BoundaryEvidence()))
    assert result.action == "blocked"
    assert e.app.store.get_preparation(context.attempt.attempt_id).phase == "reconciling"
    assert not e.h.runner.handles
    with pytest.raises(LifecycleRejected):
        e.app.begin_dispatch(context.attempt.attempt_id)


def test_authority_loss_after_synthetic_start_stops_and_tracks_rejection(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    e = Environment(tmp_path, queue_engine)
    context = e.context()
    e.app.prepare_attempt(e.id, context)
    # Test-only dormant-path exercise; production funding deny tests remain intact.
    monkeypatch.setattr(
        e.scheduler, "_evaluate", lambda *args: ((), SimpleNamespace(dispatch_enabled=True), None)
    )
    make_event = e.scheduler._event

    def dormant_event(
        claim: Any,
        request: Any,
        operation: Any,
        started: Any,
        reasons: Any,
        funding: Any = None,
        quota: Any = None,
        result: Any = None,
    ) -> Any:
        return make_event(claim, request, operation, started, reasons, None, quota, result)

    monkeypatch.setattr(e.scheduler, "_event", dormant_event)

    async def started(request: ExecutionRequest) -> Any:
        handle = e.h.runner.attach(request)
        e.auth.revoke(e.h.manifest.approval_id)
        return handle

    monkeypatch.setattr(e.h.runner, "start", started)
    with pytest.raises(AuthorizationDenied):
        asyncio.run(e.app.dispatch_prepared(context.attempt.attempt_id, BoundaryEvidence()))
    intent = e.app.store.get_preparation(context.attempt.attempt_id)
    assert intent.phase == "reconciling"
    with queue_engine.connect() as c:
        assert c.scalar(select(execution_slot.c.active_attempt_id)) == context.attempt.attempt_id


@pytest.mark.parametrize("authority_loss", ["revoked", "expired", "superseded"])
def test_authority_loss_blocks_success_but_not_invalidation(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, authority_loss: str
) -> None:
    e = Environment(tmp_path, queue_engine)
    state, _ = e.dev()
    if authority_loss == "revoked":
        e.auth.revoke(e.h.manifest.approval_id)
    elif authority_loss == "expired":
        monkeypatch.setattr(
            "orchestrator.persistence.lifecycle.database_now", lambda c: e.h.manifest.expires_at
        )
    else:
        e.auth.approve_manifest(
            e.h.manifest.model_copy(
                update={
                    "revision": 2,
                    "approval_id": uuid4(),
                    "approved_at": observed_now(queue_engine) - timedelta(seconds=1),
                }
            )
        )
    with pytest.raises(LifecycleRejected):
        e.app.check_ci(e.id, state.version, uuid4())
    failed = e.app.invalidate(e.id, state.version, uuid4())
    assert (
        failed.phase == "FAILED" and failed.ci is None and failed.corrections == state.corrections
    )


def test_registered_receipt_recovery_after_revocation_records_only_failure(
    queue_engine: Engine, tmp_path: Path
) -> None:
    e = Environment(tmp_path, queue_engine)
    context, _, handle, state = e.start()
    report = e.h.report(context, e.h.base).model_copy(update={"changed_files": ()})
    e.h.runner.output(handle, report)
    record = asyncio.run(e.h.service.accept_dev(handle, report))
    pending = e.app.submit_dev(e.id, state.version, uuid4(), record.record_id)
    assert pending.pending_outcome == "succeeded"
    e.auth.revoke(e.h.manifest.approval_id)
    verification = uuid4()
    resolved = e.restart().recover_preparation(
        context.attempt.attempt_id, verification, Verifier(queue_engine, verification)
    )
    failed = e.app.store.get(e.id)
    assert resolved.phase == "resolved" and failed.phase == "FAILED" and failed.corrections == 0
    assert failed.dev_record_id == pending.dev_record_id
    stopped = e.q.get_attempt(context.attempt.attempt_id)
    assert stopped is not None and stopped.state == "succeeded"
    assert stopped.verification_id == verification


def correction_preparation(e: Environment) -> tuple[PacketContext, Lifecycle]:
    state, _ = e.dev()
    e.ci.changes = {"checks": {"quality": "failure", "postgres": "success"}}
    correction = e.app.check_ci(e.id, state.version, uuid4())
    context = e.context(round_number=correction.corrections)
    e.app.prepare_attempt(e.id, context, version=correction.version)
    return context, correction


def test_DEV_guard_rechecks_durable_eligibility_after_consumed_snapshot(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    e = Environment(tmp_path, queue_engine)
    context, old = correction_preparation(e)
    request = e.app.begin_dispatch(context.attempt.attempt_id)
    original_current = e.h.service._current

    def invalidate_after_intent_read(
        packet_context: PacketContext, *, initial: bool = False
    ) -> None:
        e.app.invalidate(e.id, old.version, uuid4())
        original_current(packet_context, initial=initial)

    monkeypatch.setattr(e.h.service, "_current", invalidate_after_intent_read)
    with pytest.raises(LifecycleRejected):
        e.app._dispatch_guard(context.claim.attempt.identity, request)
    intent = e.app.store.get_preparation(context.attempt.attempt_id)
    assert intent.phase == "reconciling" and intent.monotonic_deadline == request.monotonic_deadline
    assert context.attempt.attempt_id not in e.h.runner.handles
    with queue_engine.connect() as c:
        assert c.scalar(select(execution_slot.c.active_attempt_id)) == context.attempt.attempt_id


def test_DEV_invalidation_before_final_gate_causes_zero_runner_starts(
    queue_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    e = Environment(tmp_path, queue_engine)
    context, old = correction_preparation(e)
    # Test-only access to the dormant post-funding boundary, no live provider.
    monkeypatch.setattr(
        e.scheduler, "_evaluate", lambda *args: ((), SimpleNamespace(dispatch_enabled=True), None)
    )
    make_event = e.scheduler._event

    def dormant_event(
        claim: Any,
        request: Any,
        operation: Any,
        started: Any,
        reasons: Any,
        funding: Any = None,
        quota: Any = None,
        result: Any = None,
    ) -> Any:
        return make_event(claim, request, operation, started, reasons, None, quota, result)

    monkeypatch.setattr(e.scheduler, "_event", dormant_event)
    lease_start = e.leases.start

    def invalidate_after_lease_start(identity: Any, execution_ref: str) -> Any:
        started = lease_start(identity, execution_ref)
        e.app.invalidate(e.id, old.version, uuid4())
        return started

    monkeypatch.setattr(e.leases, "start", invalidate_after_lease_start)
    starts = []

    async def runner_start(request: ExecutionRequest) -> Any:
        starts.append(request.attempt_id)
        raise AssertionError("invalidated DEV must never start")

    monkeypatch.setattr(e.h.runner, "start", runner_start)
    with pytest.raises(LifecycleRejected):
        asyncio.run(e.app.dispatch_prepared(context.attempt.attempt_id, BoundaryEvidence()))
    assert not starts
    intent = e.app.store.get_preparation(context.attempt.attempt_id)
    assert (
        intent.phase == "reconciling" and intent.packet.attempt.correction_round == old.corrections
    )
    with queue_engine.connect() as c:
        assert c.scalar(select(execution_slot.c.active_attempt_id)) == context.attempt.attempt_id


def test_concurrent_invalidation_serializes_before_dispatch_gate(
    queue_engine: Engine, tmp_path: Path
) -> None:
    from threading import Event

    e = Environment(tmp_path, queue_engine)
    context, old = correction_preparation(e)
    request = e.app.begin_dispatch(context.attempt.attempt_id)
    invalidating, release = Event(), Event()

    def hold_transaction(
        conn: Any, cursor: Any, statement: str, parameters: Any, ctx: Any, executemany: bool
    ) -> None:
        if statement.startswith("UPDATE orchestration.issue_lifecycles"):
            invalidating.set()
            assert release.wait(2)

    event.listen(queue_engine, "after_cursor_execute", hold_transaction)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            invalidation = pool.submit(e.app.invalidate, e.id, old.version, uuid4())
            assert invalidating.wait(2)
            dispatch = pool.submit(e.app._dispatch_guard, context.claim.attempt.identity, request)
            release.set()
            assert invalidation.result().phase == "FAILED"
            with pytest.raises(LifecycleRejected):
                dispatch.result()
    finally:
        release.set()
        event.remove(queue_engine, "after_cursor_execute", hold_transaction)
    assert e.app.store.get_preparation(context.attempt.attempt_id).phase == "reconciling"
    assert context.attempt.attempt_id not in e.h.runner.handles
