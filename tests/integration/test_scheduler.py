import asyncio
import hashlib
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import patch
from uuid import uuid4

import pytest
from sqlalchemy import Engine, delete, select, text, update
from sqlalchemy.exc import DBAPIError

from orchestrator.application.scheduler import Scheduler, request_hash
from orchestrator.domain.funding import FundingAssessment
from orchestrator.domain.jobs import IdempotencyConflict, LeaseRejected
from orchestrator.domain.runner import (
    ExecutionCheckpoint,
    ExecutionRequest,
    ExecutionResult,
    ModelMetadata,
    Outcome,
    QuotaSnapshot,
)
from orchestrator.domain.scheduler import BoundaryEvidence, QualityEvidence, SchedulerUnavailable
from orchestrator.persistence.authorization import PostgresAuthorizationStore
from orchestrator.persistence.credits import PostgresCreditStore
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.leases import PostgresLeaseStore
from orchestrator.persistence.quota import PostgresQuotaStore
from orchestrator.persistence.scheduler import PostgresSchedulerJournal
from orchestrator.persistence.scheduler_tables import scheduler_events
from orchestrator.providers.codex_funding import assess_funding
from tests.integration.test_authorization_store import observed_now
from tests.integration.test_job_queue import spec
from tests.integration.test_leases import Verifier
from tests.unit.test_authorization import manifest
from tests.unit.test_quota_policy import bounds, telemetry, usage


class MockRunner:
    """No live transport; even an optimistic mock must never receive start/resume."""

    def __init__(self) -> None:
        self.started = self.resumed = self.interrupted = self.collected = 0
        self.changes: dict[str, Any] = {}
        self.on_funding: Any = None
        self.stall = False
        self.result: ExecutionResult | None = None
        self.owned: Any = None

    def funding_assessment(self, request: ExecutionRequest) -> FundingAssessment:
        if self.on_funding:
            self.on_funding()
        return assess_funding(request, datetime.now(UTC)).model_copy(update=self.changes)

    def owns_handle(self, handle: Any, request: ExecutionRequest) -> bool:
        return handle is self.owned and handle.request == request

    async def start(self, request: ExecutionRequest) -> Any:
        self.started += 1
        raise AssertionError("LLM-48 must deny even a mocked successful provider")

    async def resume(
        self,
        checkpoint: ExecutionCheckpoint,
        request: ExecutionRequest,
        *,
        reconciled: bool = False,
    ) -> Any:
        self.resumed += 1
        raise AssertionError("funding cannot be bypassed through resume")

    async def interrupt(self, handle: Any) -> None:
        self.interrupted += 1
        if self.stall:
            await asyncio.sleep(10)

    async def collect_result(self, handle: Any) -> ExecutionResult:
        self.collected += 1
        if self.stall:
            await asyncio.sleep(10)
        assert self.result
        return self.result


def build(engine: Engine, runner: MockRunner) -> Scheduler:
    return Scheduler(
        PostgresJobQueue(engine),
        PostgresLeaseStore(engine),
        PostgresAuthorizationStore(engine),
        PostgresQuotaStore(engine),
        PostgresCreditStore(engine),
        PostgresSchedulerJournal(engine),
        runner,
    )


def prepare(
    engine: Engine, **changes: Any
) -> tuple[Scheduler, Any, ExecutionRequest, BoundaryEvidence, Any]:
    now = observed_now(engine)
    original = manifest(now)
    task = original.tasks[0].model_copy(update={"issue_id": "LLM-49", "max_attempts": 4})
    m = original.model_copy(update={"tasks": (task,)})
    runner = MockRunner()
    scheduler = build(engine, runner)
    PostgresAuthorizationStore(engine).approve_manifest(m)
    values = dict(
        issue_id="LLM-49",
        batch_id=m.batch_id,
        manifest_hash=m.digest,
        policy_revision=m.policy_revision,
        model="gpt-6.1-sol",
        time_budget_seconds=600,
        max_attempts=4,
        available_at=now - timedelta(seconds=1),
        expires_at=now + timedelta(minutes=10),
    )
    values.update(changes)
    scheduler.queue.enqueue(spec(**values))
    claim = scheduler.claim("primary-test-worker", uuid4())
    assert claim
    request = ExecutionRequest(
        attempt_id=claim.attempt.attempt_id,
        role=claim.job.role,
        issue_id=claim.job.issue_id,
        base_sha=claim.job.base_sha,
        worktree=Path("/synthetic/orchestrator"),
        instructions="synthetic scoped test only",
        model=claim.job.model,
        reasoning=claim.job.reasoning,
        deadline=claim.attempt.deadline,
        time_budget_seconds=600,
    )
    quality = QualityEvidence(
        attempt_id=request.attempt_id,
        scope_hash=claim.job.scope_hash,
        base_sha=request.base_sha,
        model=request.model,
        reasoning=request.reasoning,
        accepted=True,
        observed_at=now,
        valid_until=now + timedelta(seconds=25),
    )
    return scheduler, claim, request, BoundaryEvidence(quality=quality, quota=telemetry(now)), m


def dispatch(s: Scheduler, claim: Any, r: ExecutionRequest, e: BoundaryEvidence, **kw: Any) -> Any:
    return asyncio.run(s.dispatch(claim.attempt.identity, r, e, **kw))


def test_real_boundary_typed_denial_and_restart_replay(queue_engine: Engine) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    result = dispatch(s, c, r, e)
    assert result.action == "blocked" and "funding_capability_gap" in result.reasons
    assert result.funding and result.funding.attempt_id == r.attempt_id
    assert result.quota and result.quota.reason == "consumption_unknown"
    assert result.estimated_consumption is result.actual_consumption is None
    assert result.quota_delta is result.credit_delta is None
    assert s.queue.get_attempt(r.attempt_id).state == "reconciling"  # type: ignore[union-attr]
    queue_engine.dispose()
    restarted = build(queue_engine, MockRunner())
    assert dispatch(restarted, c, r, e) == result
    assert restarted.claim("other-worker", uuid4()) is None
    assert s.runner.started == s.runner.resumed == 0  # type: ignore[attr-defined]
    assert request_hash(r) == result.request_hash
    assert "synthetic scoped test only" not in result.model_dump_json()
    with pytest.raises(IdempotencyConflict):
        dispatch(restarted, c, r.model_copy(update={"instructions": "different"}), e)


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"evaluated_at": datetime.now(UTC) - timedelta(seconds=60)}, "funding_stale"),
        ({"attempt_id": uuid4()}, "funding_mismatch"),
        ({"model": "other"}, "funding_mismatch"),
        ({"reasoning": "low"}, "funding_mismatch"),
        ({"funding_mode": "credits"}, "funding_mismatch"),
        ({"dispatch_enabled": True}, "funding_invalid_or_untrusted"),
    ],
)
def test_stale_mismatched_and_optimistic_mock_capabilities_never_dispatch(
    queue_engine: Engine, changes: dict[str, Any], reason: str
) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    s.runner.changes = changes  # type: ignore[attr-defined]
    result = dispatch(s, c, r, e)
    assert reason in result.reasons and "funding_capability_gap" in result.reasons
    assert not result.live_dispatch_enabled
    assert s.runner.started == s.runner.resumed == 0  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "case", ["revoked", "exception", "new-child", "unknown-effort", "outside-model"]
)
def test_current_authority_effort_and_explicit_scope(queue_engine: Engine, case: str) -> None:
    changes = {
        "new-child": {"issue_id": "LLM-999"},
        "exception": {"reasoning": "max"},
        "unknown-effort": {"reasoning": "invented"},
        "outside-model": {"model": "unapproved"},
    }
    s, c, r, e, m = prepare(queue_engine, **changes.get(case, {}))
    if case == "revoked":
        PostgresAuthorizationStore(queue_engine).revoke(m.approval_id)
    result = dispatch(s, c, r, e)
    assert "authorization_denied_or_unavailable" in result.reasons
    assert s.runner.started == 0  # type: ignore[attr-defined]


@pytest.mark.parametrize("case", ["missing", "false", "stale", "scope", "model", "attempt"])
def test_quality_binding(queue_engine: Engine, case: str) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    assert e.quality
    changes: dict[str, dict[str, Any]] = {
        "false": {"accepted": False},
        "stale": {"valid_until": observed_now(queue_engine)},
        "scope": {"scope_hash": "f" * 64},
        "model": {"model": "other"},
        "attempt": {"attempt_id": uuid4()},
    }
    q = None if case == "missing" else e.quality.model_copy(update=changes[case])
    result = dispatch(s, c, r, e.model_copy(update={"quality": q}))
    assert "quality_missing_stale_or_mismatched" in result.reasons


def test_authority_revoked_during_control_checks_is_rechecked(queue_engine: Engine) -> None:
    s, c, r, e, m = prepare(queue_engine)
    s.runner.on_funding = lambda: PostgresAuthorizationStore(queue_engine).revoke(m.approval_id)  # type: ignore[attr-defined]
    result = dispatch(s, c, r, e)
    assert "authorization_denied_or_unavailable" in result.reasons


@pytest.mark.parametrize("mode", ["subscription", "credits"])
def test_unsupported_credits_no_automatic_fallback(queue_engine: Engine, mode: str) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    r = ExecutionRequest.model_validate({**r.model_dump(), "funding_mode": mode})
    result = dispatch(s, c, r, e)
    assert result.funding_mode == mode and not result.live_dispatch_enabled
    assert ("credit_permission_missing" in result.reasons) == (mode == "credits")
    assert result.funding and not result.funding.metered_fallback


def prime_running(
    s: Scheduler,
    c: Any,
    r: ExecutionRequest,
    *,
    persist: bool = True,
    execution_ref: str | None = None,
) -> SimpleNamespace:
    # Synthetic persisted in-flight work exercises stop/recovery without ever
    # bypassing the real scheduler funding gate to create a provider task.
    if persist:
        s.leases.start(c.attempt.identity, execution_ref or "codex/" + str(r.attempt_id))
    cp = ExecutionCheckpoint(
        attempt_id=r.attempt_id,
        repository=r.repository,
        issue_id=r.issue_id,
        role=r.role,
        base_sha=r.base_sha,
        worktree=r.worktree,
        thread_id="synthetic-thread",
        turn_id="synthetic-turn",
        recorded_at=datetime.now(UTC),
        process_stopped=True,
        requires_reconciliation=False,
    )
    runner = cast(MockRunner, s.runner)
    runner.result = ExecutionResult(
        attempt_id=r.attempt_id,
        outcome=Outcome.SUCCEEDED,
        started_at=datetime.now(UTC),
        deadline=r.deadline,
        ended_at=datetime.now(UTC),
        elapsed_seconds=1,
        metadata=ModelMetadata(requested_model=r.model, requested_reasoning=r.reasoning),
        checkpoint=cp,
        process_stopped=True,
        events=(),
    )
    runner.owned = SimpleNamespace(request=r)
    return cast(SimpleNamespace, runner.owned)


def test_continuation_denial_cancels_exact_attempt_and_recovery_requires_proof(
    queue_engine: Engine,
) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    handle = prime_running(s, c, r)
    result = asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    assert result.action == "stop" and "funding_capability_gap" in result.reasons
    assert result.reported_runner_outcome == Outcome.SUCCEEDED
    assert result.runner_elapsed_seconds == 1 and result.actual_funding_mode is None
    assert s.runner.interrupted == 1 and result.process_stopped is True  # type: ignore[attr-defined]
    assert result.reported_model is None  # requested settings never copied as actual
    assert s.claim("other", uuid4()) is None
    with pytest.raises(LeaseRejected):
        s.recover(c.attempt.identity, uuid4(), "interrupted", retry=True)
    vid = uuid4()
    ended = s.recover(
        c.attempt.identity, vid, "interrupted", verifier=Verifier(queue_engine, vid), retry=True
    )
    assert ended.state == "interrupted"
    assert s.recover(c.attempt.identity, vid, "interrupted", retry=True) == ended
    next_claim = s.claim("primary-test-worker", uuid4())
    assert next_claim and next_claim.attempt.fencing_token > c.attempt.fencing_token
    next_request = r.model_copy(
        update={
            "attempt_id": next_claim.attempt.attempt_id,
            "deadline": next_claim.attempt.deadline,
        }
    )
    blocked = dispatch(s, next_claim, next_request, e, resume_from=r.attempt_id)
    assert "funding_capability_gap" in blocked.reasons
    assert s.runner.started == s.runner.resumed == 0  # type: ignore[attr-defined]


def test_foreign_handle_and_stale_fence_are_never_interrupted(queue_engine: Engine) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    prime_running(s, c, r)
    foreign = SimpleNamespace(request=r.model_copy(update={"attempt_id": uuid4()}))
    with pytest.raises(LeaseRejected, match="foreign_runner_handle"):
        asyncio.run(s.continue_owned(c.attempt.identity, r, foreign, e))
    with pytest.raises(LeaseRejected):
        asyncio.run(s.dispatch(c.attempt.identity.model_copy(update={"fencing_token": 999}), r, e))
    assert s.runner.interrupted == 0  # type: ignore[attr-defined]


def test_control_disconnect_stops_without_releasing_reservation(queue_engine: Engine) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    handle = prime_running(s, c, r)
    with patch.object(s.authorization, "check_attempt", side_effect=RuntimeError("unavailable")):
        result = asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    assert "authorization_denied_or_unavailable" in result.reasons
    assert result.action == "stop" and s.claim("other", uuid4()) is None


@pytest.mark.parametrize("binding_loss", [False, True])
def test_stalled_cancellation_is_bounded_by_absolute_deadline(
    queue_engine: Engine, binding_loss: bool
) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    r = r.model_copy(
        update={
            "deadline": datetime.now(UTC) + timedelta(seconds=0.25),
            "time_budget_seconds": 0.25,
        }
    )
    handle = prime_running(s, c, r, execution_ref="different-execution" if binding_loss else None)
    s.runner.stall = True  # type: ignore[attr-defined]
    import time

    start = time.monotonic()
    with pytest.raises(SchedulerUnavailable):
        asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    assert time.monotonic() - start < 0.4
    assert cast(MockRunner, s.runner).collected == 1
    assert s.claim("other", uuid4()) is None


def test_expired_request_and_wrong_resume_never_submit(queue_engine: Engine) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    with pytest.raises(SchedulerUnavailable):
        dispatch(
            s, c, r.model_copy(update={"deadline": datetime.now(UTC) - timedelta(seconds=1)}), e
        )
    with pytest.raises(IdempotencyConflict):
        dispatch(s, c, r, e, resume_from=uuid4())
    with pytest.raises(LeaseRejected):
        dispatch(build(queue_engine, MockRunner()), c, r, e, resume_from=uuid4())
    assert s.runner.started == s.runner.resumed == 0  # type: ignore[attr-defined]


def test_heartbeat_cannot_extend_original_deadline(queue_engine: Engine) -> None:
    s, c, _, _, _ = prepare(queue_engine)
    before = c.attempt.deadline
    renewed = s.leases.heartbeat(c.attempt.identity, lease_seconds=300)
    assert renewed.deadline == before and renewed.lease_expires_at <= before


def test_offline_pending_jobs_and_expired_scope_survive_restart(queue_engine: Engine) -> None:
    s, c, r, e, m = prepare(queue_engine)
    pending = s.queue.enqueue(
        spec(
            issue_id="LLM-49",
            batch_id=m.batch_id,
            manifest_hash=m.digest,
            policy_revision=m.policy_revision,
            model=r.model,
            time_budget_seconds=600,
            available_at=datetime.now(UTC) + timedelta(seconds=30),
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
    )
    queue_engine.dispose()
    restarted = build(queue_engine, MockRunner())
    assert restarted.queue.get_job(pending.job_id) == pending
    PostgresAuthorizationStore(queue_engine).revoke(m.approval_id)
    result = dispatch(restarted, c, r, e)
    assert "authorization_denied_or_unavailable" in result.reasons
    assert restarted.queue.get_job(pending.job_id) == pending


@pytest.mark.parametrize("weekly", [False, True])
def test_cross_job_account_reserve_reset_and_restart_do_not_bypass_boundary(
    queue_engine: Engine, weekly: bool
) -> None:
    s, c, r, e, m = prepare(queue_engine)
    q = PostgresQuotaStore(queue_engine)
    raw = usage(
        telemetry(observed_now(queue_engine)),
        primary=10 if weekly else 96.7,
        weekly=96.7 if weekly else 20,
    )
    # Trusted synthetic arithmetic fixture, never supplied as live capability.
    state = q.check_job(
        c.job.job_id,
        raw,
        bounds(raw, unobserved_percent=0.1, requested_percent=0.1, granularity_percent=0.1),
        identity=c.attempt.identity,
    )
    assert state.decision.reason == "reserve_reached" and state.decision.resume_after
    vid = uuid4()
    s.recover(c.attempt.identity, vid, "interrupted", verifier=Verifier(queue_engine, vid))
    s.queue.enqueue(
        spec(
            issue_id="LLM-49",
            batch_id=m.batch_id,
            manifest_hash=m.digest,
            policy_revision=m.policy_revision,
            model=r.model,
            time_budget_seconds=600,
        )
    )
    queue_engine.dispose()
    next_claim = s.claim("primary-test-worker", uuid4())
    assert next_claim
    next_request = r.model_copy(
        update={
            "attempt_id": next_claim.attempt.attempt_id,
            "deadline": next_claim.attempt.deadline,
        }
    )
    result = dispatch(s, next_claim, next_request, e)
    shared = q.get_subscription_state()
    assert shared.decision and shared.decision.resume_after == state.decision.resume_after
    assert not result.live_dispatch_enabled and result.action == "blocked"


def test_dispatch_journal_is_atomic_and_append_only(queue_engine: Engine) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    result = dispatch(s, c, r, e)

    def replay(_: int) -> Any:
        return PostgresSchedulerJournal(queue_engine).record(
            result.model_copy(update={"event_id": uuid4()})
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        records = list(pool.map(replay, range(4)))
    assert all(record == result and not created for record, created in records)
    for operation in (
        delete(scheduler_events),
        update(scheduler_events).values(operation="stop"),
        text("TRUNCATE orchestration.scheduler_events"),
    ):
        with pytest.raises(DBAPIError), queue_engine.begin() as connection:
            connection.execute(operation)
    with queue_engine.connect() as connection:
        assert len(connection.execute(select(scheduler_events)).all()) == 1
    from alembic import command
    from alembic.config import Config

    with pytest.raises(DBAPIError):
        command.downgrade(Config("alembic.ini"), "0008")
    assert s.journal.dispatch_event(r.attempt_id) == result


@pytest.mark.parametrize("case", ["missing", "stale", "unknown", "five-hour-reset", "weekly-reset"])
def test_missing_stale_and_reset_telemetry_at_boundary(queue_engine: Engine, case: str) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    now = observed_now(queue_engine)
    data: QuotaSnapshot | None = telemetry(now)
    if case == "missing":
        data = None
    elif case == "stale":
        data = telemetry(now - timedelta(seconds=30))
    elif case == "unknown":
        assert data
        data = data.model_copy(update={"complete": False})
    elif case.endswith("reset"):
        name = "primary" if case.startswith("five") else "secondary"
        old = now - timedelta(seconds=2)
        data = telemetry(old)
        data = data.model_copy(
            update={
                "windows": tuple(
                    w.model_copy(update={"resets_at": now - timedelta(seconds=1)})
                    if w.scope.endswith(name)
                    else w
                    for w in data.windows
                )
            }
        )
    result = dispatch(s, c, r, e.model_copy(update={"quota": data}))
    assert result.quota and result.quota.action == "stop"
    assert not result.live_dispatch_enabled
    assert s.runner.started == 0  # type: ignore[attr-defined]


def test_revocation_during_running_attempt_never_accepts_mock_success(queue_engine: Engine) -> None:
    s, c, r, e, m = prepare(queue_engine)
    handle = prime_running(s, c, r)
    PostgresAuthorizationStore(queue_engine).revoke(m.approval_id)
    result = asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    assert result.action == "stop" and "authorization_denied_or_unavailable" in result.reasons
    assert s.runner.interrupted == 1  # type: ignore[attr-defined]
    assert s.claim("other", uuid4()) is None


def test_invalid_recovery_preserves_live_state(queue_engine: Engine) -> None:
    s, c, _, _, _ = prepare(queue_engine)
    before = s.queue.get_attempt(c.attempt.attempt_id)
    with pytest.raises(LeaseRejected):
        s.recover(c.attempt.identity, uuid4(), "running")  # type: ignore[arg-type]
    assert s.queue.get_attempt(c.attempt.attempt_id) == before


def test_monotonic_cutoff_does_not_move_with_wall_clock_or_replay(queue_engine: Engine) -> None:
    s, _, r, _, _ = prepare(queue_engine)

    class Clock:
        wall = datetime.now(UTC)
        mono = 10.0

        def utcnow(self) -> datetime:
            return self.wall

        def monotonic(self) -> float:
            return self.mono

    clock = Clock()
    s.clock = clock
    cutoff = s._deadline(r)
    clock.wall -= timedelta(hours=5)
    clock.mono += 30
    assert s._deadline(r) == cutoff


def test_concrete_codex_runner_composition_never_opens_provider(queue_engine: Engine) -> None:
    from orchestrator.providers.codex import CodexAdapter
    from orchestrator.providers.codex_transport import Transport

    s, c, r, e, _ = prepare(queue_engine)

    def forbidden_factory() -> Transport:
        raise AssertionError("no provider process or live probe authorized")

    s.runner = CodexAdapter(transport_factory=forbidden_factory)
    event = dispatch(s, c, r, e)
    assert event.funding and "funding_capability_gap" in event.reasons
    assert event.action == "blocked"


def test_lost_journal_ack_never_resubmits(queue_engine: Engine) -> None:
    from orchestrator.domain.jobs import QueueUnavailable

    s, c, r, e, _ = prepare(queue_engine)
    original = s.journal.record

    def ambiguous(event: Any) -> Any:
        original(event)
        raise QueueUnavailable("commit ACK lost")

    with patch.object(s.journal, "record", side_effect=ambiguous), pytest.raises(QueueUnavailable):
        dispatch(s, c, r, e)
    restarted = build(queue_engine, MockRunner())
    result = dispatch(restarted, c, r, e)
    assert result.action == "blocked" and not result.live_dispatch_enabled
    assert restarted.claim("other", uuid4()) is None
    assert restarted.runner.started == 0  # type: ignore[attr-defined]


def test_slow_control_gate_reserves_time_to_interrupt_owned_runner(queue_engine: Engine) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    handle = prime_running(s, c, r)

    class Clock:
        mono = 100.0
        wall = datetime.now(UTC)

        def utcnow(self) -> datetime:
            return self.wall

        def monotonic(self) -> float:
            return self.mono

    clock = Clock()
    s.clock = clock
    deadline = s._deadline(r)

    def timed_out_control(*args: Any) -> Any:
        # Deterministic overrun of the control cutoff, leaving precisely the
        # shared cleanup allowance. No assertion about PostgreSQL wall latency.
        clock.mono = deadline - 1.5
        raise SchedulerUnavailable("simulated_control_timeout")

    with patch.object(s, "_evaluate", side_effect=timed_out_control):
        result = asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    assert deadline - clock.monotonic() == 1.5
    assert result.action == "stop" and result.process_stopped is True
    assert s.runner.interrupted == 1  # type: ignore[attr-defined]
    assert s.claim("other", uuid4()) is None


def test_lost_control_read_still_stops_only_owned_runner(queue_engine: Engine) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    handle = prime_running(s, c, r)
    with patch.object(s, "_load", side_effect=RuntimeError("disconnected")):
        with pytest.raises(SchedulerUnavailable, match="control_lost"):
            asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    assert s.runner.interrupted == 1  # type: ignore[attr-defined]
    assert s.claim("other", uuid4()) is None


@pytest.mark.parametrize("binding", ["leased", "reconciling", "wrong-reference"])
def test_execution_binding_loss_stops_locally_owned_handle_and_retains_slot(
    queue_engine: Engine, binding: str
) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    handle = prime_running(
        s,
        c,
        r,
        persist=binding != "leased",
        execution_ref="different-execution" if binding == "wrong-reference" else None,
    )
    if binding == "reconciling":
        s.leases.require_reconciliation(c.attempt.identity, "control_restart")
    runner = cast(MockRunner, s.runner)
    cutoff = s._deadline(r)
    with pytest.raises(SchedulerUnavailable, match="execution_binding_lost"):
        asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    assert runner.interrupted == runner.collected == 1
    assert s._deadline(r) == cutoff
    current = s.queue.get_attempt(r.attempt_id)
    assert current and current.state == "reconciling" and current.verification_id is None
    assert s.claim("other", uuid4()) is None


def test_binding_loss_timeout_still_collects_and_requires_reconciliation(
    queue_engine: Engine,
) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    handle = prime_running(s, c, r, execution_ref="different-execution")
    runner = cast(MockRunner, s.runner)

    async def interrupt_timeout(handle: Any) -> None:
        runner.interrupted += 1
        raise TimeoutError("synthetic cancellation timeout")

    async def collection_timeout(handle: Any) -> ExecutionResult:
        runner.collected += 1
        raise TimeoutError("synthetic collection timeout")

    cutoff = s._deadline(r)
    with (
        patch.object(runner, "interrupt", side_effect=interrupt_timeout),
        patch.object(runner, "collect_result", side_effect=collection_timeout),
        pytest.raises(SchedulerUnavailable, match="execution_binding_lost"),
    ):
        asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    assert runner.interrupted == runner.collected == 1
    assert s._deadline(r) == cutoff
    assert s.claim("other", uuid4()) is None
    current = s.queue.get_attempt(r.attempt_id)
    assert current and current.state == "reconciling" and current.verification_id is None


def test_foreign_handle_is_protected_even_when_persisted_binding_is_lost(
    queue_engine: Engine,
) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    handle = prime_running(s, c, r, execution_ref="different-execution")
    foreign = SimpleNamespace(request=r)  # same request, different adapter ownership
    assert handle is not foreign
    with pytest.raises(LeaseRejected, match="foreign_runner_handle"):
        asyncio.run(s.continue_owned(c.attempt.identity, r, foreign, e))
    runner = cast(MockRunner, s.runner)
    assert runner.interrupted == runner.collected == 0
    assert s.queue.get_attempt(r.attempt_id).state == "running"  # type: ignore[union-attr]


def test_old_owned_handle_stop_does_not_mutate_new_reservation(queue_engine: Engine) -> None:
    s, c, r, e, m = prepare(queue_engine)
    handle = prime_running(s, c, r)
    vid = uuid4()
    s.recover(c.attempt.identity, vid, "interrupted", verifier=Verifier(queue_engine, vid))
    s.queue.enqueue(
        spec(
            issue_id="LLM-49",
            batch_id=m.batch_id,
            manifest_hash=m.digest,
            policy_revision=m.policy_revision,
            model=r.model,
            time_budget_seconds=600,
        )
    )
    new = s.claim("new-worker", uuid4())
    assert new
    before = s.queue.get_attempt(new.attempt.attempt_id)
    with pytest.raises(SchedulerUnavailable, match="execution_binding_lost"):
        asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    assert s.queue.get_attempt(new.attempt.attempt_id) == before
    assert cast(MockRunner, s.runner).interrupted == 1
    assert s.claim("other", uuid4()) is None


def test_resume_rejects_repository_mismatch_with_matching_recovery_proof(
    queue_engine: Engine,
) -> None:
    s, c, r, e, _ = prepare(queue_engine)
    handle = prime_running(s, c, r)
    event = asyncio.run(s.continue_owned(c.attempt.identity, r, handle, e))
    vid = uuid4()
    closed = s.recover(
        c.attempt.identity, vid, "interrupted", retry=True, verifier=Verifier(queue_engine, vid)
    )
    new = s.claim("primary-test-worker", uuid4())
    assert new and event.checkpoint and closed.stop_verification
    new_request = r.model_copy(
        update={"attempt_id": new.attempt.attempt_id, "deadline": new.attempt.deadline}
    )
    saved = s.leases.get_checkpoint(r.attempt_id)
    assert saved
    # Isolate the explicit boundary check against an already-constructed provider
    # object: all other checkpoint/proof fields, including the hash, match.
    checkpoint = event.checkpoint.model_copy(update={"repository": "slavch3g/not-orchestrator"})
    digest = hashlib.sha256(checkpoint.model_dump_json().encode()).hexdigest()
    forged_event = event.model_copy(update={"checkpoint": checkpoint})
    matching_checkpoint = saved.model_copy(update={"content_hash": digest})
    matching_previous = closed.model_copy(
        update={
            "stop_verification": closed.stop_verification.model_copy(
                update={"checkpoint_hash": digest}
            )
        }
    )
    with (
        patch.object(s.journal, "checkpoint_event", return_value=forged_event),
        patch.object(s.leases, "get_checkpoint", return_value=matching_checkpoint),
        patch.object(s.queue, "get_attempt", return_value=matching_previous),
    ):
        with pytest.raises(LeaseRejected, match="resume_checkpoint_scope_mismatch"):
            s._resume_checkpoint(new, new_request, r.attempt_id)
    assert cast(MockRunner, s.runner).resumed == 0
