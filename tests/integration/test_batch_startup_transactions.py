"""Batch startup ownership across real PostgreSQL waits and lost commit responses."""

import asyncio
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, event, func, select, text

from orchestrator.application.lifecycle import CorrectionLifecycle
from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.jobs import LeaseRejected, QueueUnavailable
from orchestrator.domain.lifecycle import LifecycleRejected
from orchestrator.domain.scheduler import BoundaryEvidence, SchedulerUnavailable
from orchestrator.integrations.git_batch import GitBatchStartup
from orchestrator.persistence.batch_tables import batch_attempts
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.lifecycle_tables import preparation_events
from orchestrator.persistence.queue_tables import execution_slot
from tests.integration.test_batch_store import (
    install_synthetic_startup,
)
from tests.integration.test_batch_store import (
    prepared_git as prepared_git,
)
from tests.integration.test_batch_store import (
    selected_git as selected_git,
)
from tests.integration.test_leases import Verifier
from tests.unit.test_worktree_handoffs import git


@pytest.mark.parametrize("stage", ["reservation", "consumption", "registration"])
@pytest.mark.parametrize("owner_exits", [False, True])
def test_batch_startup_guard_survives_or_rolls_back_database_wait(
    request: pytest.FixtureRequest,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    owner_exits: bool,
) -> None:
    env, coordinator, context, runner = request.getfixturevalue("prepared_git")
    lifecycle = coordinator.lifecycle
    scheduler = lifecycle.scheduler
    attempt = context.attempt.attempt_id
    ref, base = f"refs/heads/{env.run.branch}", env.run.head_sha
    git(tmp_path, "commit", "--allow-empty", "-m", "competing writer")
    moved = git(tmp_path, "rev-parse", "HEAD")

    monitor, interrupt = AsyncMock(), AsyncMock()
    if stage == "registration":
        monitor = install_synthetic_startup(scheduler, runner, monkeypatch)
        monkeypatch.setattr(runner, "interrupt", interrupt)

    owners = []
    guard_startup = coordinator.branches.guard_startup

    def observe(*args: Any, **kwargs: Any) -> Any:
        owner = guard_startup(*args, **kwargs)
        owners.append(owner)
        return owner

    def dispatch() -> Any:
        return asyncio.run(coordinator.dispatch(env.id, attempt, BoundaryEvidence()))

    monkeypatch.setattr(coordinator.branches, "guard_startup", observe)
    table, mode, operation = {
        "reservation": ("supervisor_batch_attempts", "SHARE", "INSERT"),
        "consumption": ("issue_lifecycles", "EXCLUSIVE", "SELECT"),
        "registration": ("issue_lifecycles", "SHARE", "INSERT"),
    }[stage]
    with ThreadPoolExecutor(max_workers=1) as pool, env.engine.connect() as control:
        control.execute(text(f"LOCK TABLE orchestration.{table} IN {mode} MODE"))
        pending = pool.submit(dispatch)
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not pending.done():
                control.execute(text("SELECT pg_stat_clear_snapshot()"))
                query = control.scalar(
                    text(
                        "SELECT query FROM pg_stat_activity WHERE datname=current_database() "
                        "AND pg_backend_pid()=ANY(pg_blocking_pids(pid)) AND wait_event_type='Lock'"
                    )
                )
                if query:
                    break
                time.sleep(0.005)
            else:
                pytest.fail("the expected PostgreSQL lock wait was not observed")
            assert query.startswith(operation) and table in query
            (owner,) = owners
            owner.require_live()
            writer = subprocess.run(
                [
                    "git",
                    "-C",
                    str(tmp_path),
                    "-c",
                    "core.filesRefLockTimeout=0",
                    "update-ref",
                    ref,
                    moved,
                    base,
                ],
                timeout=2,
                capture_output=True,
            )
            assert writer.returncode != 0 and b"cannot lock ref" in writer.stderr
            if owner_exits:
                child = owner._process
                assert child is not None and child.args[-2:] == ["update-ref", "--stdin"]
                child.terminate()
                child.wait(timeout=2)
                git(tmp_path, "update-ref", ref, moved, base)
                assert not pending.done()
        finally:
            control.rollback()
        if owner_exits:
            with pytest.raises((BatchRejected, LifecycleRejected), match="guard_not_live"):
                pending.result(timeout=12)
        else:
            result = pending.result(timeout=12)
            if stage != "registration":
                assert result.action == "blocked" and "funding_capability_gap" in result.reasons

    with coordinator.branches.guard_head(env.run.branch, moved if owner_exits else base):
        pass
    with env.engine.connect() as connection:
        phases = set(
            connection.scalars(
                select(preparation_events.c.phase).where(preparation_events.c.attempt_id == attempt)
            )
        )
        holds = connection.scalar(
            select(func.count())
            .select_from(batch_attempts)
            .where(batch_attempts.c.attempt_id == attempt)
        )
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) == attempt
    run = env.store.get(env.id)
    if stage == "reservation" and owner_exits:
        assert holds == run.reserved_seconds == 0
    else:
        assert holds == 1 and run.reserved_seconds == context.attempt.time_budget_seconds
    if stage != "registration":
        assert not runner.handles
        assert ("dispatching" in phases) is not owner_exits
        assert lifecycle.store.find(env.id, context.task.issue_id) is None
    elif owner_exits:
        assert list(runner.handles) == [attempt]
        assert "registered" not in phases and "reconciling" in phases
        assert lifecycle.store.find(env.id, context.task.issue_id) is None
        interrupt.assert_awaited_once()
        monitor.assert_not_awaited()
    else:
        assert list(runner.handles) == [attempt]
        assert lifecycle.store.get_preparation(attempt).phase == "registered"
        monitor.assert_awaited_once()


@pytest.mark.parametrize(
    "stage", ["reservation", "reservation_confirmation", "consumption", "registration"]
)
def test_batch_startup_recovers_after_committed_write_loses_acknowledgment(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    env, coordinator, context, runner = request.getfixturevalue("prepared_git")
    lifecycle = coordinator.lifecycle
    scheduler = lifecycle.scheduler
    attempt = context.attempt.attempt_id
    monitor = install_synthetic_startup(scheduler, runner, monkeypatch)
    interrupt = AsyncMock()
    monkeypatch.setattr(runner, "interrupt", interrupt)
    store, operation = {
        "reservation": (coordinator.store, "reserve"),
        "reservation_confirmation": (GitBatchStartup, "_confirm_reservation"),
        "consumption": (lifecycle.store, "consume_preparation"),
        "registration": (lifecycle.store, "save"),
    }[stage]
    original = getattr(store, operation)

    def lose_acknowledgment(*args: Any, **kwargs: Any) -> None:
        if stage == "reservation_confirmation":
            owner = args[0]
            child = owner._process
            assert child is not None
            child.terminate()
            child.wait(timeout=2)
            original(*args, **kwargs)
            return
        original(*args, **kwargs)
        raise QueueUnavailable("database_outcome_unknown_reconcile_required")

    with monkeypatch.context() as patch:
        patch.setattr(store, operation, lose_acknowledgment)
        with pytest.raises(QueueUnavailable, match="reconcile_required"):
            asyncio.run(coordinator.dispatch(env.id, attempt, BoundaryEvidence()))
    assert lifecycle.store.get_preparation(attempt).phase == "reconciling"
    lease = scheduler.queue.get_attempt(attempt)
    assert lease is not None and lease.state == "reconciling"
    assert list(runner.handles) == ([attempt] if stage == "registration" else [])
    assert interrupt.await_count == int(stage == "registration")
    monitor.assert_not_awaited()
    with coordinator.branches.guard_head(env.run.branch, env.run.head_sha):
        pass
    run = env.store.get(env.id)
    if run.state == "DEFERRED":
        env.store.resume(env.id, run.version, run.head_sha)
    coordinator.lifecycle = restarted = CorrectionLifecycle(
        PostgresLifecycleStore(env.engine),
        lifecycle.handoffs,
        scheduler,
        lifecycle.ci,
        lifecycle.required_checks,
    )
    with pytest.raises(LifecycleRejected, match="active_fenced_authorized_runner_required"):
        asyncio.run(coordinator.dispatch(env.id, attempt, BoundaryEvidence()))
    with env.engine.connect() as connection:
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) == attempt
    verification = uuid4()
    with pytest.raises(LeaseRejected):
        restarted.recover_preparation(attempt, verification)
    recovered = restarted.recover_preparation(
        attempt, verification, Verifier(env.engine, verification)
    )
    assert recovered.phase == "resolved"
    with env.engine.connect() as connection:
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) is None
    assert env.store.get(env.id).reserved_seconds == context.attempt.time_budget_seconds
    monitor.assert_not_awaited()


@pytest.mark.parametrize("termination", ["cancelled", "timeout"])
@pytest.mark.parametrize("commit_in_flight", [False, True])
def test_terminated_registration_never_enters_monitoring(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    termination: str,
    commit_in_flight: bool,
) -> None:
    env, coordinator, context, runner = request.getfixturevalue("prepared_git")
    lifecycle = coordinator.lifecycle
    scheduler = lifecycle.scheduler
    attempt = context.attempt.attempt_id
    monitor = install_synthetic_startup(scheduler, runner, monkeypatch)
    if termination == "timeout":
        monkeypatch.setattr(scheduler, "_deadline", lambda _: time.monotonic() + 3.0)
    phase = lifecycle.store._phase
    cancel = GitBatchStartup.cancel_startup
    registration_waiting, cancelled = Event(), Event()

    def observe_cancel(startup: GitBatchStartup) -> None:
        cancel(startup)
        cancelled.set()

    def block_phase(connection: Connection, attempt_id: UUID, value: str) -> None:
        phase(connection, attempt_id, value)
        if value != "registered":
            return

        def wait_for_cancellation(_: Connection) -> None:
            registration_waiting.set()
            assert cancelled.wait(timeout=6)

        if commit_in_flight:
            # Last client-side check has run. The database may commit while
            # the caller receives cancellation or a deadline error.
            event.listen(connection, "commit", wait_for_cancellation, once=True)
        else:
            wait_for_cancellation(connection)

    monkeypatch.setattr(GitBatchStartup, "cancel_startup", observe_cancel)
    monkeypatch.setattr(lifecycle.store, "_phase", block_phase)

    async def dispatch() -> None:
        pending = asyncio.create_task(coordinator.dispatch(env.id, attempt, BoundaryEvidence()))
        if termination == "cancelled":
            assert await asyncio.to_thread(registration_waiting.wait, 6)
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
        else:
            with pytest.raises(SchedulerUnavailable, match="control_deadline_unknown"):
                await pending
            assert registration_waiting.is_set()

    asyncio.run(dispatch())
    with env.engine.connect() as connection:
        phases = set(
            connection.scalars(
                select(preparation_events.c.phase).where(preparation_events.c.attempt_id == attempt)
            )
        )
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) == attempt
    assert ("registered" in phases) is commit_in_flight
    assert lifecycle.store.get_preparation(attempt).phase == "reconciling"
    assert env.store.get(env.id).reserved_seconds == context.attempt.time_budget_seconds
    assert list(runner.handles) == [attempt]
    monitor.assert_not_awaited()
    with coordinator.branches.guard_head(env.run.branch, env.run.head_sha):
        pass
