"""Persisted eligibility uses authority time; worker allowance uses monotonic time."""

from datetime import timedelta
from pathlib import Path

import pytest

from orchestrator.domain.handoffs import HandoffRejected
from tests.unit.test_worktree_handoffs import Clock, Harness


@pytest.mark.parametrize("host_skew_seconds", [-3600, 3600])
def test_host_skew_cannot_deny_current_authority_or_extend_original_allowance(
    tmp_path: Path, host_skew_seconds: int
) -> None:
    h = Harness(tmp_path)
    context = h.context()
    database = Clock()
    h.authority.clock = database
    h.clock.wall += timedelta(seconds=host_skew_seconds)
    worktree = h.service.prepare(context)
    request = h.service.execution_request(context, worktree)
    cutoff = request.monotonic_deadline
    assert cutoff is not None
    h.clock.wall -= timedelta(days=1)
    h.clock.mono += 10
    assert h.service.execution_request(context, worktree).monotonic_deadline == cutoff
    h.clock.mono = cutoff
    with pytest.raises(HandoffRejected, match="allowance_exhausted"):
        h.service.execution_request(context, worktree)


@pytest.mark.parametrize("host_skew_seconds", [-3600, 3600])
def test_exact_database_deadline_remains_exclusive(tmp_path: Path, host_skew_seconds: int) -> None:
    h = Harness(tmp_path)
    context = h.context()
    database = Clock()
    h.authority.clock = database
    h.clock.wall += timedelta(seconds=host_skew_seconds)
    worktree = h.service.prepare(context)
    database.wall = context.attempt.deadline - timedelta(microseconds=1)
    assert h.service.execution_request(context, worktree).monotonic_deadline is not None
    database.wall = context.attempt.deadline
    with pytest.raises(HandoffRejected, match="current_authority_or_original_deadline_lost"):
        h.service.execution_request(context, worktree)
