"""Real PostgreSQL expiry remains independent of the worker's wall clock."""

import time
from datetime import datetime, timedelta

import pytest
from sqlalchemy import Engine

from orchestrator.domain.authorization import AuthorizationDenied
from tests.integration.test_authorization_store import observed_now, setup
from tests.integration.test_scheduler import dispatch, prepare


@pytest.mark.parametrize("skew_seconds", [-3600, 3600])
def test_scheduler_uses_database_authority_with_skewed_worker_clock(
    queue_engine: Engine, skew_seconds: int
) -> None:
    scheduler, claim, request, evidence, _ = prepare(queue_engine)
    host = observed_now(queue_engine) + timedelta(seconds=skew_seconds)

    class WorkerClock:
        def utcnow(self) -> datetime:
            return host

        def monotonic(self) -> float:
            return time.monotonic()

    scheduler.clock = WorkerClock()
    result = dispatch(scheduler, claim, request, evidence)
    assert not any(reason.startswith("authorization_") for reason in result.reasons)
    assert "funding_capability_gap" in result.reasons
    assert not result.live_dispatch_enabled


@pytest.mark.parametrize("skew_seconds", [-3600, 3600])
def test_database_exact_lease_expiry_is_exclusive(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, skew_seconds: int
) -> None:
    authority, _, claim = setup(queue_engine)
    boundary = claim.attempt.lease_expires_at
    # A skewed worker timestamp cannot replace this authoritative database reading.
    host = observed_now(queue_engine) + timedelta(seconds=skew_seconds)
    assert host != boundary
    monkeypatch.setattr(
        "orchestrator.persistence.authorization.database_now",
        lambda connection: boundary - timedelta(microseconds=1),
    )
    assert authority.check_attempt(claim.attempt.identity).valid_until == boundary
    monkeypatch.setattr(
        "orchestrator.persistence.authorization.database_now", lambda connection: boundary
    )
    with pytest.raises(AuthorizationDenied, match="attempt_expired"):
        authority.check_attempt(claim.attempt.identity)
