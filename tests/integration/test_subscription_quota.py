import json
import subprocess
import sys
from datetime import datetime, timedelta
from unittest.mock import patch
from uuid import UUID

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, insert, update
from sqlalchemy.exc import IntegrityError

from orchestrator.application.quota import decide_quota
from orchestrator.domain.jobs import JobRecord
from orchestrator.domain.quota import QuotaContext, QuotaState
from orchestrator.domain.runner import QuotaSnapshot
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.quota import PostgresQuotaStore
from orchestrator.persistence.quota_tables import quota_states, subscription_quota_state
from orchestrator.persistence.transactions import database_now
from tests.integration.test_authorization_store import snapshot
from tests.integration.test_job_queue import spec
from tests.unit.test_quota_policy import bounds, telemetry, usage


def now(engine: Engine) -> datetime:
    with engine.connect() as c:
        return database_now(c)


def check(
    store: PostgresQuotaStore, job_id: UUID, sample: QuotaSnapshot | None, at: datetime
) -> QuotaState:
    with patch("orchestrator.persistence.quota.database_now", return_value=at):
        return store.check_job(job_id, sample, bounds(sample) if sample else None)


def job(queue: PostgresJobQueue, at: datetime) -> JobRecord:
    return queue.enqueue(spec(issue_id="LLM-46", expires_at=at + timedelta(days=4)))


def test_subscription_exhaustion_blocks_cross_job_reenqueue_and_process_restart(
    queue_engine: Engine,
) -> None:
    t = now(queue_engine)
    q = PostgresJobQueue(queue_engine)
    s = PostgresQuotaStore(queue_engine)
    a, b = job(q, t), job(q, t)
    low = telemetry(t)
    assert check(s, a.job_id, low, t).decision.action == "dispatch"
    high = usage(telemetry(t + timedelta(seconds=1)), primary=99)
    paused = check(s, a.job_id, high, high.observed_at)
    assert paused.decision.resume_after
    before = snapshot(queue_engine)
    assert check(s, b.job_id, low, t + timedelta(seconds=2)).decision.action == "pause"
    new = job(q, t)
    assert check(s, new.job_id, low, t + timedelta(seconds=3)).decision.action == "pause"
    restarted = PostgresQuotaStore(queue_engine)
    shared = restarted.get_subscription_state()
    assert shared.decision
    assert shared.decision.observed_at == high.observed_at
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import json,sys
from datetime import datetime
from unittest.mock import patch
from uuid import UUID
from orchestrator.domain.runner import QuotaSnapshot
from orchestrator.domain.quota import WindowConsumption
from orchestrator.persistence.quota import PostgresQuotaStore
from orchestrator.persistence.database import create_database_engine
from orchestrator.settings import DatabaseSettings
from tests.db_safety import require_test_database
s=DatabaseSettings()
require_test_database(s.database_url.get_secret_value())
e=create_database_engine(s)
try:
 store=PostgresQuotaStore(e)
 data=QuotaSnapshot.model_validate_json(sys.argv[2])
 estimates=tuple(WindowConsumption.model_validate(x) for x in json.loads(sys.argv[3]))
 at=datetime.fromisoformat(sys.argv[4])
 with patch('orchestrator.persistence.quota.database_now', return_value=at):
  assert store.check_job(UUID(sys.argv[1]),data,estimates).decision.action=='pause'
finally: e.dispose()
""",
            str(b.job_id),
            low.model_dump_json(),
            json.dumps([x.model_dump() for x in bounds(low)]),
            (t + timedelta(seconds=4)).isoformat(),
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    # Assessments never change existing queue/attempt/slot records.
    current = snapshot(queue_engine)
    assert current[1:] == before[1:]
    later = paused.decision.resume_after + timedelta(seconds=1)
    fresh = telemetry(later)
    assert check(restarted, b.job_id, fresh, later).decision.action == "dispatch"
    assert check(restarted, new.job_id, low, later).decision.action == "pause"


@pytest.mark.parametrize("restriction", ["ordinary_usage_allowed", "complete", "restriction"])
def test_global_restriction_refresh_barrier_cannot_be_cleared_by_other_jobs(
    queue_engine: Engine, restriction: str
) -> None:
    t = now(queue_engine)
    q = PostgresJobQueue(queue_engine)
    s = PostgresQuotaStore(queue_engine)
    a, b = job(q, t), job(q, t)
    low = telemetry(t)
    assert check(s, a.job_id, low, t).decision.action == "dispatch"
    with queue_engine.begin() as c:
        from orchestrator.persistence.queue_tables import jobs

        c.execute(update(jobs).where(jobs.c.job_id == a.job_id).values(state="failed"))
    value = "restricted" if restriction == "restriction" else False
    bad = telemetry(t + timedelta(seconds=1)).model_copy(update={restriction: value})
    # Terminal job-specific defer must not clear subscription-wide restriction.
    assert check(s, a.job_id, bad, bad.observed_at).decision.action == "defer"
    assert check(s, b.job_id, low, t + timedelta(seconds=2)).decision.action == "pause"
    assert check(s, job(q, t).job_id, low, t + timedelta(seconds=3)).decision.action == "pause"
    fresh = telemetry(t + timedelta(seconds=4))
    assert check(s, b.job_id, fresh, fresh.observed_at).decision.action == "dispatch"


def test_equal_timestamp_conflict_fails_closed_and_keeps_exhaustion_barrier(
    queue_engine: Engine,
) -> None:
    t = now(queue_engine)
    q = PostgresJobQueue(queue_engine)
    s = PostgresQuotaStore(queue_engine)
    a, b = job(q, t), job(q, t)
    low = telemetry(t)
    assert check(s, a.job_id, low, t).decision.action == "dispatch"
    # Reordering the same observation is not a contradiction.
    reordered = low.model_copy(update={"windows": tuple(reversed(low.windows))})
    assert check(s, b.job_id, reordered, t).decision.action == "dispatch"
    high = usage(low, primary=99)
    assert check(s, a.job_id, high, t).decision.action == "pause"
    shared = s.get_subscription_state()
    assert shared.decision
    assert shared.decision.reason == "telemetry_conflict" and shared.decision.resume_after
    assert check(s, b.job_id, low, t).decision.action == "pause"
    fresh = telemetry(t + timedelta(seconds=1))
    assert check(s, b.job_id, fresh, fresh.observed_at).decision.action == "pause"


def test_new_exhausted_window_extends_shared_reset_while_already_paused(
    queue_engine: Engine,
) -> None:
    t = now(queue_engine)
    q = PostgresJobQueue(queue_engine)
    s = PostgresQuotaStore(queue_engine)
    a, b = job(q, t), job(q, t)
    rolling = usage(telemetry(t), primary=99)
    first = check(s, a.job_id, rolling, t)
    weekly = usage(telemetry(t + timedelta(seconds=1)), weekly=99)
    second = check(s, b.job_id, weekly, weekly.observed_at)
    assert second.decision.resume_after and first.decision.resume_after
    assert second.decision.resume_after > first.decision.resume_after
    fresh = telemetry(first.decision.resume_after + timedelta(seconds=1))
    assert check(s, job(q, t).job_id, fresh, fresh.observed_at).decision.action == "pause"


@pytest.mark.parametrize("late", [False, True])
def test_exact_telemetry_expiry_never_persists_or_returns_dispatch(
    queue_engine: Engine, late: bool
) -> None:
    t = now(queue_engine)
    q = PostgresJobQueue(queue_engine)
    s = PostgresQuotaStore(queue_engine)
    a = job(q, t)
    data = telemetry(t)
    boundary = t + timedelta(seconds=30)
    with patch(
        "orchestrator.persistence.quota.database_now",
        side_effect=[t if late else boundary, boundary],
    ):
        state = s.check_job(a.job_id, data, bounds(data))
    assert state.decision.action == "pause" and state.decision.reason == "telemetry_stale"
    saved = s.get_state(a.job_id)
    shared = s.get_subscription_state()
    assert saved == state and shared.decision and shared.decision.action == "pause"
    assert state.decision.valid_until is None


def test_positive_validity_and_database_constraints_at_last_microsecond(
    queue_engine: Engine,
) -> None:
    t = now(queue_engine)
    q = PostgresJobQueue(queue_engine)
    s = PostgresQuotaStore(queue_engine)
    a = job(q, t)
    data = telemetry(t)
    checked = t + timedelta(seconds=30, microseconds=-1)
    state = check(s, a.job_id, data, checked)
    assert state.decision.valid_until
    assert state.decision.action == "dispatch" and state.decision.valid_until > checked
    shared = s.get_subscription_state()
    assert shared.decision and shared.decision.valid_until
    assert shared.decision.valid_until > checked
    for table, version, decision in [
        (quota_states, state.version, state.decision),
        (subscription_quota_state, shared.version, shared.decision),
    ]:
        raw = decision.model_dump(mode="json")
        raw["valid_until"] = raw["evaluated_at"]
        with pytest.raises(IntegrityError, match="positive_dispatch"):
            with queue_engine.begin() as c:
                c.execute(update(table).values(version=version + 1, decision=raw))


@pytest.mark.parametrize("legacy", ["exhaustion", "zero_validity"])
def test_upgrade_preserves_legacy_barriers_and_quarantines_zero_validity(
    queue_engine: Engine, legacy: str
) -> None:
    config = Config("alembic.ini")
    command.downgrade(config, "0006")
    t = now(queue_engine)
    q = PostgresJobQueue(queue_engine)
    a = job(q, t)
    sample = usage(telemetry(t), primary=99 if legacy == "exhaustion" else 10)
    decision = decide_quota(
        QuotaContext(
            operation="dispatch",
            reservation="free",
            available_at=a.available_at,
            deadline=a.expires_at,
        ),
        sample,
        bounds(sample),
        t,
    )
    raw = decision.model_dump(mode="json")
    if legacy == "zero_validity":
        raw["valid_until"] = raw["evaluated_at"]
    try:
        with queue_engine.begin() as c:
            c.execute(insert(quota_states).values(job_id=a.job_id, version=1, decision=raw))
    finally:
        command.upgrade(config, "head")
    s = PostgresQuotaStore(queue_engine)
    shared = s.get_subscription_state()
    assert shared.decision and shared.decision.action == "pause"
    b = job(q, t)
    fresh = telemetry(now(queue_engine))
    result = check(s, b.job_id, fresh, fresh.observed_at)
    if legacy == "exhaustion":
        assert (
            result.decision.action == "pause"
            and result.decision.resume_after == decision.resume_after
        )
    else:
        stored = s.get_state(a.job_id)
        assert stored and stored.decision.action == "pause" and stored.decision.valid_until is None
