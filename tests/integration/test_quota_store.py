import subprocess
import sys
from datetime import timedelta
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Connection, Engine, event
from sqlalchemy.exc import DBAPIError, OperationalError

from orchestrator.domain.jobs import CheckpointSpec, JobRecord
from orchestrator.domain.quota import QuotaRejected, QuotaUnavailable
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.leases import PostgresLeaseStore
from orchestrator.persistence.quota import PostgresQuotaStore
from orchestrator.persistence.transactions import database_now
from tests.integration.test_authorization_store import observed_now, snapshot
from tests.integration.test_job_queue import spec
from tests.integration.test_leases import Verifier
from tests.unit.test_quota_policy import bounds, telemetry, usage


def queued(
    engine: Engine, **changes: Any
) -> tuple[PostgresJobQueue, PostgresQuotaStore, JobRecord]:
    q = PostgresJobQueue(engine)
    job = q.enqueue(spec(issue_id="LLM-46", max_attempts=2, **changes))
    return q, PostgresQuotaStore(engine), job


def test_paused_state_survives_separate_process_and_never_claims(queue_engine: Engine) -> None:
    q, s, job = queued(queue_engine)
    data = usage(telemetry(observed_now(queue_engine)), primary=99)
    before = snapshot(queue_engine)
    state = s.check_job(job.job_id, data, bounds(data))
    assert state.decision.action == "pause" and state.decision.resume_after
    assert snapshot(queue_engine) == before
    queue_engine.dispose()
    assert PostgresQuotaStore(queue_engine).get_state(job.job_id) == state
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from uuid import UUID
from orchestrator.persistence.quota import PostgresQuotaStore
from orchestrator.persistence.database import create_database_engine
from orchestrator.settings import DatabaseSettings
from tests.db_safety import require_test_database
s=DatabaseSettings(); require_test_database(s.database_url.get_secret_value())
e=create_database_engine(s)
try:
 state=PostgresQuotaStore(e).get_state(UUID(sys.argv[1]))
 assert state and state.decision.action=='pause' and state.decision.resume_after
finally: e.dispose()
""",
            str(job.job_id),
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert snapshot(queue_engine) == before


def test_reset_requires_fresh_data_then_eligibility_without_claim(queue_engine: Engine) -> None:
    now = observed_now(queue_engine)
    q, s, job = queued(queue_engine, expires_at=now + timedelta(days=4))
    data = usage(telemetry(now), primary=99)
    state = s.check_job(job.job_id, data, bounds(data))
    assert state.decision.resume_after
    later = state.decision.resume_after + timedelta(seconds=1)
    with patch("orchestrator.persistence.quota.database_now", return_value=later):
        assert s.check_job(job.job_id, None, None).decision.action == "pause"
    with patch(
        "orchestrator.persistence.quota.database_now", return_value=later + timedelta(seconds=1)
    ):
        fresh = telemetry(later + timedelta(seconds=1))
        resumed = s.check_job(job.job_id, fresh, bounds(fresh))
    assert resumed.decision.action == "dispatch"
    persisted = q.get_job(job.job_id)
    assert persisted and persisted.state == "queued"  # no dispatch/claim side effect


def test_stop_latch_survives_restart_and_job_only_checks_until_verified_reconcile(
    queue_engine: Engine,
) -> None:
    q, s, job = queued(queue_engine)
    claim = q.claim("worker", uuid4())
    assert claim
    leases = PostgresLeaseStore(queue_engine)
    leases.start(claim.attempt.identity, "synthetic-process")
    before = snapshot(queue_engine)
    stopped = s.check_job(job.job_id, None, None, identity=claim.attempt.identity)
    assert stopped.decision.action == "stop" and stopped.decision.reconciliation_required
    assert snapshot(queue_engine) == before
    s = PostgresQuotaStore(queue_engine)
    for identity in (None, claim.attempt.identity, None):
        with queue_engine.connect() as c:
            good = telemetry(database_now(c))
        state = s.check_job(job.job_id, good, bounds(good), identity=identity)
        assert (
            state.decision.action == "stop" and state.decision.reason == "reconciliation_required"
        )
        assert state.attempt_id == claim.attempt.attempt_id
        assert q.claim("competitor", uuid4()) is None
    # Quota success cannot prove stop. Existing exact-attempt verifier must release.
    leases.checkpoint(
        claim.attempt.identity,
        CheckpointSpec(
            checkpoint_id=uuid4(), artifact_ref="checkpoint.json", content_hash="a" * 64
        ),
    )
    leases.require_reconciliation(claim.attempt.identity, "control_restart")
    vid = uuid4()
    leases.reconcile(
        claim.attempt.identity, vid, "failed", retry=True, verifier=Verifier(queue_engine, vid)
    )
    retry = q.claim("worker", uuid4())
    assert retry and retry.attempt.attempt_number == 2
    with queue_engine.connect() as c:
        fresh = telemetry(database_now(c))
    assert (
        s.check_job(
            job.job_id, fresh, bounds(fresh), identity=retry.attempt.identity
        ).decision.action
        == "dispatch"
    )
    assert q.claim("competitor", uuid4()) is None


def test_other_job_cannot_dispatch_while_reservation_held(queue_engine: Engine) -> None:
    q, s, first = queued(queue_engine)
    claim = q.claim("worker", uuid4())
    assert claim
    second = q.enqueue(spec(issue_id="LLM-46"))
    data = telemetry(observed_now(queue_engine))
    before = snapshot(queue_engine)
    assert s.check_job(second.job_id, data, bounds(data)).decision.action == "defer"
    assert snapshot(queue_engine) == before


def test_stale_owner_cannot_overwrite_pause_state(queue_engine: Engine) -> None:
    q, s, job = queued(queue_engine)
    claim = q.claim("worker", uuid4())
    assert claim
    saved = s.check_job(job.job_id, None, None, identity=claim.attempt.identity)
    with pytest.raises(QuotaRejected, match="stale_owner"):
        s.check_job(
            job.job_id,
            None,
            None,
            identity=claim.attempt.identity.model_copy(update={"fencing_token": 999}),
        )
    assert s.get_state(job.job_id) == saved


def test_db_disconnect_and_ambiguous_commit_fail_closed(queue_engine: Engine) -> None:
    q, s, job = queued(queue_engine)
    before = snapshot(queue_engine)

    def fail(
        conn: Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        raise OperationalError("synthetic", None, Exception("disconnected"))

    event.listen(queue_engine, "before_cursor_execute", fail)
    try:
        with pytest.raises(QuotaUnavailable):
            s.check_job(job.job_id, None, None)
    finally:
        event.remove(queue_engine, "before_cursor_execute", fail)

    def ack(conn: Connection) -> None:
        raise OperationalError("synthetic", None, Exception("commit ack unknown"))

    event.listen(queue_engine, "commit", ack)
    try:
        with pytest.raises(QuotaUnavailable):
            s.check_job(job.job_id, None, None)
    finally:
        event.remove(queue_engine, "commit", ack)
    assert snapshot(queue_engine) == before and s.get_state(job.job_id) is None


def test_late_db_write_cannot_return_expired_dispatch(queue_engine: Engine) -> None:
    q, s, job = queued(queue_engine)
    data = telemetry(observed_now(queue_engine))
    with patch(
        "orchestrator.persistence.quota.database_now",
        side_effect=[data.observed_at, data.observed_at + timedelta(seconds=31)],
    ):
        result = s.check_job(job.job_id, data, bounds(data))
    assert result.decision.action == "pause" and result.decision.reason == "telemetry_stale"
    assert s.get_state(job.job_id) == result


def test_downgrade_refuses_persistent_pause_loss(queue_engine: Engine) -> None:
    q, s, job = queued(queue_engine)
    state = s.check_job(job.job_id, None, None)
    with pytest.raises(DBAPIError, match="empty pause history"):
        command.downgrade(Config("alembic.ini"), "0005")
    assert s.get_state(job.job_id) == state


def test_runtime_dml_cannot_erase_or_clear_unresolved_stop(queue_engine: Engine) -> None:
    from sqlalchemy import delete, text, update

    from orchestrator.persistence.quota_tables import quota_states

    q, s, job = queued(queue_engine)
    claim = q.claim("worker", uuid4())
    assert claim
    saved = s.check_job(job.job_id, None, None, identity=claim.attempt.identity)
    cleared = saved.decision.model_dump(mode="json")
    cleared.update(action="dispatch", reason="eligible", reconciliation_required=False)
    for statement, reason in (
        (delete(quota_states), "cannot be erased"),
        (text("TRUNCATE TABLE orchestration.quota_states"), "cannot be erased"),
        (
            update(quota_states).values(version=saved.version + 1, decision=cleared),
            "exact-attempt reconciliation",
        ),
        (
            update(quota_states).values(
                version=saved.version + 1, attempt_id=None, fencing_token=None
            ),
            "exact-attempt reconciliation",
        ),
    ):
        with pytest.raises(DBAPIError, match=reason):
            with queue_engine.begin() as c:
                c.execute(statement)
    assert s.get_state(job.job_id) == saved
    assert q.claim("competitor", uuid4()) is None
