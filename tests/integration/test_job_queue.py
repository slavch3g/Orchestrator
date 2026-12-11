import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import Connection, Engine, delete, event, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError, NoResultFound

from orchestrator.application.job_queue import JobQueue
from orchestrator.domain.jobs import IdempotencyConflict, JobClaim, JobSpec
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs


def spec(**changes: Any) -> JobSpec:
    now = datetime.now(UTC)
    values: dict[str, Any] = dict(
        idempotency_key=str(uuid4()),
        issue_id="LLM-43",
        batch_id=uuid4(),
        manifest_revision=1,
        manifest_hash="a" * 64,
        scope_hash="b" * 64,
        policy_revision="playbook-2",
        base_sha="c" * 40,
        role="DEV",
        model="synthetic-test-model",
        reasoning="xhigh",
        available_at=now - timedelta(seconds=1),
        expires_at=now + timedelta(minutes=10),
        time_budget_seconds=1800,
    )
    values.update(changes)
    return JobSpec(**values)


def test_persistence_reconnect_and_claim_replay(queue_engine: Engine) -> None:
    queue: JobQueue = PostgresJobQueue(queue_engine)
    expected = spec()
    job = queue.enqueue(expected)
    attempt_id = uuid4()
    claimed = queue.claim("worker-a", attempt_id)
    assert claimed and claimed.job.job_id == job.job_id
    assert claimed.job.state == "leased"
    assert claimed.attempt.deadline == expected.expires_at  # expiry bounds 1800s budget
    queue_engine.dispose()  # No process-local reservation survives this reconnection.
    restarted: JobQueue = PostgresJobQueue(queue_engine)
    assert restarted.get_job(job.job_id) == claimed.job
    assert restarted.get_attempt(attempt_id) == claimed.attempt
    assert restarted.claim("worker-a", attempt_id) == claimed
    assert restarted.claim("worker-b", uuid4()) is None
    # A new Python process has no access to the first repository/engine objects.
    process = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from uuid import UUID, uuid4
from orchestrator.persistence.database import create_database_engine
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.settings import DatabaseSettings
from tests.db_safety import require_test_database
settings = DatabaseSettings()
require_test_database(settings.database_url.get_secret_value())
engine = create_database_engine(settings)
try:
    queue = PostgresJobQueue(engine)
    job = queue.get_job(UUID(sys.argv[1]))
    attempt = queue.get_attempt(UUID(sys.argv[2]))
    assert job and job.state == 'leased'
    assert attempt and attempt.job_id == job.job_id
    assert queue.claim('restarted-process', uuid4()) is None
finally:
    engine.dispose()
""",
            str(job.job_id),
            str(attempt_id),
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert process.returncode == 0, "fresh process did not recover the durable reservation"
    assert restarted.enqueue(expected) == claimed.job
    with pytest.raises(IdempotencyConflict, match="attempt_id_conflict"):
        restarted.claim("different-worker", attempt_id)


def test_duplicate_enqueue_concurrently_and_conflicting_reuse(queue_engine: Engine) -> None:
    expected = spec()
    barrier = Barrier(6)

    def enqueue(_: int) -> Any:
        barrier.wait(timeout=5)
        return PostgresJobQueue(queue_engine).enqueue(expected)

    with ThreadPoolExecutor(max_workers=6) as pool:
        records = list(pool.map(enqueue, range(6)))
    assert len({record.job_id for record in records}) == 1
    queue = PostgresJobQueue(queue_engine)
    with pytest.raises(IdempotencyConflict, match="enqueue_key_conflict"):
        queue.enqueue(expected.model_copy(update={"model": "different"}))
    with queue_engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(jobs)) == 1


def test_competing_claimers_reserve_only_one_across_all_roles(queue_engine: Engine) -> None:
    queue = PostgresJobQueue(queue_engine)
    for role in ("DEV", "REV", "SUP"):
        queue.enqueue(spec(role=role))
    barrier = Barrier(8)

    def claim(index: int) -> JobClaim | None:
        barrier.wait(timeout=5)
        return PostgresJobQueue(queue_engine).claim(f"worker-{index}", uuid4())

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(claim, range(8)))
    assert sum(result is not None for result in results) == 1
    with queue_engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(attempts)) == 1
        assert (
            connection.scalar(
                select(func.count()).select_from(jobs).where(jobs.c.state == "leased")
            )
            == 1
        )
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) is not None


def test_expiry_availability_and_attempt_budget(queue_engine: Engine) -> None:
    queue = PostgresJobQueue(queue_engine)
    now = datetime.now(UTC)
    expired = queue.enqueue(
        spec(available_at=now - timedelta(hours=2), expires_at=now - timedelta(hours=1))
    )
    future = queue.enqueue(
        spec(available_at=now + timedelta(hours=1), expires_at=now + timedelta(hours=2))
    )
    assert queue.claim("worker-a", uuid4()) is None
    expired_record = queue.get_job(expired.job_id)
    assert expired_record and expired_record.state == "expired"
    future_record = queue.get_job(future.job_id)
    assert future_record and future_record.state == "queued"
    eligible = queue.enqueue(spec(time_budget_seconds=30))
    claimed = queue.claim("worker-a", uuid4())
    assert claimed and claimed.job.job_id == eligible.job_id
    assert claimed.attempt.deadline - claimed.attempt.claimed_at == timedelta(seconds=30)


def test_failed_claim_rolls_back_job_attempt_and_slot(queue_engine: Engine) -> None:
    queue = PostgresJobQueue(queue_engine)
    job = queue.enqueue(spec())
    attempt_id = uuid4()

    def fail_slot_write(
        conn: Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if statement.startswith("UPDATE orchestration.execution_slot"):
            raise RuntimeError("synthetic-transaction-failure")

    event.listen(queue_engine, "before_cursor_execute", fail_slot_write)
    try:
        with pytest.raises(RuntimeError, match="synthetic-transaction-failure"):
            queue.claim("worker-a", attempt_id)
    finally:
        event.remove(queue_engine, "before_cursor_execute", fail_slot_write)
    record = queue.get_job(job.job_id)
    assert record and record.state == "queued"
    assert queue.get_attempt(attempt_id) is None
    with queue_engine.connect() as connection:
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) is None
    assert queue.claim("worker-a", attempt_id)


def test_database_rejects_second_active_attempt_even_without_slot_lock(
    queue_engine: Engine,
) -> None:
    queue = PostgresJobQueue(queue_engine)
    first = queue.enqueue(spec())
    other = queue.enqueue(spec())
    claim = queue.claim("worker-a", uuid4())
    assert claim and claim.job.job_id == first.job_id
    values = claim.attempt.model_dump()
    values.update(
        attempt_id=uuid4(),
        job_id=other.job_id,
        lease_id=uuid4(),
        fencing_token=claim.attempt.fencing_token + 1,
    )
    with pytest.raises(IntegrityError):
        with queue_engine.begin() as connection:
            connection.execute(insert(attempts).values(**values))


def test_missing_singleton_fails_closed(queue_engine: Engine) -> None:
    queue = PostgresJobQueue(queue_engine)
    queue.enqueue(spec())
    with queue_engine.begin() as connection:
        connection.execute(delete(execution_slot))
    with pytest.raises(NoResultFound):
        queue.claim("worker-a", uuid4())
    with queue_engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(attempts)) == 0


def test_job_expiring_during_claim_does_not_reserve_slot(queue_engine: Engine) -> None:
    queue = PostgresJobQueue(queue_engine)
    job = queue.enqueue(spec())
    expired = False

    def expire_before_selection(
        conn: Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        nonlocal expired
        if "FOR UPDATE SKIP LOCKED" in statement and not expired:
            expired = True
            conn.execute(
                update(jobs)
                .where(jobs.c.job_id == job.job_id)
                .values(expires_at=func.clock_timestamp())
            )

    event.listen(queue_engine, "before_cursor_execute", expire_before_selection)
    try:
        assert queue.claim("worker-a", uuid4()) is None
    finally:
        event.remove(queue_engine, "before_cursor_execute", expire_before_selection)
    assert expired
    record = queue.get_job(job.job_id)
    assert record and record.state == "expired"
    with queue_engine.connect() as connection:
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) is None
        assert connection.scalar(select(func.count()).select_from(attempts)) == 0
