import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from threading import Barrier
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Connection, Engine, event, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError

from orchestrator.application.leases import TerminalOutcome
from orchestrator.domain.jobs import (
    CheckpointSpec,
    JobClaim,
    LeaseRejected,
    QueueUnavailable,
    ReconciliationTarget,
    StopVerification,
)
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.leases import PostgresLeaseStore
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.transactions import database_now
from tests.integration.test_job_queue import spec


class Verifier:
    """Synthetic trusted verifier; production intentionally has no default verifier."""

    def __init__(self, engine: Engine, verification_id: UUID, **changes: Any) -> None:
        self.engine, self.verification_id, self.changes = engine, verification_id, changes

    def verify(self, target: ReconciliationTarget) -> StopVerification | None:
        with self.engine.connect() as connection:
            now = database_now(connection)
        result = StopVerification(
            verification_id=self.verification_id,
            verifier_id=uuid4(),
            identity=target.attempt.identity,
            state_version=target.attempt.state_version,
            execution_ref=target.attempt.execution_ref,
            checkpoint_id=target.checkpoint.checkpoint_id if target.checkpoint else None,
            checkpoint_hash=target.checkpoint.content_hash if target.checkpoint else None,
            observed_at=now,
            process_stopped=True,
            worktree_reconciled=True,
        )
        return result.model_copy(update=self.changes)


def setup(
    engine: Engine, max_attempts: int = 1
) -> tuple[PostgresJobQueue, PostgresLeaseStore, JobClaim]:
    queue, leases = PostgresJobQueue(engine), PostgresLeaseStore(engine)
    queue.enqueue(spec(issue_id="LLM-44", policy_revision="3", max_attempts=max_attempts))
    claim = queue.claim("worker-a", uuid4())
    assert claim
    return queue, leases, claim


INVALID_OUTCOMES: list[object] = [
    "running",
    "leased",
    "reconciling",
    "queued",
    "expired",
    "unknown",
    "",
    None,
    False,
    0,
    [],
    {},
]


@pytest.mark.parametrize("outcome", INVALID_OUTCOMES)
def test_invalid_reconciliation_outcome_preserves_state_before_verifier_or_replay(
    queue_engine: Engine, outcome: object
) -> None:
    queue, leases, claim = setup(queue_engine)
    identity = claim.attempt.identity
    leases.start(identity, "owned-process")
    leases.checkpoint(
        identity,
        CheckpointSpec(
            checkpoint_id=uuid4(), artifact_ref="checkpoint.json", content_hash="a" * 64
        ),
    )
    frozen = leases.require_reconciliation(identity, "ambiguous")
    job = queue.get_job(claim.job.job_id)
    checkpoint = leases.get_checkpoint(identity.attempt_id)
    assert job and checkpoint and frozen.reported_outcome is None
    target = ReconciliationTarget(job=job, attempt=frozen, checkpoint=checkpoint)
    verification_id = uuid4()
    proof = Verifier(queue_engine, verification_id).verify(target)
    assert proof is not None  # Valid trusted proof isolates outcome validation.

    class PreparedVerifier:
        calls = 0

        def verify(self, current: ReconciliationTarget) -> StopVerification:
            self.calls += 1
            assert current == target
            assert proof is not None
            return proof

    verifier = PreparedVerifier()
    statements: list[str] = []

    def observe(
        conn: Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        statements.append(statement)

    with queue_engine.connect() as connection:
        slot = dict(connection.execute(select(execution_slot)).mappings().one())
    event.listen(queue_engine, "before_cursor_execute", observe)
    try:
        with pytest.raises(LeaseRejected, match="invalid_terminal_outcome"):
            leases.reconcile(
                identity,
                verification_id,
                cast(TerminalOutcome, outcome),
                verifier=verifier,
                retry=False,
            )
    finally:
        event.remove(queue_engine, "before_cursor_execute", observe)
    assert statements == []  # Rejection precedes replay lookup and transaction/mutation.
    assert verifier.calls == 0
    assert queue.get_attempt(identity.attempt_id) == frozen
    assert queue.get_job(job.job_id) == job
    assert leases.get_checkpoint(identity.attempt_id) == checkpoint
    with queue_engine.connect() as connection:
        assert dict(connection.execute(select(execution_slot)).mappings().one()) == slot
    assert queue.claim("other-worker", uuid4()) is None
    # The same valid proof still permits terminal reconciliation and exact replay.
    closed = leases.reconcile(identity, verification_id, "interrupted", verifier=verifier)
    assert verifier.calls == 1 and closed.state == "interrupted"
    assert leases.reconcile(identity, verification_id, "interrupted") == closed


@pytest.mark.parametrize("outcome", INVALID_OUTCOMES)
def test_invalid_worker_report_rejects_before_transaction_without_mutation(
    queue_engine: Engine, outcome: object
) -> None:
    queue, leases, claim = setup(queue_engine)
    running = leases.start(claim.attempt.identity, "owned-process")
    job = queue.get_job(claim.job.job_id)
    statements: list[str] = []

    def observe(
        conn: Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        statements.append(statement)

    event.listen(queue_engine, "before_cursor_execute", observe)
    try:
        with pytest.raises(LeaseRejected, match="invalid_terminal_outcome"):
            leases.report_outcome(running.identity, cast(TerminalOutcome, outcome))
    finally:
        event.remove(queue_engine, "before_cursor_execute", observe)
    assert statements == []
    assert queue.get_attempt(running.attempt_id) == running
    assert queue.get_job(claim.job.job_id) == job
    with queue_engine.connect() as connection:
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) == running.attempt_id
        assert connection.scalar(select(execution_slot.c.fencing_token)) == running.fencing_token
    assert queue.claim("other-worker", uuid4()) is None


@pytest.mark.parametrize(
    "outcome", ["succeeded", "failed", "timed_out", "interrupted", "cancelled"]
)
def test_all_valid_terminal_outcomes_reconcile_and_replay(
    queue_engine: Engine, outcome: str
) -> None:
    queue, leases, claim = setup(queue_engine)
    running = leases.start(claim.attempt.identity, "owned-process")
    terminal = cast(TerminalOutcome, outcome)
    leases.report_outcome(running.identity, terminal)
    verification_id = uuid4()
    closed = leases.reconcile(
        running.identity,
        verification_id,
        terminal,
        verifier=Verifier(queue_engine, verification_id),
    )
    assert closed.state == outcome and closed.stop_verification and closed.ended_at
    assert leases.reconcile(running.identity, verification_id, terminal) == closed
    with queue_engine.connect() as connection:
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) is None


def test_heartbeat_renewal_start_and_checkpoint_persistence(queue_engine: Engine) -> None:
    queue, leases, claim = setup(queue_engine)
    identity = claim.attempt.identity
    running = leases.start(identity, "synthetic-process-nonce")
    assert leases.start(identity, "synthetic-process-nonce") == running
    with pytest.raises(LeaseRejected, match="execution_identity_conflict"):
        leases.start(identity, "different-process")
    renewed = leases.heartbeat(identity, 300)
    assert renewed.lease_expires_at > claim.attempt.lease_expires_at
    assert renewed.lease_expires_at <= renewed.deadline == claim.attempt.deadline
    assert renewed.state_version > running.state_version
    cp = CheckpointSpec(
        checkpoint_id=uuid4(), artifact_ref="checkpoints/synthetic.json", content_hash="a" * 64
    )
    saved = leases.checkpoint(identity, cp)
    assert leases.checkpoint(identity, cp) == saved
    queue_engine.dispose()
    assert PostgresLeaseStore(queue_engine).get_checkpoint(identity.attempt_id) == saved
    restarted = PostgresLeaseStore(queue_engine)
    frozen = restarted.require_reconciliation(identity, "control_restart")
    assert frozen.state == "reconciling"
    with pytest.raises(LeaseRejected):
        restarted.heartbeat(identity)
    assert queue.claim("restarted-worker", uuid4()) is None
    # A fresh worker process recovers checkpoint/lease records without any shared Python state.
    process = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from uuid import UUID, uuid4
from orchestrator.settings import DatabaseSettings
from orchestrator.persistence.database import create_database_engine
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.leases import PostgresLeaseStore
from tests.db_safety import require_test_database
s=DatabaseSettings(); require_test_database(s.database_url.get_secret_value())
e=create_database_engine(s)
try:
    q=PostgresJobQueue(e); l=PostgresLeaseStore(e)
    a=q.get_attempt(UUID(sys.argv[1])); c=l.get_checkpoint(UUID(sys.argv[1]))
    assert a and a.state=='reconciling' and c and c.checkpoint_id==UUID(sys.argv[2])
    assert q.claim('fresh-process',uuid4()) is None
finally: e.dispose()
""",
            str(identity.attempt_id),
            str(cp.checkpoint_id),
        ],
        capture_output=True,
        timeout=10,
    )
    assert process.returncode == 0


def test_expiry_never_releases_or_revives_lease(queue_engine: Engine) -> None:
    queue, leases, claim = setup(queue_engine)
    leases.start(claim.attempt.identity, "owned-process")
    with queue_engine.begin() as connection:
        connection.execute(
            update(attempts).values(
                lease_expires_at=claim.attempt.claimed_at + timedelta(microseconds=1)
            )
        )
    with pytest.raises(LeaseRejected):
        leases.heartbeat(claim.attempt.identity)
    expired = leases.expire_active()
    assert expired and expired.state == "reconciling"
    assert leases.expire_active() == expired
    queue_engine.dispose()
    assert PostgresJobQueue(queue_engine).claim("other-worker", uuid4()) is None
    with pytest.raises(LeaseRejected, match="trusted_reconciliation_required"):
        leases.reconcile(claim.attempt.identity, uuid4(), "interrupted")


@pytest.mark.parametrize("field", ["worker_id", "lease_id", "fencing_token", "attempt_id"])
def test_stale_owner_writes_rejected(queue_engine: Engine, field: str) -> None:
    queue, leases, claim = setup(queue_engine)
    bad = claim.attempt.identity.model_copy(
        update={
            field: "other-worker"
            if field == "worker_id"
            else claim.attempt.fencing_token + 1
            if field == "fencing_token"
            else uuid4()
        }
    )
    with pytest.raises(LeaseRejected):
        leases.start(bad, "process")
    with pytest.raises(LeaseRejected):
        leases.heartbeat(bad)
    with pytest.raises(LeaseRejected):
        leases.checkpoint(
            bad,
            CheckpointSpec(
                checkpoint_id=uuid4(), artifact_ref="checkpoint.json", content_hash="a" * 64
            ),
        )
    with pytest.raises(LeaseRejected):
        leases.report_outcome(bad, "succeeded")
    with pytest.raises(LeaseRejected):
        leases.require_reconciliation(bad, "disconnected")
    assert queue.get_attempt(claim.attempt.attempt_id) == claim.attempt


def test_competing_execution_identities_cannot_both_start(queue_engine: Engine) -> None:
    _, leases, claim = setup(queue_engine)
    barrier = Barrier(2)

    def start(index: int) -> bool:
        barrier.wait(timeout=5)
        try:
            leases.start(claim.attempt.identity, f"process-{index}")
            return True
        except LeaseRejected:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sum(pool.map(start, range(2))) == 1


@pytest.mark.parametrize("max_attempts", [1, 2, 4])
def test_bounded_retry_new_lease_and_monotonic_fence(
    queue_engine: Engine, max_attempts: int
) -> None:
    queue, leases, claim = setup(queue_engine, max_attempts)
    for number in range(1, max_attempts + 1):
        identity = claim.attempt.identity
        frozen = leases.require_reconciliation(identity, "ambiguous")
        assert frozen.state == "reconciling" and claim.attempt.attempt_number == number
        verification_id = uuid4()
        if number == max_attempts:
            with pytest.raises(LeaseRejected, match="retry_not_permitted"):
                leases.reconcile(
                    identity,
                    verification_id,
                    "interrupted",
                    verifier=Verifier(queue_engine, verification_id),
                    retry=True,
                )
            assert queue.claim("other", uuid4()) is None
            terminal = leases.reconcile(
                identity,
                verification_id,
                "interrupted",
                verifier=Verifier(queue_engine, verification_id),
            )
            assert terminal.state == "interrupted"
        else:
            leases.reconcile(
                identity,
                verification_id,
                "interrupted",
                verifier=Verifier(queue_engine, verification_id),
                retry=True,
            )
            new = queue.claim("worker-b", uuid4())
            assert new and new.attempt.fencing_token > identity.fencing_token
            assert new.attempt.lease_id != identity.lease_id
            with pytest.raises(LeaseRejected):
                leases.heartbeat(identity)
            claim = new
    assert queue.claim("other", uuid4()) is None


def test_running_retry_requires_latest_checkpoint_and_verified_stop(queue_engine: Engine) -> None:
    queue, leases, claim = setup(queue_engine, 2)
    identity = claim.attempt.identity
    leases.start(identity, "owned-process")
    leases.require_reconciliation(identity, "worker_restart")
    verification_id = uuid4()
    with pytest.raises(LeaseRejected, match="retry_not_permitted"):
        leases.reconcile(
            identity,
            verification_id,
            "interrupted",
            verifier=Verifier(queue_engine, verification_id),
            retry=True,
        )
    assert queue.claim("other", uuid4()) is None


def test_verified_running_checkpoint_permits_exact_bounded_retry(queue_engine: Engine) -> None:
    queue, leases, claim = setup(queue_engine, 2)
    identity = claim.attempt.identity
    leases.start(identity, "owned-process")
    one = leases.checkpoint(
        identity,
        CheckpointSpec(checkpoint_id=uuid4(), artifact_ref="one.json", content_hash="a" * 64),
    )
    two = leases.checkpoint(
        identity,
        CheckpointSpec(checkpoint_id=uuid4(), artifact_ref="two.json", content_hash="b" * 64),
    )
    assert two.sequence == one.sequence + 1
    leases.report_outcome(identity, "interrupted")
    vid = uuid4()
    with pytest.raises(LeaseRejected):
        leases.reconcile(
            identity,
            vid,
            "interrupted",
            verifier=Verifier(queue_engine, vid, checkpoint_id=one.checkpoint_id),
            retry=True,
        )
    done = leases.reconcile(
        identity, vid, "interrupted", verifier=Verifier(queue_engine, vid), retry=True
    )
    assert done.stop_verification and done.stop_verification.checkpoint_id == two.checkpoint_id
    retry = queue.claim("worker-b", uuid4())
    assert retry and retry.attempt.attempt_number == 2
    assert retry.attempt.fencing_token > identity.fencing_token


@pytest.mark.parametrize(
    "mismatch",
    [
        "identity",
        "execution_ref",
        "checkpoint_id",
        "checkpoint_hash",
        "state_version",
        "process_stopped",
        "worktree_reconciled",
        "old",
        "future",
        "missing",
    ],
)
def test_ambiguous_stop_evidence_retains_exact_reservation(
    queue_engine: Engine, mismatch: str
) -> None:
    queue, leases, claim = setup(queue_engine, 2)
    identity = claim.attempt.identity
    leases.start(identity, "owned-process")
    leases.checkpoint(
        identity,
        CheckpointSpec(
            checkpoint_id=uuid4(), artifact_ref="checkpoint.json", content_hash="a" * 64
        ),
    )
    leases.require_reconciliation(identity, "disconnected")
    verification_id = uuid4()
    changes: dict[str, Any] = {
        "identity": identity.model_copy(update={"attempt_id": uuid4()}),
        "execution_ref": "different-process",
        "checkpoint_id": uuid4(),
        "checkpoint_hash": "b" * 64,
        "state_version": 0,
        "process_stopped": False,
        "worktree_reconciled": False,
        "old": claim.attempt.claimed_at - timedelta(seconds=61),
        "future": claim.attempt.deadline + timedelta(days=1),
    }
    overrides = (
        {}
        if mismatch == "missing"
        else {"observed_at" if mismatch in {"old", "future"} else mismatch: changes[mismatch]}
    )
    verifier = (
        None if mismatch == "missing" else Verifier(queue_engine, verification_id, **overrides)
    )
    with pytest.raises(LeaseRejected):
        leases.reconcile(identity, verification_id, "interrupted", verifier=verifier, retry=True)
    assert queue.claim("other", uuid4()) is None
    assert queue.get_attempt(identity.attempt_id).state == "reconciling"  # type: ignore[union-attr]


def test_exact_old_attempt_replay_cannot_release_new_attempt(queue_engine: Engine) -> None:
    queue, leases, a = setup(queue_engine, 2)
    identity = a.attempt.identity
    leases.checkpoint(
        identity,
        CheckpointSpec(
            checkpoint_id=uuid4(), artifact_ref="checkpoint.json", content_hash="a" * 64
        ),
    )
    leases.report_outcome(identity, "interrupted")
    verification_id = uuid4()
    closed = leases.reconcile(
        identity,
        verification_id,
        "interrupted",
        verifier=Verifier(queue_engine, verification_id),
        retry=True,
    )
    b = queue.claim("worker-b", uuid4())
    assert b
    assert leases.reconcile(identity, verification_id, "interrupted", retry=True) == closed
    with pytest.raises(LeaseRejected):
        leases.reconcile(
            identity, uuid4(), "interrupted", verifier=Verifier(queue_engine, uuid4()), retry=True
        )
    assert queue.claim("worker-c", uuid4()) is None
    with queue_engine.connect() as connection:
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) == b.attempt.attempt_id


def test_worker_terminal_report_does_not_release_without_control_verifier(
    queue_engine: Engine,
) -> None:
    queue, leases, claim = setup(queue_engine)
    identity = claim.attempt.identity
    with pytest.raises(LeaseRejected, match="success_requires_started_execution"):
        leases.report_outcome(identity, "succeeded")
    leases.start(identity, "process")
    pending = leases.report_outcome(identity, "succeeded")
    assert pending.state == "reconciling" and pending.reported_outcome == "succeeded"
    assert queue.claim("other", uuid4()) is None
    verification_id = uuid4()
    complete = leases.reconcile(
        identity, verification_id, "succeeded", verifier=Verifier(queue_engine, verification_id)
    )
    assert complete.state == "succeeded" and complete.ended_at and complete.stop_verification
    with queue_engine.connect() as connection:
        assert connection.scalar(select(execution_slot.c.active_attempt_id)) is None


def test_active_index_covers_different_lifecycle_states(queue_engine: Engine) -> None:
    queue, leases, claim = setup(queue_engine)
    leases.start(claim.attempt.identity, "process")
    other = queue.enqueue(spec())
    values = claim.attempt.model_dump()
    values.update(
        attempt_id=uuid4(),
        job_id=other.job_id,
        lease_id=uuid4(),
        fencing_token=claim.attempt.fencing_token + 1,
    )
    with pytest.raises(IntegrityError, match="uq_attempts_single_active"):
        with queue_engine.begin() as connection:
            connection.execute(insert(attempts).values(**values))


def test_connection_loss_rollback_and_unknown_commit_fail_closed(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    queue, leases, claim = setup(queue_engine)

    def fail_write(
        conn: Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if statement.startswith("UPDATE orchestration.attempts"):
            raise OperationalError("synthetic-private", {}, RuntimeError("disconnect"))

    event.listen(queue_engine, "before_cursor_execute", fail_write)
    try:
        with pytest.raises(QueueUnavailable, match="outcome_unknown"):
            leases.heartbeat(claim.attempt.identity)
    finally:
        event.remove(queue_engine, "before_cursor_execute", fail_write)
    assert queue.get_attempt(claim.attempt.attempt_id) == claim.attempt
    original = queue_engine.dialect.do_commit

    def lost_ack(connection: Any) -> None:
        original(connection)
        raise OperationalError("synthetic-private", {}, RuntimeError("commit-ack-lost"))

    with monkeypatch.context() as patch:
        patch.setattr(queue_engine.dialect, "do_commit", lost_ack)
        with pytest.raises(QueueUnavailable):
            leases.start(claim.attempt.identity, "owned-process")
    persisted = queue.get_attempt(claim.attempt.attempt_id)
    assert persisted and persisted.state == "running"
    leases.require_reconciliation(persisted.identity, "disconnected")
    assert queue.claim("other", uuid4()) is None


def test_lease_expiring_at_write_cannot_be_renewed(queue_engine: Engine) -> None:
    queue, leases, claim = setup(queue_engine)
    injected = False

    def expire(
        conn: Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        nonlocal injected
        if statement.startswith("UPDATE orchestration.attempts") and not injected:
            injected = True
            conn.execute(
                update(attempts).values(
                    lease_expires_at=claim.attempt.claimed_at + timedelta(microseconds=1)
                )
            )

    event.listen(queue_engine, "before_cursor_execute", expire)
    try:
        with pytest.raises(LeaseRejected):
            leases.heartbeat(claim.attempt.identity)
    finally:
        event.remove(queue_engine, "before_cursor_execute", expire)
    assert injected and queue.get_attempt(claim.attempt.attempt_id) == claim.attempt


def test_migration_quarantines_legacy_reservation_and_refuses_history_loss(
    queue_engine: Engine,
) -> None:
    config = Config(str(Path(__file__).parents[2] / "alembic.ini"))
    command.downgrade(config, "0002")
    job_id, attempt_id = uuid4(), uuid4()
    old_spec = spec()
    with queue_engine.begin() as connection:
        connection.execute(
            insert(jobs).values(
                job_id=job_id, state="leased", **old_spec.model_dump(exclude={"max_attempts"})
            )
        )
        connection.execute(
            insert(attempts).values(
                attempt_id=attempt_id,
                job_id=job_id,
                attempt_number=1,
                worker_id="legacy-worker",
                state="leased",
                role="DEV",
                provider="codex",
                model=old_spec.model,
                reasoning="xhigh",
                claimed_at=old_spec.available_at,
                deadline=old_spec.expires_at,
            )
        )
        connection.execute(update(execution_slot).values(active_attempt_id=attempt_id))
    command.upgrade(config, "head")
    queue = PostgresJobQueue(queue_engine)
    old = queue.get_attempt(attempt_id)
    assert old and old.state == "reconciling" and old.reconciliation_reason == "migration_recovery"
    assert old.lease_id and old.fencing_token > 0
    assert queue.claim("new-worker", uuid4()) is None
    with pytest.raises(DBAPIError, match="empty queue history"):
        command.downgrade(config, "0002")
    assert queue.get_attempt(attempt_id) == old
