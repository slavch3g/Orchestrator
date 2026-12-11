import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import Connection, Engine, delete, event, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError

from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDenied,
    AuthorizationUnavailable,
)
from orchestrator.domain.jobs import JobClaim
from orchestrator.persistence.authorization import PostgresAuthorizationStore
from orchestrator.persistence.authorization_tables import (
    authorized_attempts,
    batches,
    exceptional_approvals,
    manifests,
)
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.transactions import database_now
from tests.integration.test_job_queue import spec
from tests.unit.test_authorization import exception, manifest


def observed_now(engine: Engine) -> datetime:
    with engine.connect() as c:
        return database_now(c)


def setup(
    engine: Engine, **changes: Any
) -> tuple[PostgresAuthorizationStore, ApprovedManifest, JobClaim]:
    now = observed_now(engine)
    m = manifest(now)
    store = PostgresAuthorizationStore(engine)
    assert store.approve_manifest(m) == m.digest
    q = PostgresJobQueue(engine)
    values: dict[str, Any] = dict(
        issue_id="LLM-45",
        batch_id=m.batch_id,
        manifest_revision=1,
        manifest_hash=m.digest,
        model="gpt-6.1-sol",
        policy_revision=m.policy_revision,
        time_budget_seconds=600,
        max_attempts=2,
    )
    values.update(changes)
    q.enqueue(spec(**values))
    claim = q.claim("worker", uuid4())
    assert claim
    return store, m, claim


def snapshot(engine: Engine) -> tuple[list[dict[str, Any]], ...]:
    with engine.connect() as c:
        return tuple(
            [dict(row) for row in c.execute(select(t)).mappings()]
            for t in (jobs, attempts, execution_slot)
        )


def test_authorization_persists_across_control_plane_process_restart(queue_engine: Engine) -> None:
    s, m, claim = setup(queue_engine)
    assert s.check_attempt(claim.attempt.identity).manifest_hash == m.digest
    queue_engine.dispose()
    assert PostgresAuthorizationStore(queue_engine).check_attempt(claim.attempt.identity)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from uuid import UUID
from orchestrator.domain.jobs import LeaseIdentity
from orchestrator.persistence.authorization import PostgresAuthorizationStore
from orchestrator.persistence.database import create_database_engine
from orchestrator.settings import DatabaseSettings
from tests.db_safety import require_test_database
s=DatabaseSettings(); require_test_database(s.database_url.get_secret_value())
e=create_database_engine(s)
try:
 d=PostgresAuthorizationStore(e).check_attempt(LeaseIdentity.model_validate_json(sys.argv[1]))
 assert d.manifest_hash==sys.argv[2]
finally: e.dispose()
""",
            claim.attempt.identity.model_dump_json(),
            m.digest,
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("issue", ["LLM-450", "LLM-451"])
def test_new_subissue_and_unlisted_task_never_inherit_parent_approval(
    queue_engine: Engine, issue: str
) -> None:
    s, m, claim = setup(queue_engine, issue_id=issue)
    before = snapshot(queue_engine)
    with pytest.raises(AuthorizationDenied, match="task_not_explicitly_approved"):
        s.check_attempt(claim.attempt.identity)
    assert snapshot(queue_engine) == before
    assert PostgresJobQueue(queue_engine).claim("competitor", uuid4()) is None


def test_revised_manifest_explicitly_adds_task_and_supersedes_old(queue_engine: Engine) -> None:
    s, m, claim = setup(queue_engine)
    now = observed_now(queue_engine)
    revised = manifest(
        now,
        batch_id=m.batch_id,
        revision=2,
        tasks=[*m.tasks, m.tasks[0].model_copy(update={"issue_id": "LLM-450"})],
    )
    s.approve_manifest(revised)
    before = snapshot(queue_engine)
    with pytest.raises(AuthorizationDenied, match="superseded"):
        s.check_attempt(claim.attempt.identity)
    assert snapshot(queue_engine) == before
    # An existing reservation cannot simply switch tasks; a separately created
    # exact job/attempt is used below in the dedicated revised-manifest case.
    with pytest.raises(AuthorizationDenied, match="advance"):
        s.approve_manifest(m)


def test_explicit_revision_authorizes_named_new_task(queue_engine: Engine) -> None:
    now = observed_now(queue_engine)
    m = manifest(now)
    s = PostgresAuthorizationStore(queue_engine)
    s.approve_manifest(m)
    t = m.tasks[0].model_copy(update={"issue_id": "LLM-450"})
    revised = manifest(now, batch_id=m.batch_id, revision=2, tasks=[t])
    s.approve_manifest(revised)
    q = PostgresJobQueue(queue_engine)
    q.enqueue(
        spec(
            issue_id=t.issue_id,
            batch_id=m.batch_id,
            manifest_revision=2,
            manifest_hash=revised.digest,
            model="gpt-6.1-sol",
            policy_revision=m.policy_revision,
            time_budget_seconds=600,
            max_attempts=2,
        )
    )
    claim = q.claim("worker", uuid4())
    assert claim
    assert s.check_attempt(claim.attempt.identity).manifest_revision == 2


@pytest.mark.parametrize("kind", ["revoked", "expired", "missing", "future"])
def test_unavailable_or_invalid_batch_permission_preserves_reservation(
    queue_engine: Engine, kind: str
) -> None:
    s, m, claim = setup(queue_engine)
    if kind == "revoked":
        s.revoke(m.approval_id)
        s.revoke(m.approval_id)
    elif kind == "missing":
        with queue_engine.begin() as c:
            c.execute(update(jobs).values(batch_id=uuid4()))
    else:
        original_now = observed_now(queue_engine)
        # Exercise authoritative clock validation without mutating immutable
        # approvals or sleeping/exhausting a real execution allowance.
        from unittest.mock import patch

        observed = (
            original_now + timedelta(hours=1)
            if kind == "expired"
            else m.approved_at - timedelta(seconds=1)
        )
        before = snapshot(queue_engine)
        with patch("orchestrator.persistence.authorization.database_now", return_value=observed):
            with pytest.raises(AuthorizationDenied, match="batch_window"):
                s.check_attempt(claim.attempt.identity)
        assert snapshot(queue_engine) == before
        return
    before = snapshot(queue_engine)
    with pytest.raises(AuthorizationDenied):
        s.check_attempt(claim.attempt.identity)
    assert snapshot(queue_engine) == before
    assert PostgresJobQueue(queue_engine).claim("competitor", uuid4()) is None


@pytest.mark.parametrize("effort", ["max", "ultra"])
def test_exceptional_attempt_approval_and_revocation(queue_engine: Engine, effort: str) -> None:
    s, m, claim = setup(queue_engine, reasoning=effort)
    with pytest.raises(AuthorizationDenied, match="exceptional_approval_required"):
        s.check_attempt(claim.attempt.identity)
    e = exception(m, claim.job, claim.attempt, observed_now(queue_engine))
    s.approve_exception(e)
    assert s.check_attempt(claim.attempt.identity).exceptional_approval_id == e.approval_id
    s.revoke(e.approval_id)
    before = snapshot(queue_engine)
    with pytest.raises(AuthorizationDenied, match="revoked_exceptional"):
        s.check_attempt(claim.attempt.identity)
    assert snapshot(queue_engine) == before


def test_stale_owner_and_lease_expiry_denied_without_releasing(queue_engine: Engine) -> None:
    s, m, claim = setup(queue_engine)
    with pytest.raises(AuthorizationDenied, match="stale_owner"):
        s.check_attempt(claim.attempt.identity.model_copy(update={"fencing_token": 999}))
    with queue_engine.begin() as c:
        c.execute(
            update(attempts).values(
                lease_expires_at=attempts.c.claimed_at + timedelta(microseconds=1)
            )
        )
    before = snapshot(queue_engine)
    with pytest.raises(AuthorizationDenied, match="attempt_expired"):
        s.check_attempt(claim.attempt.identity)
    assert snapshot(queue_engine) == before


def test_database_disconnect_and_lost_commit_ack_never_grant_permission(
    queue_engine: Engine,
) -> None:
    s, m, claim = setup(queue_engine)
    before = snapshot(queue_engine)

    def disconnected(
        conn: Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        raise OperationalError("synthetic", None, Exception("disconnected"))

    event.listen(queue_engine, "before_cursor_execute", disconnected)
    try:
        with pytest.raises(AuthorizationUnavailable):
            s.check_attempt(claim.attempt.identity)
    finally:
        event.remove(queue_engine, "before_cursor_execute", disconnected)

    def lost_ack(conn: Connection) -> None:
        raise OperationalError("synthetic", None, Exception("commit ack unknown"))

    event.listen(queue_engine, "commit", lost_ack)
    try:
        with pytest.raises(AuthorizationUnavailable):
            s.check_attempt(claim.attempt.identity)
    finally:
        event.remove(queue_engine, "commit", lost_ack)
    assert snapshot(queue_engine) == before


def test_revision_race_has_one_winner(queue_engine: Engine) -> None:
    s, m, claim = setup(queue_engine)
    revision = manifest(observed_now(queue_engine), batch_id=m.batch_id, revision=2)

    def approve() -> str:
        try:
            return s.approve_manifest(revision)
        except AuthorizationDenied:
            return "denied"

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(lambda _: approve(), range(2)))
    assert sorted(outcomes) == sorted([revision.digest, "denied"])
    with queue_engine.connect() as c:
        assert len(c.execute(select(manifests)).all()) == 2


def test_invalid_identity_denied_before_database(queue_engine: Engine) -> None:
    s, m, claim = setup(queue_engine)
    with pytest.raises(AuthorizationDenied):
        s.check_attempt(None)  # type: ignore[arg-type]


def test_approval_content_revision_and_revocation_are_monotonic(queue_engine: Engine) -> None:
    s, m, claim = setup(queue_engine, reasoning="max")
    e = exception(m, claim.job, claim.attempt, observed_now(queue_engine))
    s.approve_exception(e)
    for table in (manifests, exceptional_approvals):
        with pytest.raises(DBAPIError, match="immutable"):
            with queue_engine.begin() as c:
                c.execute(update(table).values(payload={"approved_by": "SUP"}))
    with pytest.raises(DBAPIError, match="advance"):
        with queue_engine.begin() as c:
            c.execute(update(batches).values(current_revision=0))
    s.revoke(e.approval_id)
    with pytest.raises(DBAPIError, match="revocation"):
        with queue_engine.begin() as c:
            c.execute(update(exceptional_approvals).values(revoked_at=None))
    with queue_engine.connect() as c:
        assert c.execute(select(manifests.c.payload)).scalar_one() == m.model_dump(mode="json")


def test_exceptional_retry_needs_new_exact_permission(queue_engine: Engine) -> None:
    from orchestrator.persistence.leases import PostgresLeaseStore
    from tests.integration.test_leases import Verifier

    s, m, claim = setup(queue_engine, reasoning="max")
    e = exception(m, claim.job, claim.attempt, observed_now(queue_engine))
    s.approve_exception(e)
    assert s.check_attempt(claim.attempt.identity)
    leases = PostgresLeaseStore(queue_engine)
    leases.require_reconciliation(claim.attempt.identity, "control_restart")
    verification_id = uuid4()
    leases.reconcile(
        claim.attempt.identity,
        verification_id,
        "failed",
        retry=True,
        verifier=Verifier(queue_engine, verification_id),
    )
    retry = PostgresJobQueue(queue_engine).claim("worker", uuid4())
    assert retry
    assert retry.attempt.attempt_number == 2
    before = snapshot(queue_engine)
    with pytest.raises(AuthorizationDenied, match="exceptional_approval_required"):
        s.check_attempt(retry.attempt.identity)
    assert snapshot(queue_engine) == before
    new = exception(m, retry.job, retry.attempt, observed_now(queue_engine))
    s.approve_exception(new)
    assert s.check_attempt(retry.attempt.identity).exceptional_approval_id == new.approval_id
    assert new.approval_id != e.approval_id


def test_downgrade_refuses_approval_history_loss(queue_engine: Engine) -> None:
    from alembic import command
    from alembic.config import Config

    s, m, claim = setup(queue_engine)
    with pytest.raises(DBAPIError, match="empty approval history"):
        command.downgrade(Config("alembic.ini"), "0003")
    assert s.check_attempt(claim.attempt.identity)


def test_reenqueue_cannot_reset_task_retry_allowance(queue_engine: Engine) -> None:
    from orchestrator.persistence.leases import PostgresLeaseStore
    from tests.integration.test_leases import Verifier

    s, m, first = setup(queue_engine)
    q = PostgresJobQueue(queue_engine)
    claim = first
    for number in range(3):
        if number:
            q.enqueue(
                spec(
                    issue_id="LLM-45",
                    batch_id=m.batch_id,
                    manifest_revision=1,
                    manifest_hash=m.digest,
                    model="gpt-6.1-sol",
                    policy_revision=m.policy_revision,
                    time_budget_seconds=600,
                    max_attempts=2,
                )
            )
            other = q.claim("worker", uuid4())
            assert other
            claim = other
        assert claim.attempt.attempt_number == 1
        if number == 2:
            # A writer cannot replenish the spent allowance by moving, deleting
            # or truncating its durable rows, even after attempts terminate.
            for statement in (
                delete(authorized_attempts),
                update(authorized_attempts).values(role="SUP"),
                text("TRUNCATE TABLE orchestration.authorized_attempts"),
            ):
                with pytest.raises(DBAPIError, match="append-only"):
                    with queue_engine.begin() as c:
                        c.execute(statement)
            before = snapshot(queue_engine)
            with pytest.raises(AuthorizationDenied, match="task_attempt_allowance_exhausted"):
                s.check_attempt(claim.attempt.identity)
            assert snapshot(queue_engine) == before
        else:
            # Repeated continuation checks consume the same allowance once.
            assert s.check_attempt(claim.attempt.identity)
            assert s.check_attempt(claim.attempt.identity)
            leases = PostgresLeaseStore(queue_engine)
            leases.require_reconciliation(claim.attempt.identity, "control_restart")
            vid = uuid4()
            leases.reconcile(
                claim.attempt.identity, vid, "failed", verifier=Verifier(queue_engine, vid)
            )


def test_deadline_crossed_during_authorization_rolls_back_allowance(queue_engine: Engine) -> None:
    from unittest.mock import patch

    from orchestrator.persistence.authorization_tables import authorized_attempts

    s, m, claim = setup(queue_engine)
    observed = observed_now(queue_engine)
    with patch(
        "orchestrator.persistence.authorization.database_now",
        side_effect=[observed, claim.attempt.lease_expires_at],
    ):
        with pytest.raises(AuthorizationDenied, match="attempt_expired"):
            s.check_attempt(claim.attempt.identity)
    with queue_engine.connect() as c:
        assert c.execute(select(authorized_attempts)).all() == []
    assert s.check_attempt(claim.attempt.identity)


@pytest.mark.parametrize("kind", ["manifest", "exceptional"])
def test_revoked_approval_cannot_be_deleted_and_reinserted(queue_engine: Engine, kind: str) -> None:
    s, m, claim = setup(queue_engine, reasoning="max")
    e = exception(m, claim.job, claim.attempt, observed_now(queue_engine))
    s.approve_exception(e)
    assert s.check_attempt(claim.attempt.identity)
    table = manifests if kind == "manifest" else exceptional_approvals
    approval_id = m.approval_id if kind == "manifest" else e.approval_id
    s.revoke(approval_id)
    with queue_engine.connect() as c:
        original = dict(c.execute(select(table)).mappings().one())
    restored = {**original, "revoked_at": None}
    from sqlalchemy.dialects.postgresql import insert

    with pytest.raises(DBAPIError, match="append-only"):
        with queue_engine.begin() as c:
            c.execute(delete(table).where(table.c.approval_id == approval_id))
            c.execute(insert(table).values(**restored))
    with pytest.raises(IntegrityError):
        with queue_engine.begin() as c:
            c.execute(insert(table).values(**restored))
    before = snapshot(queue_engine)
    with pytest.raises(AuthorizationDenied, match="revoked"):
        s.check_attempt(claim.attempt.identity)
    assert snapshot(queue_engine) == before
    assert PostgresJobQueue(queue_engine).claim("competitor", uuid4()) is None
    with queue_engine.connect() as c:
        assert dict(c.execute(select(table)).mappings().one()) == original


def test_superseded_revision_and_pointer_cannot_be_deleted_or_reset(queue_engine: Engine) -> None:
    from sqlalchemy.dialects.postgresql import insert

    s, m, claim = setup(queue_engine)
    newer = manifest(observed_now(queue_engine), batch_id=m.batch_id, revision=2)
    s.approve_manifest(newer)
    with queue_engine.connect() as c:
        pointer = dict(c.execute(select(batches)).mappings().one())
        history = [dict(row) for row in c.execute(select(manifests)).mappings()]
    for table in (manifests, batches):
        with pytest.raises(DBAPIError, match="append-only"):
            with queue_engine.begin() as c:
                c.execute(delete(table))
                if table is batches:
                    c.execute(insert(batches).values(batch_id=m.batch_id, current_revision=0))
    with pytest.raises(AuthorizationDenied, match="advance"):
        s.approve_manifest(m)
    before = snapshot(queue_engine)
    with pytest.raises(AuthorizationDenied, match="superseded"):
        s.check_attempt(claim.attempt.identity)
    assert snapshot(queue_engine) == before
    with queue_engine.connect() as c:
        assert dict(c.execute(select(batches)).mappings().one()) == pointer
        assert [dict(row) for row in c.execute(select(manifests)).mappings()] == history


@pytest.mark.parametrize(
    "table",
    ["authorization_batches", "approved_manifests", "exceptional_approvals", "authorized_attempts"],
)
def test_history_truncate_cascade_rejected_without_state_loss(
    queue_engine: Engine, table: str
) -> None:
    s, m, claim = setup(queue_engine, reasoning="max")
    e = exception(m, claim.job, claim.attempt, observed_now(queue_engine))
    s.approve_exception(e)
    assert s.check_attempt(claim.attempt.identity)
    before = snapshot(queue_engine)
    with pytest.raises(DBAPIError, match="append-only"):
        with queue_engine.begin() as c:
            c.execute(text(f"TRUNCATE TABLE orchestration.{table} CASCADE"))
    assert snapshot(queue_engine) == before
    assert s.check_attempt(claim.attempt.identity)
    s.revoke(e.approval_id)
    with pytest.raises(AuthorizationDenied, match="revoked"):
        s.check_attempt(claim.attempt.identity)


def test_history_guards_upgrade_existing_populated_0004(queue_engine: Engine) -> None:
    from alembic import command
    from alembic.config import Config

    config = Config("alembic.ini")
    # Empty disposable schema may downgrade. Populate using the old API, then
    # upgrade without erasing any existing permission, revocation or allowance.
    command.downgrade(config, "0004")
    s, m, claim = setup(queue_engine)
    assert s.check_attempt(claim.attempt.identity)
    s.revoke(m.approval_id)
    command.upgrade(config, "head")
    with pytest.raises(DBAPIError, match="append-only"):
        with queue_engine.begin() as c:
            c.execute(delete(authorized_attempts))
    with pytest.raises(AuthorizationDenied, match="revoked"):
        s.check_attempt(claim.attempt.identity)
    with pytest.raises(DBAPIError, match="empty approval history"):
        command.downgrade(config, "0004")
