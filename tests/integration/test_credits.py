import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import ValidationError
from sqlalchemy import Connection, Engine, delete, func, select, text, update
from sqlalchemy.exc import DBAPIError

from orchestrator.application.authorization import evaluate_authorization
from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDecision,
    AuthorizationDenied,
    ExceptionalApproval,
)
from orchestrator.domain.credits import (
    CreditCapability,
    CreditConflict,
    CreditDenied,
    CreditPermission,
    CreditReservationRequest,
    CreditSettlementRequest,
    CreditTelemetry,
    FinalCreditUsage,
)
from orchestrator.domain.jobs import AttemptRecord, JobRecord
from orchestrator.persistence.authorization import PostgresAuthorizationStore
from orchestrator.persistence.credit_tables import (
    credit_accounts,
    credit_batches,
    credit_observations,
    credit_permissions,
    credit_reservations,
    credit_settlements,
)
from orchestrator.persistence.credits import PostgresCreditStore
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.leases import PostgresLeaseStore
from orchestrator.persistence.queue_tables import attempts, jobs
from orchestrator.persistence.transactions import database_now
from tests.integration.test_authorization_store import observed_now, snapshot
from tests.integration.test_job_queue import spec
from tests.integration.test_leases import Verifier
from tests.unit.test_authorization import exception, manifest


def prepared(
    engine: Engine,
    *,
    enabled: bool | None = True,
    cap: int = 100,
    balance: int | None = 1000,
    reasoning: str = "xhigh",
    account: str = "fixture_account",
    time_budget_seconds: float = 600,
) -> tuple[
    PostgresCreditStore,
    CreditPermission,
    CreditReservationRequest,
    PostgresJobQueue,
    PostgresAuthorizationStore,
    ApprovedManifest,
]:
    now = observed_now(engine)
    m = manifest(now)
    task = m.tasks[0].model_copy(update={"issue_id": "LLM-47"})
    m = m.model_copy(update={"tasks": (task,)})
    auth = PostgresAuthorizationStore(engine)
    auth.approve_manifest(m)
    q = PostgresJobQueue(engine)
    j = q.enqueue(
        spec(
            issue_id="LLM-47",
            batch_id=m.batch_id,
            manifest_revision=1,
            manifest_hash=m.digest,
            model="gpt-6.1-sol",
            policy_revision=m.policy_revision,
            time_budget_seconds=time_budget_seconds,
            max_attempts=2,
            reasoning=reasoning,
        )
    )
    claim = q.claim("worker", uuid4())
    assert claim
    if reasoning not in {"max", "ultra"}:
        auth.check_attempt(claim.attempt.identity)
    store = PostgresCreditStore(engine)
    now = observed_now(engine)
    permission = CreditPermission(
        authorization_id=uuid4(),
        revision=1,
        batch_id=m.batch_id,
        manifest_revision=1,
        manifest_hash=m.digest,
        account_ref=account,
        unit="fixture_unit",
        cap_units=cap,
        enabled=bool(enabled),
        approved_by="Georgi",
        approved_at=now,
        not_before=m.not_before,
        expires_at=j.expires_at,
        models=task.models,
        tasks=[dict(issue_id=j.issue_id, role=j.role, scope_hash=j.scope_hash)],
    )
    request = CreditReservationRequest(
        reservation_id=uuid4(),
        batch_id=m.batch_id,
        job_id=j.job_id,
        authorization_id=permission.authorization_id,
        authorization_revision=1,
        account_ref=account,
        unit="fixture_unit",
        identity=claim.attempt.identity,
        upper_bound_units=60,
    )
    if enabled is not None:
        store.approve(permission)
        if balance is not None:
            report(store, engine, account, available_units=balance)
    return store, permission, request, q, auth, m


def report(
    store: PostgresCreditStore, engine: Engine, account: str = "fixture_account", **changes: Any
) -> CreditTelemetry:
    now = observed_now(engine)
    values: dict[str, Any] = dict(
        observation_id=uuid4(),
        account_ref=account,
        unit="fixture_unit",
        observed_at=now,
        balance_covers_through=now,
        available_units=1000,
        unobserved_external_units=0,
        granularity_units=0,
        capability=CreditCapability(
            purchased_credits_distinct=True,
            balance_verified=True,
            conservative_bounds_verified=True,
            final_usage_verified=True,
        ),
    )
    values.update(changes)
    t = CreditTelemetry(**values)
    store.record_telemetry(t)
    return t


def stop(engine: Engine, r: CreditReservationRequest, *, retry: bool = False) -> AttemptRecord:
    leases = PostgresLeaseStore(engine)
    leases.require_reconciliation(r.identity, "control_restart")
    vid = uuid4()
    a = leases.reconcile(r.identity, vid, "failed", retry=retry, verifier=Verifier(engine, vid))
    return a


def receipt(
    engine: Engine, r: CreditReservationRequest, verification_id: Any, units: int = 40
) -> CreditSettlementRequest:
    return CreditSettlementRequest(
        settlement_id=uuid4(),
        usage=FinalCreditUsage(
            reservation_id=r.reservation_id,
            account_ref=r.account_ref,
            unit=r.unit,
            identity=r.identity,
            verification_id=verification_id,
            observed_at=observed_now(engine),
            actual_units=units,
            final_usage_verified=True,
        ),
    )


@pytest.mark.parametrize("enabled", [None, False])
def test_credits_default_off_and_explicit_off(queue_engine: Engine, enabled: bool | None) -> None:
    store, p, r, q, auth, m = prepared(queue_engine, enabled=enabled)
    before = snapshot(queue_engine)
    with pytest.raises(CreditDenied, match="credits_disabled"):
        store.reserve(r)
    assert store.get_reservation(r.reservation_id) is None and snapshot(queue_engine) == before


def test_reservation_idempotence_and_restart_no_dispatch(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    before = snapshot(queue_engine)
    held = store.reserve(r)
    assert store.reserve(r) == held and snapshot(queue_engine) == before
    permit = store.validate_reservation(r.reservation_id)
    assert permit.valid_until > permit.evaluated_at and permit.live_dispatch_enabled is False
    queue_engine.dispose()
    assert PostgresCreditStore(queue_engine).get_reservation(r.reservation_id) == held
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from uuid import UUID
from orchestrator.persistence.credits import PostgresCreditStore
from orchestrator.persistence.database import create_database_engine
from orchestrator.settings import DatabaseSettings
from tests.db_safety import require_test_database
s=DatabaseSettings();require_test_database(s.database_url.get_secret_value());e=create_database_engine(s)
try:
 r=PostgresCreditStore(e).get_reservation(UUID(sys.argv[1]))
 assert r and r.request.upper_bound_units==60
finally:e.dispose()
""",
            str(r.reservation_id),
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    with pytest.raises(CreditConflict):
        store.reserve(r.model_copy(update={"upper_bound_units": 61}))


@pytest.mark.parametrize("units", [100, 101])
def test_finite_cap_boundary(queue_engine: Engine, units: int) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    r = r.model_copy(update={"upper_bound_units": units})
    if units == 100:
        assert store.reserve(r)
    else:
        with pytest.raises(CreditDenied, match="cap_exhausted"):
            store.reserve(r)


def test_concurrent_reservations_charge_attempt_once(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)

    def reserve(index: int) -> str:
        req = r if index == 0 else r.model_copy(update={"reservation_id": uuid4()})
        try:
            store.reserve(req)
            return "held"
        except CreditConflict:
            return "conflict"

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(reserve, range(2)))
    assert sorted(outcomes) == ["conflict", "held"]
    with queue_engine.connect() as c:
        assert c.scalar(select(func.sum(credit_reservations.c.upper_bound_units))) == 60


def test_revision_does_not_reset_holds_or_spend(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    store.reserve(r)
    newer = p.model_copy(update={"revision": 2, "authorization_id": uuid4(), "cap_units": 59})
    with pytest.raises(CreditDenied, match="liabilities"):
        store.approve(newer)
    newer = newer.model_copy(update={"cap_units": 80})
    store.approve(newer)
    with pytest.raises(CreditDenied, match="not_current"):
        store.reserve(r)
    stop(queue_engine, r, retry=True)
    attempt = q.claim("worker", uuid4())
    assert attempt
    auth.check_attempt(attempt.attempt.identity)
    next_r = r.model_copy(
        update={
            "reservation_id": uuid4(),
            "identity": attempt.attempt.identity,
            "authorization_id": newer.authorization_id,
            "authorization_revision": 2,
            "upper_bound_units": 21,
        }
    )
    with pytest.raises(CreditDenied, match="cap_exhausted"):
        store.reserve(next_r)
    assert store.get_reservation(r.reservation_id) is not None


def test_account_balance_covers_outstanding_holds_across_batches(queue_engine: Engine) -> None:
    first, p, r, q, auth, m = prepared(queue_engine, balance=100)
    first.reserve(r)
    stop(queue_engine, r)
    second, p2, r2, q2, auth2, m2 = prepared(queue_engine, balance=100)
    r2 = r2.model_copy(update={"upper_bound_units": 41})
    with pytest.raises(CreditDenied, match="balance_exhausted"):
        second.reserve(r2)
    assert second.reserve(r2.model_copy(update={"upper_bound_units": 40}))


@pytest.mark.parametrize(
    "change", ["missing", "unsupported", "balance", "external", "granularity", "stale"]
)
def test_missing_or_unverified_funding_data_fails_closed(queue_engine: Engine, change: str) -> None:
    store, p, r, q, auth, m = prepared(queue_engine, balance=None)
    if change != "missing":
        changes: dict[str, Any] = {}
        if change == "unsupported":
            changes["capability"] = CreditCapability()
        elif change == "balance":
            changes["available_units"] = None
        elif change == "external":
            changes["unobserved_external_units"] = None
        elif change == "granularity":
            changes["granularity_units"] = None
        else:
            old = observed_now(queue_engine) - timedelta(seconds=31)
            changes.update(observed_at=old, balance_covers_through=old)
        report(store, queue_engine, **changes)
    with pytest.raises(CreditDenied):
        store.reserve(r)
    assert store.get_reservation(r.reservation_id) is None


def test_telemetry_replay_cannot_restore_old_balance(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine, balance=None)
    old = report(store, queue_engine, available_units=1000)
    report(store, queue_engine, available_units=0)
    with pytest.raises(CreditDenied, match="out_of_order"):
        store.record_telemetry(old)
    with pytest.raises(CreditDenied, match="balance_exhausted"):
        store.reserve(r)


def test_revocation_and_expiry_retain_existing_holds(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    store.reserve(r)
    store.revoke(p.authorization_id)
    store.revoke(p.authorization_id)
    with pytest.raises(CreditDenied):
        store.validate_reservation(r.reservation_id)
    assert store.get_reservation(r.reservation_id)
    renewed = p.model_copy(
        update={
            "revision": 2,
            "authorization_id": uuid4(),
            "expires_at": observed_now(queue_engine) + timedelta(seconds=5),
        }
    )
    store.approve(renewed)
    with patch("orchestrator.persistence.credits.database_now", return_value=renewed.expires_at):
        with pytest.raises(CreditDenied):
            store.reserve(
                r.model_copy(
                    update={
                        "authorization_revision": 2,
                        "authorization_id": renewed.authorization_id,
                    }
                )
            )
    assert store.get_reservation(r.reservation_id)


def test_final_settlement_is_atomic_idempotent_and_allowed_after_revocation(
    queue_engine: Engine,
) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    store.reserve(r)
    live = receipt(queue_engine, r, uuid4())
    with pytest.raises(CreditDenied, match="verified_exact_stop"):
        store.settle(live)
    ended = stop(queue_engine, r)
    store.revoke(p.authorization_id)
    request = receipt(queue_engine, r, ended.verification_id)
    result = store.settle(request)
    assert result.state == "settled" and store.settle(request) == result
    with pytest.raises(CreditConflict):
        store.settle(request.model_copy(update={"settlement_id": uuid4()}))
    with queue_engine.connect() as c:
        assert c.scalar(select(func.sum(credit_settlements.c.actual_units))) == 40
    assert store.get_reservation(r.reservation_id) is not None


def test_overrun_records_actual_cost_and_blocks_account(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    store.reserve(r)
    ended = stop(queue_engine, r)
    result = store.settle(receipt(queue_engine, r, ended.verification_id, 70))
    assert result.state == "overrun"
    with queue_engine.connect() as c:
        assert c.scalar(select(credit_accounts.c.blocked)) is True
    with pytest.raises(DBAPIError, match="cannot regress"):
        with queue_engine.begin() as c:
            c.execute(
                update(credit_accounts).values(blocked=False, version=credit_accounts.c.version + 1)
            )


def test_credit_permission_does_not_grant_exceptional_reasoning(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine, reasoning="max")
    with pytest.raises(AuthorizationDenied, match="exceptional_approval_required"):
        auth.check_attempt(r.identity)
    with pytest.raises(CreditDenied, match="not_authorized"):
        store.reserve(r)


@pytest.mark.parametrize(
    "table",
    [
        credit_accounts,
        credit_batches,
        credit_permissions,
        credit_observations,
        credit_reservations,
        credit_settlements,
    ],
)
def test_financial_history_cannot_be_erased(queue_engine: Engine, table: Any) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    store.reserve(r)
    ended = stop(queue_engine, r)
    store.settle(receipt(queue_engine, r, ended.verification_id))
    with pytest.raises(DBAPIError, match="append-only"):
        with queue_engine.begin() as c:
            c.execute(delete(table))


def test_downgrade_refuses_financial_history_loss(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    with pytest.raises(DBAPIError, match="empty financial history"):
        command.downgrade(Config("alembic.ini"), "0007")


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("batch_id", uuid4()),
        ("job_id", uuid4()),
        ("authorization_id", uuid4()),
        ("authorization_revision", 2),
        ("account_ref", "other_account"),
        ("unit", "other_unit"),
    ],
)
def test_reservation_scope_mismatch_cannot_allocate(
    queue_engine: Engine, field: str, value: object
) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    before = snapshot(queue_engine)
    with pytest.raises(CreditDenied):
        store.reserve(r.model_copy(update={field: value}))
    assert store.get_reservation(r.reservation_id) is None
    assert snapshot(queue_engine) == before


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("cap_units", True),
        ("cap_units", 0),
        ("cap_units", float("inf")),
        ("cap_units", -1),
        ("approved_by", "SUP"),
        ("enabled", 1),
        ("provider", "paid-api"),
        ("expires_at", "not-a-date"),
    ],
)
def test_invalid_runtime_permission_is_revalidated(
    queue_engine: Engine, field: str, value: object
) -> None:
    store, p, r, q, auth, m = prepared(queue_engine, enabled=None)
    with pytest.raises(ValidationError):
        store.approve(p.model_copy(update={field: value}))
    with queue_engine.connect() as c:
        assert c.scalar(select(func.count()).select_from(credit_permissions)) == 0


def test_disabled_permission_cannot_expand_manifest_scope_or_model(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine, enabled=None)
    wrong = p.model_copy(update={"tasks": (p.tasks[0].model_copy(update={"role": "SUP"}),)})
    with pytest.raises(CreditDenied, match="task_scope"):
        store.approve(wrong)
    wrong = p.model_copy(update={"manifest_hash": "f" * 64})
    with pytest.raises(CreditDenied, match="manifest_binding"):
        store.approve(wrong)


def test_financial_model_envelope_is_independent_and_enforced(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine, enabled=None)
    envelope = p.models[0].model_copy(update={"efforts": ("low",)})
    p = p.model_copy(update={"models": (envelope,), "enabled": True})
    store.approve(p)
    report(store, queue_engine)
    with pytest.raises(CreditDenied, match="model_scope"):
        store.reserve(r)


def test_settlement_history_cannot_be_rewritten_to_replenish_cap(queue_engine: Engine) -> None:
    store, p, r, q, auth, m = prepared(queue_engine)
    store.reserve(r)
    ended = stop(queue_engine, r)
    store.settle(receipt(queue_engine, r, ended.verification_id))
    with pytest.raises(DBAPIError, match="append-only"):
        with queue_engine.begin() as c:
            c.execute(update(credit_settlements).values(actual_units=0))
    with pytest.raises(DBAPIError, match="cannot reset"):
        with queue_engine.begin() as c:
            c.execute(update(credit_batches).values(current_revision=0))


def authorize_exceptional_credit_attempt(
    engine: Engine,
    auth: PostgresAuthorizationStore,
    m: ApprovedManifest,
    r: CreditReservationRequest,
    *,
    short_window: bool = False,
) -> ExceptionalApproval:
    with engine.connect() as c:
        a = AttemptRecord.model_validate(
            c.execute(select(attempts).where(attempts.c.attempt_id == r.identity.attempt_id))
            .mappings()
            .one()
        )
        j = JobRecord.model_validate(
            c.execute(select(jobs).where(jobs.c.job_id == r.job_id)).mappings().one()
        )
    e = exception(
        m, j, a, observed_now(engine), expires_at=a.deadline if short_window else j.expires_at
    )
    auth.approve_exception(e)
    assert auth.check_attempt(r.identity).exceptional_approval_id == e.approval_id
    return e


@pytest.mark.parametrize("effort", ["max", "ultra"])
def test_short_exceptional_window_and_exact_expiry_preserve_credit_hold(
    queue_engine: Engine,
    effort: str,
) -> None:
    # The existing approval contract requires attempt.deadline <= grant.deadline
    # <= grant.expires_at. Keep that stronger bound rather than weaken it to
    # manufacture an invalid approval; the grant still expires before funding.
    store, p, r, q, auth, m = prepared(
        queue_engine,
        reasoning=effort,
        time_budget_seconds=10,
    )
    e = authorize_exceptional_credit_attempt(queue_engine, auth, m, r, short_window=True)
    held = store.reserve(r)
    permit = store.validate_reservation(r.reservation_id)
    assert permit.evaluated_at < permit.valid_until == e.expires_at < p.expires_at
    assert permit.live_dispatch_enabled is False
    before = snapshot(queue_engine)
    with patch("orchestrator.persistence.credits.database_now", return_value=e.expires_at):
        with pytest.raises(CreditDenied):
            store.reserve(r)
        with pytest.raises(CreditDenied):
            store.validate_reservation(r.reservation_id)
    assert store.get_reservation(r.reservation_id) == held
    assert snapshot(queue_engine) == before
    auth.revoke(e.approval_id)
    with pytest.raises(CreditDenied, match="model_permission_revoked"):
        store.validate_reservation(r.reservation_id)
    assert store.get_reservation(r.reservation_id) == held


@pytest.mark.parametrize("effort", ["max", "ultra"])
def test_credit_permit_carries_independently_shorter_authorization_decision(
    queue_engine: Engine,
    effort: str,
) -> None:
    store, p, r, q, auth, m = prepared(queue_engine, reasoning=effort)
    authorize_exceptional_credit_attempt(queue_engine, auth, m, r)
    store.reserve(r)
    until = observed_now(queue_engine) + timedelta(seconds=5)

    def bounded(
        m: ApprovedManifest,
        j: JobRecord,
        a: AttemptRecord,
        now: datetime,
        e: ExceptionalApproval | None,
    ) -> AuthorizationDecision:
        # Exercise the decision boundary independently of today's redundant
        # deadline constraints, retaining every real authorization check first.
        decision = evaluate_authorization(m, j, a, now, e)
        assert until < decision.valid_until
        return decision.model_copy(update={"valid_until": until})

    with patch("orchestrator.persistence.credits.evaluate_authorization", side_effect=bounded):
        permit = store.validate_reservation(r.reservation_id)
    assert permit.evaluated_at < permit.valid_until == until
    assert permit.live_dispatch_enabled is False


@pytest.mark.parametrize("effort", ["max", "ultra"])
@pytest.mark.parametrize("operation", ["new", "replay", "validate"])
@pytest.mark.parametrize("boundary", ["exact", "elapsed"])
def test_authorization_expiry_during_credit_transaction_preserves_liabilities(
    queue_engine: Engine,
    effort: str,
    operation: str,
    boundary: str,
) -> None:
    store, p, r, q, auth, m = prepared(queue_engine, reasoning=effort)
    authorize_exceptional_credit_attempt(queue_engine, auth, m, r)
    held = store.reserve(r) if operation != "new" else None
    before = snapshot(queue_engine)
    with queue_engine.connect() as c:
        before_holds = list(c.execute(select(credit_reservations)).mappings())
    bound: list[datetime] = []
    capacity_done = False
    capacity = store._capacity

    def bounded(
        m: ApprovedManifest,
        j: JobRecord,
        a: AttemptRecord,
        now: datetime,
        e: ExceptionalApproval | None,
    ) -> AuthorizationDecision:
        decision = evaluate_authorization(m, j, a, now, e)
        bound.append(now + timedelta(milliseconds=100))
        assert bound[0] < decision.valid_until
        return decision.model_copy(update={"valid_until": bound[0]})

    def process(c: Connection, p: CreditPermission, t: CreditTelemetry, extra: int) -> None:
        nonlocal capacity_done
        capacity(c, p, t, extra)
        if boundary == "elapsed":
            # Actual PostgreSQL time crosses the bound after _guard, before the
            # final check; no mocked database clock or non-Postgres substitute.
            c.execute(
                text(
                    "SELECT pg_sleep(GREATEST(0.0, EXTRACT(EPOCH FROM "
                    "(CAST(:expiry AS timestamptz) - clock_timestamp()))) + 0.01)"
                ),
                {"expiry": bound[0]},
            )
            assert database_now(c) > bound[0]
        capacity_done = True

    def clock(c: Connection) -> datetime:
        # PostgreSQL supplies initial time. Pin only the final boundary to its
        # exact timestamp for deterministic equality coverage.
        return bound[0] if boundary == "exact" and capacity_done else database_now(c)

    with (
        patch("orchestrator.persistence.credits.evaluate_authorization", side_effect=bounded),
        patch.object(store, "_capacity", side_effect=process),
        patch("orchestrator.persistence.credits.database_now", side_effect=clock),
    ):
        with pytest.raises(CreditDenied, match="credit_authority_expired"):
            if operation == "validate":
                store.validate_reservation(r.reservation_id)
            else:
                store.reserve(r)
    assert store.get_reservation(r.reservation_id) == held
    assert snapshot(queue_engine) == before
    with queue_engine.connect() as c:
        assert list(c.execute(select(credit_reservations)).mappings()) == before_holds
        assert c.scalar(select(func.count()).select_from(credit_settlements)) == 0
