"""Trusted internal founder/provider ports and inert credit accounting. No spending API."""

from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Connection, Engine, func, select, update
from sqlalchemy.dialects.postgresql import insert

from orchestrator.application.authorization import evaluate_authorization
from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDenied,
    ExceptionalApproval,
)
from orchestrator.domain.credits import (
    CreditConflict,
    CreditDenied,
    CreditPermission,
    CreditPermit,
    CreditReservation,
    CreditReservationRequest,
    CreditSettlement,
    CreditSettlementRequest,
    CreditTelemetry,
    CreditUnavailable,
)
from orchestrator.domain.jobs import AttemptRecord, JobRecord, QueueUnavailable
from orchestrator.persistence.authorization_tables import (
    authorized_attempts,
    batches,
    exceptional_approvals,
    manifests,
)
from orchestrator.persistence.credit_tables import (
    credit_accounts as accounts,
)
from orchestrator.persistence.credit_tables import (
    credit_batches as programs,
)
from orchestrator.persistence.credit_tables import (
    credit_observations as observations,
)
from orchestrator.persistence.credit_tables import (
    credit_permissions as permissions,
)
from orchestrator.persistence.credit_tables import (
    credit_reservations as reservations,
)
from orchestrator.persistence.credit_tables import (
    credit_settlements as settlements,
)
from orchestrator.persistence.queue_tables import attempts, execution_slot, jobs
from orchestrator.persistence.transactions import database_now, queue_transaction


class PostgresCreditStore:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    @staticmethod
    def _totals(
        c: Connection, *, batch_id: UUID | None = None, account_ref: str | None = None
    ) -> tuple[int, int]:
        joined = reservations.outerjoin(
            settlements, settlements.c.reservation_id == reservations.c.reservation_id
        )
        filters = []
        if batch_id is not None:
            filters.append(reservations.c.batch_id == batch_id)
        if account_ref is not None:
            filters.append(reservations.c.account_ref == account_ref)
        held = int(
            c.scalar(
                select(func.coalesce(func.sum(reservations.c.upper_bound_units), 0))
                .select_from(joined)
                .where(*filters, settlements.c.settlement_id.is_(None))
            )
            or 0
        )
        spent = int(
            c.scalar(
                select(func.coalesce(func.sum(settlements.c.actual_units), 0))
                .select_from(joined)
                .where(*filters)
            )
            or 0
        )
        return held, spent

    def approve(self, permission: CreditPermission) -> None:
        """Authenticated founder-control only. approved_by is provenance, not authentication."""
        p = CreditPermission.model_validate(permission.model_dump(warnings="none"))
        try:
            with queue_transaction(self._engine) as c:
                current = c.execute(
                    select(batches.c.current_revision)
                    .where(batches.c.batch_id == p.batch_id)
                    .with_for_update()
                ).scalar_one_or_none()
                row = (
                    c.execute(
                        select(manifests)
                        .where(
                            manifests.c.batch_id == p.batch_id,
                            manifests.c.revision == p.manifest_revision,
                        )
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                now = database_now(c)
                if current != p.manifest_revision or row is None or row["revoked_at"] is not None:
                    raise CreditDenied("batch_not_current")
                m = ApprovedManifest.model_validate(row["payload"])
                if m.digest != p.manifest_hash or row["manifest_hash"] != m.digest:
                    raise CreditDenied("manifest_binding")
                if (
                    not m.approved_at <= p.approved_at <= now
                    or p.expires_at > m.expires_at
                    or p.expires_at <= now
                    or p.not_before < m.not_before
                ):
                    raise CreditDenied("permission_window")
                for t in p.tasks:
                    task = next(
                        (
                            x
                            for x in m.tasks
                            if (x.issue_id, x.role, x.scope_hash)
                            == (t.issue_id, t.role, t.scope_hash)
                        ),
                        None,
                    )
                    if task is None:
                        raise CreditDenied("task_scope")
                    for envelope in p.models:
                        if not any(
                            x.model == envelope.model and set(envelope.efforts) <= set(x.efforts)
                            for x in task.models
                        ):
                            raise CreditDenied("model_envelope")
                c.execute(
                    insert(accounts)
                    .values(account_ref=p.account_ref, provider=p.provider, unit=p.unit)
                    .on_conflict_do_nothing()
                )
                account = (
                    c.execute(
                        select(accounts)
                        .where(accounts.c.account_ref == p.account_ref)
                        .with_for_update()
                    )
                    .mappings()
                    .one()
                )
                if (account["provider"], account["unit"]) != (p.provider, p.unit):
                    raise CreditDenied("account_unit_binding")
                c.execute(
                    insert(programs)
                    .values(batch_id=p.batch_id, account_ref=p.account_ref, current_revision=0)
                    .on_conflict_do_nothing()
                )
                program = (
                    c.execute(
                        select(programs).where(programs.c.batch_id == p.batch_id).with_for_update()
                    )
                    .mappings()
                    .one()
                )
                if (
                    program["account_ref"] != p.account_ref
                    or p.revision != program["current_revision"] + 1
                ):
                    raise CreditDenied("credit_revision_or_account")
                held, spent = self._totals(c, batch_id=p.batch_id)
                if p.enabled and held + spent > p.cap_units:
                    raise CreditDenied("cap_below_liabilities")
                c.execute(
                    insert(permissions).values(
                        batch_id=p.batch_id,
                        revision=p.revision,
                        authorization_id=p.authorization_id,
                        payload=p.model_dump(mode="json"),
                    )
                )
                c.execute(
                    update(programs)
                    .where(programs.c.batch_id == p.batch_id)
                    .values(current_revision=p.revision)
                )
        except QueueUnavailable:
            raise CreditUnavailable("permission_write_unknown") from None

    def revoke(self, authorization_id: UUID) -> None:
        if not isinstance(authorization_id, UUID):
            raise CreditDenied("invalid_authorization_id")
        try:
            with queue_transaction(self._engine) as c:
                row = (
                    c.execute(
                        select(permissions)
                        .where(permissions.c.authorization_id == authorization_id)
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                if row is None:
                    raise CreditDenied("permission_missing")
                if row["revoked_at"] is None:
                    c.execute(
                        update(permissions)
                        .where(permissions.c.authorization_id == authorization_id)
                        .values(revoked_at=database_now(c))
                    )
        except QueueUnavailable:
            raise CreditUnavailable("revocation_unknown") from None

    def record_telemetry(self, telemetry: CreditTelemetry) -> None:
        """Trusted provider port; deterministic fixtures do not verify live capability."""
        t = CreditTelemetry.model_validate(telemetry.model_dump(warnings="none"))
        denial = None
        try:
            with queue_transaction(self._engine) as c:
                a = (
                    c.execute(
                        select(accounts)
                        .where(accounts.c.account_ref == t.account_ref)
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                if a is None or (a["provider"], a["unit"]) != (t.provider, t.unit):
                    raise CreditDenied("account_not_approved")
                now = database_now(c)
                previous = (
                    CreditTelemetry.model_validate(a["latest_payload"])
                    if a["latest_payload"]
                    else None
                )
                same = (
                    c.execute(
                        select(observations).where(
                            observations.c.observation_id == t.observation_id
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                at_time = (
                    c.execute(
                        select(observations).where(
                            observations.c.account_ref == t.account_ref,
                            observations.c.observed_at == t.observed_at,
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                if (
                    t.observed_at > now
                    or (same is not None and same["payload"] != t.model_dump(mode="json"))
                    or (at_time is not None and at_time["payload"] != t.model_dump(mode="json"))
                ):
                    denial = "telemetry_conflict_or_future"
                    c.execute(
                        update(accounts)
                        .where(accounts.c.account_ref == t.account_ref)
                        .values(
                            version=a["version"] + 1,
                            refresh_after=max(now, a["refresh_after"])
                            if a["refresh_after"]
                            else now,
                        )
                    )
                elif previous is not None and t.observed_at < previous.observed_at:
                    denial = "telemetry_out_of_order"
                else:
                    if same is None:
                        c.execute(
                            insert(observations).values(
                                observation_id=t.observation_id,
                                account_ref=t.account_ref,
                                observed_at=t.observed_at,
                                payload=t.model_dump(mode="json"),
                            )
                        )
                    if previous is None or t.observed_at > previous.observed_at:
                        refresh = (
                            a["refresh_after"]
                            if a["refresh_after"] and t.observed_at <= a["refresh_after"]
                            else None
                        )
                        c.execute(
                            update(accounts)
                            .where(accounts.c.account_ref == t.account_ref)
                            .values(
                                version=a["version"] + 1,
                                latest_payload=t.model_dump(mode="json"),
                                refresh_after=refresh,
                            )
                        )
            if denial:
                raise CreditDenied(denial)
        except QueueUnavailable:
            raise CreditUnavailable("telemetry_write_unknown") from None

    @staticmethod
    def _funding(a: Mapping[str, Any], now: datetime) -> CreditTelemetry:
        if a["blocked"]:
            raise CreditDenied("account_reconciliation_required")
        if a["latest_payload"] is None:
            raise CreditDenied("telemetry_missing")
        t = CreditTelemetry.model_validate(a["latest_payload"])
        if (t.account_ref, t.provider, t.unit) != (a["account_ref"], a["provider"], a["unit"]):
            raise CreditDenied("telemetry_account_binding")
        if not 0 <= (now - t.observed_at).total_seconds() < 30:
            raise CreditDenied("telemetry_stale")
        if a["refresh_after"] and t.observed_at <= a["refresh_after"]:
            raise CreditDenied("telemetry_refresh_required")
        flags = t.capability
        if not all(
            (
                flags.purchased_credits_distinct,
                flags.balance_verified,
                flags.conservative_bounds_verified,
                flags.final_usage_verified,
            )
        ):
            raise CreditDenied("funding_capability_unsupported")
        if any(
            x is None
            for x in (
                t.available_units,
                t.unobserved_external_units,
                t.granularity_units,
                t.balance_covers_through,
            )
        ):
            raise CreditDenied("telemetry_incomplete")
        return t

    def _guard(
        self, c: Connection, r: CreditReservationRequest
    ) -> tuple[CreditPermission, CreditTelemetry, AttemptRecord, ApprovedManifest]:
        slot = (
            c.execute(select(execution_slot).where(execution_slot.c.slot_id == 1).with_for_update())
            .mappings()
            .one()
        )
        raw = (
            c.execute(select(attempts).where(attempts.c.attempt_id == r.identity.attempt_id))
            .mappings()
            .one_or_none()
        )
        a = AttemptRecord.model_validate(raw) if raw else None
        if (
            a is None
            or a.job_id != r.job_id
            or a.identity != r.identity
            or slot["active_attempt_id"] != a.attempt_id
            or slot["fencing_token"] != a.fencing_token
        ):
            raise CreditDenied("stale_owner")
        j = JobRecord.model_validate(
            c.execute(select(jobs).where(jobs.c.job_id == a.job_id)).mappings().one()
        )
        if j.batch_id != r.batch_id:
            raise CreditDenied("batch_scope")
        revision = c.execute(
            select(batches.c.current_revision)
            .where(batches.c.batch_id == j.batch_id)
            .with_for_update()
        ).scalar_one_or_none()
        row = (
            c.execute(
                select(manifests)
                .where(
                    manifests.c.batch_id == j.batch_id, manifests.c.revision == j.manifest_revision
                )
                .with_for_update()
            )
            .mappings()
            .one_or_none()
        )
        if revision != j.manifest_revision or row is None or row["revoked_at"] is not None:
            raise CreditDenied("batch_not_current")
        m = ApprovedManifest.model_validate(row["payload"])
        if m.digest != row["manifest_hash"]:
            raise CreditDenied("manifest_integrity")
        proof = (
            c.execute(
                select(authorized_attempts).where(authorized_attempts.c.attempt_id == a.attempt_id)
            )
            .mappings()
            .one_or_none()
        )
        if proof is None or (
            proof["batch_id"],
            proof["revision"],
            proof["issue_id"],
            proof["role"],
        ) != (j.batch_id, j.manifest_revision, j.issue_id, j.role):
            raise CreditDenied("attempt_not_authorized")
        exceptional = (
            c.execute(
                select(exceptional_approvals)
                .where(exceptional_approvals.c.attempt_id == a.attempt_id)
                .with_for_update()
            )
            .mappings()
            .one_or_none()
        )
        if exceptional and exceptional["revoked_at"] is not None:
            raise CreditDenied("model_permission_revoked")
        e = ExceptionalApproval.model_validate(exceptional["payload"]) if exceptional else None
        now = database_now(c)
        evaluate_authorization(m, j, a, now, e)
        account = dict(
            c.execute(
                select(accounts).where(accounts.c.account_ref == r.account_ref).with_for_update()
            )
            .mappings()
            .one_or_none()
            or {}
        )
        if not account:
            raise CreditDenied("credits_disabled")
        program = (
            c.execute(select(programs).where(programs.c.batch_id == r.batch_id).with_for_update())
            .mappings()
            .one_or_none()
        )
        if program is None:
            raise CreditDenied("credits_disabled")
        row = (
            c.execute(
                select(permissions)
                .where(
                    permissions.c.batch_id == r.batch_id,
                    permissions.c.revision == r.authorization_revision,
                )
                .with_for_update()
            )
            .mappings()
            .one_or_none()
        )
        if (
            row is None
            or program["current_revision"] != r.authorization_revision
            or row["revoked_at"] is not None
        ):
            raise CreditDenied("credit_permission_not_current")
        p = CreditPermission.model_validate(row["payload"])
        if (p.batch_id, p.revision, row["authorization_id"]) != (
            r.batch_id,
            r.authorization_revision,
            r.authorization_id,
        ):
            raise CreditDenied("credit_scope")
        if not p.enabled:
            raise CreditDenied("credits_disabled")
        if (p.authorization_id, p.account_ref, p.unit, p.manifest_revision, p.manifest_hash) != (
            r.authorization_id,
            r.account_ref,
            r.unit,
            j.manifest_revision,
            j.manifest_hash,
        ):
            raise CreditDenied("credit_scope")
        if (account["provider"], account["unit"], program["account_ref"]) != (
            p.provider,
            p.unit,
            p.account_ref,
        ):
            raise CreditDenied("account_scope")
        if not p.approved_at <= now or not p.not_before <= now < p.expires_at:
            raise CreditDenied("credit_permission_expired")
        if not any(
            (t.issue_id, t.role, t.scope_hash) == (j.issue_id, j.role, j.scope_hash)
            for t in p.tasks
        ):
            raise CreditDenied("task_scope")
        if not any(x.model == j.model and j.reasoning in x.efforts for x in p.models):
            raise CreditDenied("model_scope")
        return p, self._funding(account, now), a, m

    def _capacity(
        self, c: Connection, p: CreditPermission, t: CreditTelemetry, additional: int
    ) -> None:
        held, spent = self._totals(c, batch_id=p.batch_id)
        if held + spent + additional > p.cap_units:
            raise CreditDenied("credit_cap_exhausted")
        account_held, _ = self._totals(c, account_ref=p.account_ref)
        unreflected = int(
            c.scalar(
                select(func.coalesce(func.sum(settlements.c.actual_units), 0))
                .select_from(
                    reservations.join(
                        settlements, settlements.c.reservation_id == reservations.c.reservation_id
                    )
                )
                .where(
                    reservations.c.account_ref == p.account_ref,
                    settlements.c.recorded_at > t.balance_covers_through,
                )
            )
            or 0
        )
        assert (
            t.available_units is not None
            and t.unobserved_external_units is not None
            and t.granularity_units is not None
        )
        if (
            account_held
            + unreflected
            + t.unobserved_external_units
            + t.granularity_units
            + additional
            > t.available_units
        ):
            raise CreditDenied("provider_balance_exhausted")

    def reserve(self, request: CreditReservationRequest) -> CreditReservation:
        r = CreditReservationRequest.model_validate(request.model_dump(warnings="none"))
        try:
            with queue_transaction(self._engine) as c:
                p, t, a, m = self._guard(c, r)
                previous = (
                    c.execute(
                        select(reservations).where(
                            reservations.c.reservation_id == r.reservation_id
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                if previous:
                    record = CreditReservation(
                        request=CreditReservationRequest.model_validate(previous["payload"]),
                        recorded_at=previous["recorded_at"],
                    )
                    if record.request != r:
                        raise CreditConflict("reservation_id_conflict")
                    if c.scalar(
                        select(settlements.c.settlement_id).where(
                            settlements.c.reservation_id == r.reservation_id
                        )
                    ):
                        raise CreditDenied("reservation_already_settled")
                    self._capacity(c, p, t, 0)
                else:
                    if c.scalar(
                        select(reservations.c.reservation_id).where(
                            reservations.c.attempt_id == a.attempt_id
                        )
                    ):
                        raise CreditConflict("attempt_already_reserved")
                    self._capacity(c, p, t, r.upper_bound_units)
                    recorded = database_now(c)
                    c.execute(
                        insert(reservations).values(
                            reservation_id=r.reservation_id,
                            attempt_id=a.attempt_id,
                            batch_id=r.batch_id,
                            authorization_revision=r.authorization_revision,
                            account_ref=r.account_ref,
                            upper_bound_units=r.upper_bound_units,
                            payload=r.model_dump(mode="json"),
                            recorded_at=recorded,
                        )
                    )
                    record = CreditReservation(request=r, recorded_at=recorded)
                if database_now(c) >= min(
                    p.expires_at,
                    t.observed_at + timedelta(seconds=30),
                    a.deadline,
                    a.lease_expires_at,
                    m.expires_at,
                ):
                    raise CreditDenied("credit_authority_expired_during_write")
            return record
        except QueueUnavailable:
            raise CreditUnavailable("reservation_commit_unknown_recover_exact_id") from None
        except (ValidationError, AuthorizationDenied):
            raise CreditDenied("authorization_invalid") from None

    def get_reservation(self, reservation_id: UUID) -> CreditReservation | None:
        try:
            with queue_transaction(self._engine) as c:
                row = (
                    c.execute(
                        select(reservations).where(reservations.c.reservation_id == reservation_id)
                    )
                    .mappings()
                    .one_or_none()
                )
                return (
                    CreditReservation(
                        request=CreditReservationRequest.model_validate(row["payload"]),
                        recorded_at=row["recorded_at"],
                    )
                    if row
                    else None
                )
        except QueueUnavailable:
            raise CreditUnavailable("reservation_unavailable") from None

    def validate_reservation(self, reservation_id: UUID) -> CreditPermit:
        record = self.get_reservation(reservation_id)
        if record is None:
            raise CreditDenied("reservation_missing")
        try:
            with queue_transaction(self._engine) as c:
                p, t, a, m = self._guard(c, record.request)
                if c.scalar(
                    select(settlements.c.settlement_id).where(
                        settlements.c.reservation_id == reservation_id
                    )
                ):
                    raise CreditDenied("reservation_already_settled")
                self._capacity(c, p, t, 0)
                now = database_now(c)
                until = min(
                    p.expires_at,
                    t.observed_at + timedelta(seconds=30),
                    a.deadline,
                    a.lease_expires_at,
                    m.expires_at,
                )
                if now >= until:
                    raise CreditDenied("credit_authority_expired")
                result = CreditPermit(
                    reservation_id=reservation_id,
                    authorization_id=p.authorization_id,
                    evaluated_at=now,
                    valid_until=until,
                )
            return result
        except QueueUnavailable:
            raise CreditUnavailable("credit_validation_unavailable") from None
        except (ValidationError, AuthorizationDenied):
            raise CreditDenied("authorization_invalid") from None

    def settle(self, request: CreditSettlementRequest) -> CreditSettlement:
        r = CreditSettlementRequest.model_validate(request.model_dump(warnings="none"))
        u = r.usage
        try:
            with queue_transaction(self._engine) as c:
                raw = (
                    c.execute(
                        select(reservations).where(
                            reservations.c.reservation_id == u.reservation_id
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                if raw is None:
                    raise CreditDenied("reservation_missing")
                held = CreditReservationRequest.model_validate(raw["payload"])
                account = (
                    c.execute(
                        select(accounts)
                        .where(accounts.c.account_ref == held.account_ref)
                        .with_for_update()
                    )
                    .mappings()
                    .one()
                )
                c.execute(
                    select(programs).where(programs.c.batch_id == held.batch_id).with_for_update()
                ).one()
                old = (
                    c.execute(
                        select(settlements).where(settlements.c.settlement_id == r.settlement_id)
                    )
                    .mappings()
                    .one_or_none()
                )
                if old:
                    result = CreditSettlement(
                        request=CreditSettlementRequest.model_validate(old["payload"]),
                        recorded_at=old["recorded_at"],
                        state=old["state"],
                    )
                    if result.request != r:
                        raise CreditConflict("settlement_id_conflict")
                    return result
                if c.scalar(
                    select(settlements.c.settlement_id).where(
                        settlements.c.reservation_id == u.reservation_id
                    )
                ):
                    raise CreditConflict("reservation_already_settled")
                if (u.account_ref, u.unit, u.identity) != (
                    held.account_ref,
                    held.unit,
                    held.identity,
                ) or not u.final_usage_verified:
                    raise CreditDenied("final_usage_not_verified")
                attempt = AttemptRecord.model_validate(
                    c.execute(
                        select(attempts).where(attempts.c.attempt_id == held.identity.attempt_id)
                    )
                    .mappings()
                    .one()
                )
                now = database_now(c)
                if (
                    attempt.identity != u.identity
                    or attempt.state in {"leased", "running", "reconciling"}
                    or attempt.verification_id != u.verification_id
                    or attempt.stop_verification is None
                    or attempt.stop_verification.identity != u.identity
                    or attempt.stop_verification.verification_id != u.verification_id
                    or attempt.ended_at is None
                    or not attempt.ended_at <= u.observed_at <= now
                ):
                    raise CreditDenied("verified_exact_stop_required")
                state = "overrun" if u.actual_units > held.upper_bound_units else "settled"
                c.execute(
                    insert(settlements).values(
                        settlement_id=r.settlement_id,
                        reservation_id=u.reservation_id,
                        actual_units=u.actual_units,
                        payload=r.model_dump(mode="json"),
                        recorded_at=now,
                        state=state,
                    )
                )
                if state == "overrun":
                    c.execute(
                        update(accounts)
                        .where(accounts.c.account_ref == held.account_ref)
                        .values(blocked=True, version=account["version"] + 1)
                    )
                result = CreditSettlement(request=r, recorded_at=now, state=state)
            return result
        except QueueUnavailable:
            raise CreditUnavailable("settlement_commit_unknown_recover_exact_id") from None
