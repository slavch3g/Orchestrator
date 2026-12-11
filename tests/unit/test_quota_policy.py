from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import ValidationError

from orchestrator.application.quota import decide_quota
from orchestrator.domain.quota import QuotaContext, QuotaRejected, WindowConsumption
from orchestrator.domain.runner import QuotaSnapshot
from orchestrator.providers.codex import parse_quota
from tests.unit.test_codex_runner import quota

NOW = datetime(2026, 12, 10, 12, tzinfo=UTC)


def context(**changes: Any) -> QuotaContext:
    values: dict[str, Any] = dict(
        operation="dispatch",
        reservation="free",
        available_at=NOW - timedelta(seconds=1),
        deadline=NOW + timedelta(days=4),
    )
    values.update(changes)
    return QuotaContext(**values)


def telemetry(now: datetime = NOW, **changes: Any) -> QuotaSnapshot:
    snap = parse_quota(quota(now), now)
    return snap.model_copy(update=changes)


def bounds(snapshot: QuotaSnapshot, **changes: Any) -> tuple[WindowConsumption, ...]:
    values: dict[str, Any] = dict(unobserved_percent=1, requested_percent=1, granularity_percent=1)
    values.update(changes)
    return tuple(WindowConsumption(scope=w.scope, **values) for w in snapshot.windows)


def usage(s: QuotaSnapshot, primary: float = 10, weekly: float = 20) -> QuotaSnapshot:
    return s.model_copy(
        update={
            "windows": tuple(
                w.model_copy(
                    update={"used_percent": primary if w.scope.endswith("/primary") else weekly}
                )
                for w in s.windows
            )
        }
    )


def test_eligible_subscription_decision_is_bounded_and_never_metered() -> None:
    s = telemetry()
    d = decide_quota(context(), s, bounds(s), NOW)
    assert d.action == "dispatch" and d.reason == "eligible"
    assert d.valid_until == NOW + timedelta(seconds=30)
    assert d.funding_mode == "subscription" and d.metered_fallback is False


@pytest.mark.parametrize(
    ("used", "unseen", "requested", "granularity", "action"),
    [
        (96.99, 0, 0, 0, "dispatch"),
        (97, 0, 0, 0, "pause"),
        (100, 0, 0, 0, "pause"),
        (96.9, 0, 0, 0.1, "pause"),
        (96.8, 0, 0.1, 0.1, "pause"),
        (96.7, 0.1, 0.1, 0.1, "pause"),
        (96.69, 0.1, 0.1, 0.1, "dispatch"),
        (90, 4, 2, 1, "pause"),
    ],
)
@pytest.mark.parametrize("which", ["rolling", "weekly"])
def test_exact_reserve_and_inflight_rounding_boundaries(
    used: float, unseen: float, requested: float, granularity: float, action: str, which: str
) -> None:
    s = usage(
        telemetry(),
        primary=used if which == "rolling" else 10,
        weekly=used if which == "weekly" else 20,
    )
    d = decide_quota(
        context(),
        s,
        bounds(
            s,
            unobserved_percent=unseen,
            requested_percent=requested,
            granularity_percent=granularity,
        ),
        NOW,
    )
    assert d.action == action
    if action == "pause":
        assert d.reason == ("quota_exhausted" if used == 100 else "reserve_reached")
        assert d.resume_after == next(
            w.resets_at
            for w in s.windows
            if w.scope.endswith("/primary" if which == "rolling" else "/secondary")
        )


@pytest.mark.parametrize(
    ("age", "action"), [(29.999999, "dispatch"), (30, "pause"), (30.0001, "pause"), (-0.1, "pause")]
)
def test_telemetry_freshness_boundary(age: float, action: str) -> None:
    s = telemetry(NOW - timedelta(seconds=age))
    assert decide_quota(context(), s, bounds(s), NOW).action == action


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("complete", False, "telemetry_unknown"),
        ("complete", 1, "telemetry_invalid"),
        ("ordinary_usage_allowed", None, "subscription_unavailable"),
        ("ordinary_usage_allowed", False, "subscription_unavailable"),
        ("ordinary_usage_allowed", 1, "telemetry_invalid"),
        ("restriction", "provider restriction", "provider_restricted"),
        ("windows", (), "telemetry_unknown"),
    ],
)
def test_unknown_or_restricted_telemetry_fails_closed(
    field: str, value: object, reason: str
) -> None:
    s = telemetry().model_copy(update={field: value})
    d = decide_quota(context(), s, bounds(telemetry()), NOW)
    assert d.action == "pause" and d.reason == reason
    assert d.metered_fallback is False


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("used_percent", True),
        ("used_percent", float("nan")),
        ("used_percent", -1),
        ("duration_minutes", True),
        ("resets_at", NOW.replace(tzinfo=None)),
        ("scope", "unclassified"),
    ],
)
def test_malformed_runtime_windows_rejected(field: str, value: object) -> None:
    s = telemetry()
    s = s.model_copy(
        update={"windows": (s.windows[0].model_copy(update={field: value}), s.windows[1])}
    )
    assert decide_quota(context(), s, bounds(telemetry()), NOW).action == "pause"


@pytest.mark.parametrize(
    "change",
    [
        "rolling_duration",
        "weekly_duration",
        "missing_weekly",
        "duplicate",
        "extra_missing",
        "reset_past",
        "reset_distant",
    ],
)
def test_inconsistent_windows_rejected(change: str) -> None:
    s = telemetry()
    ws = list(s.windows)
    if change == "rolling_duration":
        ws[0] = ws[0].model_copy(update={"duration_minutes": 299})
    elif change == "weekly_duration":
        ws[1] = ws[1].model_copy(update={"duration_minutes": 10079})
    elif change == "missing_weekly":
        ws = ws[:1]
    elif change == "duplicate":
        ws.append(ws[0])
    elif change == "extra_missing":
        ws.append(ws[0].model_copy(update={"scope": "extra/primary"}))
    elif change == "reset_past":
        ws[0] = ws[0].model_copy(update={"resets_at": NOW})
    else:
        ws[0] = ws[0].model_copy(update={"resets_at": NOW + timedelta(hours=6)})
    s = s.model_copy(update={"windows": tuple(ws)})
    assert decide_quota(context(), s, bounds(s), NOW).reason == "windows_inconsistent"


def test_all_complete_provider_buckets_are_guarded() -> None:
    s = telemetry()
    s = s.model_copy(
        update={
            "windows": (
                *s.windows,
                s.windows[0].model_copy(update={"scope": "other/primary", "used_percent": 99}),
                s.windows[1].model_copy(update={"scope": "other/secondary"}),
            )
        }
    )
    assert decide_quota(context(), s, bounds(s), NOW).reason == "reserve_reached"


@pytest.mark.parametrize("change", ["missing", "partial", "duplicate", "extra", "invalid"])
def test_missing_or_unverified_consumption_is_not_zero(change: str) -> None:
    s = telemetry()
    b: Any = bounds(s)
    if change == "missing":
        b = None
    elif change == "partial":
        b = b[:1]
    elif change == "duplicate":
        b = (b[0], b[0])
    elif change == "extra":
        b = (*b, b[0].model_copy(update={"scope": "other/primary"}))
    else:
        b = (b[0].model_copy(update={"unobserved_percent": float("inf")}), b[1])
    assert decide_quota(context(), s, b, NOW).reason == "consumption_unknown"


def test_reset_never_invents_zero_usage_and_pause_barriers_survive_unknown_data() -> None:
    s = usage(telemetry(), primary=99, weekly=99)
    paused = decide_quota(context(), s, bounds(s), NOW)
    assert paused.resume_after == max(w.resets_at for w in s.windows)
    missing = decide_quota(context(prior=paused), None, None, NOW + timedelta(seconds=1))
    assert missing.resume_after == paused.resume_after
    fresh = telemetry(NOW + timedelta(minutes=1))
    assert (
        decide_quota(context(prior=missing), fresh, bounds(fresh), fresh.observed_at).reason
        == "awaiting_reset"
    )
    assert paused.resume_after
    later = paused.resume_after + timedelta(seconds=1)
    old = decide_quota(context(prior=paused), s, bounds(s), later)
    assert old.action == "pause"
    new = telemetry(later)
    resumed = decide_quota(context(prior=paused), new, bounds(new), later)
    assert resumed.action == "dispatch" and resumed.resume_after is None


def test_recent_pre_reset_sample_requires_post_reset_refresh() -> None:
    observed = NOW - timedelta(seconds=1)
    s = telemetry(observed)
    ws = (s.windows[0].model_copy(update={"resets_at": NOW}), s.windows[1])
    s = s.model_copy(update={"windows": ws})
    assert decide_quota(context(), s, bounds(s), NOW).reason == "reset_requires_refresh"


def test_out_of_order_and_pre_pause_observations_cannot_resume() -> None:
    s = telemetry()
    good = decide_quota(context(), s, bounds(s), NOW)
    old = telemetry(NOW - timedelta(seconds=1))
    assert (
        decide_quota(context(prior=good), old, bounds(old), NOW).reason == "telemetry_out_of_order"
    )
    paused = decide_quota(context(), None, None, NOW + timedelta(seconds=1))
    assert (
        decide_quota(context(prior=paused), s, bounds(s), NOW + timedelta(seconds=2)).reason
        == "refresh_required"
    )


@pytest.mark.parametrize(
    ("reservation", "operation", "action"),
    [
        ("free", "dispatch", "dispatch"),
        ("other", "dispatch", "defer"),
        ("self", "dispatch", "defer"),
        ("reconciling", "dispatch", "stop"),
        ("self", "continue", "dispatch"),
        ("other", "continue", "stop"),
        ("free", "continue", "stop"),
        ("reconciling", "continue", "stop"),
    ],
)
def test_reservations_cannot_be_bypassed(reservation: str, operation: str, action: str) -> None:
    s = telemetry()
    d = decide_quota(context(reservation=reservation, operation=operation), s, bounds(s), NOW)
    assert d.action == action and d.reconciliation_required == (action == "stop")


def test_active_quota_loss_requires_stop_and_checkpoint_reconciliation() -> None:
    d = decide_quota(context(operation="continue", reservation="self"), None, None, NOW)
    assert d.action == "stop" and d.reconciliation_required
    assert d.valid_until is None and d.metered_fallback is False


def test_deadline_and_availability_boundaries() -> None:
    s = telemetry()
    assert decide_quota(context(deadline=NOW), s, bounds(s), NOW).reason == "deadline_expired"
    assert (
        decide_quota(
            context(deadline=NOW, operation="continue", reservation="self"), s, bounds(s), NOW
        ).action
        == "stop"
    )
    assert (
        decide_quota(context(available_at=NOW + timedelta(seconds=1)), s, bounds(s), NOW).action
        == "defer"
    )
    assert decide_quota(
        context(deadline=NOW + timedelta(seconds=5)), s, bounds(s), NOW
    ).valid_until == NOW + timedelta(seconds=5)


def test_runtime_context_funding_and_invalid_clock_rejected() -> None:
    s = telemetry()
    for invalid in [
        context().model_copy(update={"funding_mode": "credits"}),
        context().model_copy(update={"operation": "launch"}),
        None,
    ]:
        with pytest.raises(QuotaRejected):
            decide_quota(invalid, s, bounds(s), NOW)  # type: ignore[arg-type]
    with pytest.raises(QuotaRejected):
        decide_quota(context(), s, bounds(s), NOW.replace(tzinfo=None))
    with pytest.raises(ValidationError):
        WindowConsumption(
            scope="x", unobserved_percent=True, requested_percent=0, granularity_percent=0
        )


def test_future_or_invalid_sample_cannot_poison_recovery_watermark() -> None:
    valid = telemetry()
    initial = decide_quota(context(), valid, bounds(valid), NOW)
    future = telemetry(NOW + timedelta(days=365))
    blocked = decide_quota(context(prior=initial), future, bounds(future), NOW)
    assert blocked.action == "pause" and blocked.reason == "telemetry_stale"
    assert blocked.observed_at == initial.observed_at
    fresh = telemetry(NOW + timedelta(seconds=1))
    assert (
        decide_quota(context(prior=blocked), fresh, bounds(fresh), fresh.observed_at).action
        == "dispatch"
    )


def test_known_clock_regression_cannot_make_old_data_fresh_again() -> None:
    old = telemetry(NOW - timedelta(seconds=20))
    previous = decide_quota(context(), old, bounds(old), NOW)
    rolled_back = NOW - timedelta(seconds=15)
    sample = telemetry(rolled_back)
    with pytest.raises(QuotaRejected, match="quota_clock_regressed"):
        decide_quota(context(prior=previous), sample, bounds(sample), rolled_back)
