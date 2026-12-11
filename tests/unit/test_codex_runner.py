import asyncio
import json
import subprocess
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError

from orchestrator.domain.runner import ExecutionRequest, Outcome
from orchestrator.providers.codex import CodexAdapter, _Attempt, parse_quota, quota_block_reason
from orchestrator.providers.codex_transport import (
    READ_PROFILE,
    VALIDATED_CODEX_VERSION,
    WRITE_PROFILE,
    ProviderError,
    safe_environment,
)

JsonObject = dict[str, Any]
MODEL = "test-subscription-model"


class RunnerHarness(CodexAdapter):
    """Exercise dormant LLM-10 lifecycle beneath the production funding gate.

    This fake-transport-only harness is never exported by application code.
    Production start/resume denial is tested in test_codex_funding.py.
    """

    def _guard_funding(self, state: _Attempt) -> None:
        pass


class TestClock:
    __test__ = False

    def __init__(self) -> None:
        self.wall = datetime.now(UTC)
        self.mono = 100.0

    def utcnow(self) -> datetime:
        return self.wall

    def monotonic(self) -> float:
        return self.mono


def quota(now: datetime) -> JsonObject:
    limits = {
        "limitId": "codex",
        "spendControlReached": False,
        "rateLimitReachedType": None,
        "primary": {
            "usedPercent": 10,
            "windowDurationMins": 300,
            "resetsAt": int((now + timedelta(hours=2)).timestamp()),
        },
        "secondary": {
            "usedPercent": 20,
            "windowDurationMins": 10080,
            "resetsAt": int((now + timedelta(days=2)).timestamp()),
        },
    }
    return {
        "ordinaryUsageAllowed": True,
        "rateLimits": limits,
        "rateLimitsByLimitId": {"codex": limits},
    }


class FakeTransport:
    def __init__(self, now: datetime) -> None:
        self.quota = quota(now)
        self.account: JsonObject = {
            "type": "chatgpt",
            "planType": "plus",
            "email": "synthetic@example.invalid",
        }
        self.version = VALIDATED_CODEX_VERSION
        self.metadata: JsonObject = {"model": MODEL, "reasoningEffort": "low"}
        self.payload: JsonObject = {
            "status": "completed",
            "summary": "synthetic result",
            "evidence": [],
            "checkpoint": None,
        }
        self.terminal_status = "completed"
        self.auto_complete = True
        self.stop_confirmed = True
        self.interrupt_ack = True
        self.closed = False
        self.calls: list[tuple[str, JsonObject]] = []
        self.events: asyncio.Queue[JsonObject] = asyncio.Queue()
        self.started = asyncio.Event()
        self.on_thread: Callable[[], None] | None = None
        self.on_event: Callable[[], None] | None = None
        self.pre_events: list[JsonObject] = []
        self.resume_active = False
        self.raise_on: str | None = None

    async def open(self) -> str:
        return self.version

    def terminal(self, status: str) -> JsonObject:
        return {
            "method": "turn/completed",
            "params": {
                "threadId": "thread-A",
                "turn": {"id": "turn-A", "status": status},
            },
        }

    async def request(self, method: str, params: JsonObject | None = None) -> JsonObject:
        self.calls.append((method, params or {}))
        if self.raise_on == method:
            raise ProviderError("rpc_rejected")
        if method == "account/read":
            return {"account": self.account}
        if method == "account/rateLimits/read":
            return self.quota
        if method == "model/list":
            return {
                "data": [
                    {"model": MODEL, "supportedReasoningEfforts": [{"reasoningEffort": "low"}]}
                ]
            }
        if method == "permissionProfile/list":
            return {
                "data": [
                    {"id": READ_PROFILE, "allowed": True},
                    {"id": WRITE_PROFILE, "allowed": True},
                ]
            }
        if method in {"thread/start", "thread/resume"}:
            if self.on_thread:
                self.on_thread()
            return {
                "thread": {
                    "id": "thread-A",
                    "status": {"type": "active" if self.resume_active else "idle"},
                },
                "modelProvider": "openai",
                "approvalPolicy": "never",
                "cwd": (params or {}).get("cwd"),
                "activePermissionProfile": {"id": (params or {}).get("permissions")},
                **self.metadata,
            }
        if method == "turn/start":
            self.started.set()
            self.events.put_nowait(
                {
                    "method": "turn/started",
                    "params": {
                        "threadId": "thread-A",
                        "turn": {"id": "turn-A", "status": "inProgress"},
                    },
                }
            )
            for event in self.pre_events:
                self.events.put_nowait(event)
            if self.auto_complete:
                self.events.put_nowait(
                    {
                        "method": "item/completed",
                        "params": {
                            "threadId": "thread-A",
                            "turnId": "turn-A",
                            "item": {
                                "type": "agentMessage",
                                "text": json.dumps(self.payload),
                            },
                        },
                    }
                )
                self.events.put_nowait(self.terminal(self.terminal_status))
            return {"turn": {"id": "turn-A"}}
        if method == "turn/interrupt":
            if self.interrupt_ack:
                self.events.put_nowait(self.terminal("interrupted"))
            return {}
        raise AssertionError(f"unexpected RPC {method}")

    async def next_event(self) -> JsonObject:
        event = await self.events.get()
        if self.on_event:
            callback, self.on_event = self.on_event, None
            callback()
        return event

    def abort(self) -> None:
        self.closed = True

    def confirm_stopped(self) -> bool:
        return self.closed and self.stop_confirmed

    async def close(
        self, grace_seconds: float = 0.25, *, deadline_monotonic: float | None = None
    ) -> bool:
        self.closed = True
        return self.stop_confirmed


@pytest.fixture
def request_factory() -> Callable[..., ExecutionRequest]:
    root = Path(__file__).parents[2]
    sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()

    def make(**updates: Any) -> ExecutionRequest:
        values: JsonObject = {
            "attempt_id": uuid4(),
            "role": "DEV",
            "issue_id": "LLM-10",
            "base_sha": sha,
            "worktree": root,
            "instructions": "Return a synthetic result; do not use tools.",
            "model": MODEL,
            "reasoning": "low",
            "deadline": datetime.now(UTC) + timedelta(seconds=60),
            "time_budget_seconds": 60,
        }
        values.update(updates)
        return ExecutionRequest(**values)

    return make


def test_success_timing_metadata_and_allowlisted_events(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        clock = TestClock()
        transport = FakeTransport(clock.utcnow())
        transport.payload["handoff"] = {"verdict": "INCOMPLETE", "evidence": ["actual output"]}

        def jump_wall_clock() -> None:
            clock.mono += 4.25
            clock.wall -= timedelta(seconds=100)

        transport.on_event = jump_wall_clock
        adapter = RunnerHarness(lambda: transport, clock)
        request = request_factory()
        handle = await adapter.start(request)
        assert await adapter.start(request) is handle  # no duplicate dispatch
        result = await adapter.collect_result(handle)
        events = [event async for event in adapter.stream_events(handle)]
        assert result.outcome == Outcome.SUCCEEDED
        assert result.attempt_id == request.attempt_id
        assert result.elapsed_seconds == 4.25
        assert result.ended_at < result.started_at  # UTC adjustment cannot corrupt elapsed time
        assert result.metadata.reported_model == MODEL
        assert result.metadata.reported_reasoning == "low"
        assert result.metadata.source == "thread/start"
        assert result.payload and result.payload.summary == "synthetic result"
        assert result.payload.handoff == transport.payload["handoff"]
        assert result.checkpoint and not result.checkpoint.requires_reconciliation
        assert transport.closed and result.process_stopped
        assert events[0].kind == "attempt_started" and events[-1].kind == "attempt_finished"
        serialized = json.dumps([event.model_dump(mode="json") for event in events])
        assert "synthetic result" not in serialized
        params = dict(transport.calls)["turn/start"]
        prompt = params["input"][0]["text"]
        assert str(request.attempt_id) in prompt and "Hard UTC deadline" in prompt
        assert params["permissions"] == READ_PROFILE
        assert "sandboxPolicy" not in params
        assert params["approvalPolicy"] == "never"
        assert sum(name == "turn/start" for name, _ in transport.calls) == 1

    asyncio.run(verify())


@pytest.mark.parametrize("metadata", [{}, {"model": None, "reasoningEffort": None}])
def test_unknown_reported_metadata_is_not_fabricated(
    request_factory: Callable[..., ExecutionRequest],
    metadata: JsonObject,
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.metadata = metadata
        adapter = RunnerHarness(lambda: transport)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == Outcome.SUCCEEDED
        assert result.metadata.requested_model == MODEL
        assert result.metadata.reported_model is None
        assert result.metadata.reported_reasoning is None

    asyncio.run(verify())


@pytest.mark.parametrize("auth", ["apiKey", "unknown", "amazonBedrock"])
def test_non_subscription_auth_never_dispatches(
    request_factory: Callable[..., ExecutionRequest],
    auth: str,
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.account = {"type": auth}
        adapter = RunnerHarness(lambda: transport)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == Outcome.BLOCKED
        assert result.error_code == "subscription_auth_required"
        assert "turn/start" not in dict(transport.calls)

    asyncio.run(verify())


@pytest.mark.parametrize(
    "change,code",
    [
        ("missing", "quota_unknown"),
        ("secondary", "quota_unknown"),
        ("reserve", "quota_reserve_reached"),
        ("ordinary", "included_usage_unavailable"),
        ("reset", "quota_reset_requires_refresh"),
        ("restriction", "provider_quota_restriction"),
        ("malformed", "quota_unknown"),
        ("spend_unknown", "quota_unknown"),
    ],
)
def test_quota_restrictions_fail_closed_before_dispatch(
    request_factory: Callable[..., ExecutionRequest],
    change: str,
    code: str,
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        limits = transport.quota["rateLimits"]
        if change == "missing":
            transport.quota = {}
        elif change == "secondary":
            limits["secondary"] = None
        elif change == "reserve":
            limits["secondary"]["usedPercent"] = 97
        elif change == "ordinary":
            transport.quota["ordinaryUsageAllowed"] = None
        elif change == "reset":
            limits["primary"]["resetsAt"] = 1
        elif change == "restriction":
            limits["rateLimitReachedType"] = "rate_limit_reached"
        elif change == "spend_unknown":
            limits["spendControlReached"] = None
        elif change == "malformed":
            limits["primary"]["usedPercent"] = -1
        adapter = RunnerHarness(lambda: transport)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == Outcome.BLOCKED
        assert result.error_code == code
        assert "turn/start" not in dict(transport.calls)
        assert transport.closed

    asyncio.run(verify())


def test_quota_stales_during_setup(request_factory: Callable[..., ExecutionRequest]) -> None:
    async def verify() -> None:
        clock = TestClock()
        transport = FakeTransport(clock.utcnow())
        transport.on_thread = lambda: setattr(clock, "mono", clock.mono + 31)
        adapter = RunnerHarness(lambda: transport, clock)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.error_code == "quota_stale"
        assert "turn/start" not in dict(transport.calls)

    asyncio.run(verify())


@pytest.mark.parametrize("failure", ["turn", "output", "payload_failed", "checkpoint"])
def test_failure_and_incomplete_output_never_succeed(
    request_factory: Callable[..., ExecutionRequest],
    failure: str,
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        if failure == "turn":
            transport.terminal_status = "failed"
        elif failure == "output":
            transport.payload = {"unexpected": "not the schema"}
        elif failure == "payload_failed":
            transport.payload["status"] = "failed"
        else:
            transport.payload["status"] = "checkpoint"
        adapter = RunnerHarness(lambda: transport)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == (
            Outcome.INTERRUPTED if failure == "checkpoint" else Outcome.FAILED
        )
        assert result.process_stopped

    asyncio.run(verify())


def test_cancellation_and_new_attempt_session_recovery(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.auto_complete = False
        adapter = RunnerHarness(lambda: transport)
        request = request_factory()
        handle = await adapter.start(request)
        with pytest.raises(ProviderError, match="execution_slot_unavailable"):
            await adapter.start(request_factory())
        await transport.started.wait()
        await adapter.interrupt(handle)
        result = await adapter.collect_result(handle)
        assert result.outcome == Outcome.CANCELLED
        assert result.checkpoint and not result.checkpoint.requires_reconciliation
        assert "turn/interrupt" in dict(transport.calls)
        restored = type(result.checkpoint).model_validate_json(result.checkpoint.model_dump_json())
        second = FakeTransport(datetime.now(UTC))
        recovered_adapter = RunnerHarness(lambda: second)
        resumed = await recovered_adapter.resume(restored, request_factory())
        resumed_result = await recovered_adapter.collect_result(resumed)
        assert resumed_result.outcome == Outcome.SUCCEEDED
        assert "thread/resume" in dict(second.calls)
        assert "thread/start" not in dict(second.calls)
        assert result.attempt_id != resumed_result.attempt_id
        with pytest.raises(ProviderError, match="checkpoint_reconciliation_required"):
            await recovered_adapter.resume(restored, request_factory(base_sha="0" * 40))

    asyncio.run(verify())


@pytest.mark.parametrize("ack", [True, False])
def test_hard_timeout_preserves_checkpoint_and_requires_reconciliation_when_uncertain(
    request_factory: Callable[..., ExecutionRequest],
    ack: bool,
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.auto_complete, transport.interrupt_ack = False, ack
        adapter = RunnerHarness(lambda: transport)
        result = await adapter.collect_result(
            await adapter.start(request_factory(time_budget_seconds=0.15))
        )
        assert result.outcome == Outcome.TIMED_OUT
        assert result.checkpoint and result.checkpoint.requires_reconciliation == (not ack)
        assert result.process_stopped
        assert 0.1 < result.elapsed_seconds < 0.20
        assert result.deadline_overrun_seconds < 0.05
        if not ack:
            with pytest.raises(ProviderError, match="execution_slot_unavailable"):
                await adapter.start(request_factory())
            with pytest.raises(ProviderError, match="checkpoint_reconciliation_required"):
                await adapter.resume(result.checkpoint, request_factory())

    asyncio.run(verify())


def test_unconfirmed_stop_prevents_next_dispatch(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.stop_confirmed = False
        adapter = RunnerHarness(lambda: transport)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == Outcome.INTERRUPTED
        assert result.error_code == "process_stop_unconfirmed"
        with pytest.raises(ProviderError, match="execution_slot_unavailable"):
            await adapter.start(request_factory())

    asyncio.run(verify())


@pytest.mark.parametrize("event_kind", ["unrelated", "item"])
@pytest.mark.parametrize("restriction", ["included", "reserve"])
def test_continuous_events_cannot_starve_quota_refresh(
    request_factory: Callable[..., ExecutionRequest], event_kind: str, restriction: str
) -> None:
    async def verify() -> None:
        clock = TestClock()

        class FloodTransport(FakeTransport):
            async def next_event(self) -> JsonObject:
                event = await super().next_event()
                if event["method"] == "item/started":
                    clock.mono += 1
                    if clock.mono >= 103:
                        if restriction == "included":
                            self.quota["ordinaryUsageAllowed"] = False
                        else:
                            self.quota["rateLimits"]["primary"]["usedPercent"] = 97
                return event

        transport = FloodTransport(clock.utcnow())
        transport.pre_events = [
            {
                "method": "item/started",
                "params": {
                    "threadId": "other-thread" if event_kind == "unrelated" else "thread-A",
                    "turnId": "turn-A",
                    "item": {"type": "commandExecution"},
                },
            }
            for _ in range(15)
        ]
        adapter = RunnerHarness(lambda: transport, clock, quota_poll_seconds=5)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == Outcome.BLOCKED
        assert result.error_code == (
            "included_usage_unavailable" if restriction == "included" else "quota_reserve_reached"
        )
        assert result.payload is None
        assert sum(method == "account/rateLimits/read" for method, _ in transport.calls) == 2
        assert "turn/interrupt" in dict(transport.calls)
        assert result.process_stopped
        assert result.checkpoint and not result.checkpoint.requires_reconciliation

    asyncio.run(verify())


def test_quota_refresh_checks_event_arriving_at_refresh_deadline(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        clock = TestClock()
        transport = FakeTransport(clock.utcnow())

        def cross_refresh_deadline() -> None:
            clock.mono += 15
            transport.quota["ordinaryUsageAllowed"] = False

        transport.on_event = cross_refresh_deadline
        adapter = RunnerHarness(lambda: transport, clock)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.error_code == "included_usage_unavailable"
        assert result.payload is None
        assert "turn/interrupt" in dict(transport.calls)

    asyncio.run(verify())


def test_late_quota_refresh_cannot_accept_output(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        clock = TestClock()

        class LateQuotaTransport(FakeTransport):
            async def request(self, method: str, params: JsonObject | None = None) -> JsonObject:
                if method == "account/rateLimits/read" and self.started.is_set():
                    clock.mono += 6  # Prior sample's absolute freshness deadline is 110.
                return await super().request(method, params)

        transport = LateQuotaTransport(clock.utcnow())
        transport.on_event = lambda: setattr(clock, "mono", 105)
        adapter = RunnerHarness(lambda: transport, clock, quota_max_age_seconds=10)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == Outcome.BLOCKED
        assert result.error_code == "quota_refresh_timeout"
        assert result.payload is None
        assert "turn/interrupt" in dict(transport.calls)

    asyncio.run(verify())


def test_reconciliation_is_bound_to_exact_unresolved_attempt_and_owned_process(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        first, unsafe, recovered = (FakeTransport(datetime.now(UTC)) for _ in range(3))
        unsafe.stop_confirmed = False
        transports = iter([first, unsafe, recovered])
        adapter = RunnerHarness(lambda: next(transports))
        a = await adapter.collect_result(await adapter.start(request_factory()))
        b = await adapter.collect_result(await adapter.start(request_factory()))
        assert a.outcome == Outcome.SUCCEEDED and a.checkpoint
        assert b.outcome == Outcome.INTERRUPTED and b.checkpoint
        assert not b.checkpoint.process_stopped
        for checkpoint in (a.checkpoint, b.checkpoint):
            with pytest.raises(ProviderError, match="checkpoint_reconciliation_required"):
                await adapter.resume(checkpoint, request_factory(), reconciled=True)
        assert not recovered.calls
        with pytest.raises(ProviderError, match="execution_slot_unavailable"):
            await adapter.start(request_factory())
        unsafe.stop_confirmed = True  # Independent confirmation of B's exact owned process.
        for updates in ({"turn_id": "different-turn"}, {"attempt_id": uuid4()}):
            with pytest.raises(ProviderError, match="checkpoint_reconciliation_required"):
                await adapter.resume(
                    b.checkpoint.model_copy(update=updates), request_factory(), reconciled=True
                )
        assert not recovered.calls
        resumed = await adapter.resume(b.checkpoint, request_factory(), reconciled=True)
        result = await adapter.collect_result(resumed)
        assert result.outcome == Outcome.SUCCEEDED
        assert "thread/resume" in dict(recovered.calls)

    asyncio.run(verify())


def test_older_checkpoint_cannot_reconcile_unconfirmed_probe(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        first, probe = (FakeTransport(datetime.now(UTC)) for _ in range(2))
        probe.stop_confirmed = False
        transports = iter([first, probe])
        adapter = RunnerHarness(lambda: next(transports))
        a = await adapter.collect_result(await adapter.start(request_factory()))
        assert a.checkpoint
        with pytest.raises(ProviderError, match="process_stop_unconfirmed"):
            await adapter.account_status()
        with pytest.raises(ProviderError, match="execution_slot_unavailable"):
            await adapter.resume(a.checkpoint, request_factory(), reconciled=True)

    asyncio.run(verify())


def test_stalled_interrupt_and_cleanup_share_attempt_deadline(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        class StalledTransport(FakeTransport):
            close_entered: float | None = None
            close_deadline: float | None = None
            aborted = False

            async def request(self, method: str, params: JsonObject | None = None) -> JsonObject:
                if method == "turn/interrupt":
                    await asyncio.Event().wait()
                return await super().request(method, params)

            async def close(
                self, grace_seconds: float = 0.25, *, deadline_monotonic: float | None = None
            ) -> bool:
                self.close_entered = time.monotonic()
                self.close_deadline = deadline_monotonic
                await asyncio.Event().wait()
                return False

            def abort(self) -> None:
                self.aborted = True
                super().abort()

        transport = StalledTransport(datetime.now(UTC))
        transport.auto_complete = transport.stop_confirmed = False
        adapter = RunnerHarness(lambda: transport)
        started = time.monotonic()
        result = await adapter.collect_result(
            await adapter.start(request_factory(time_budget_seconds=0.15))
        )
        assert time.monotonic() - started < 0.20
        assert result.elapsed_seconds < 0.20
        assert result.deadline_overrun_seconds == pytest.approx(
            max(0, result.elapsed_seconds - 0.15)
        )
        assert transport.close_deadline is not None and transport.close_entered is not None
        assert transport.close_entered < transport.close_deadline
        assert transport.aborted
        assert result.outcome == Outcome.INTERRUPTED
        assert result.error_code == "process_stop_unconfirmed"
        assert result.checkpoint and result.checkpoint.requires_reconciliation
        with pytest.raises(ProviderError, match="execution_slot_unavailable"):
            await adapter.start(request_factory())

    asyncio.run(verify())


def test_observed_cleanup_overrun_cannot_report_success(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        clock = TestClock()

        class LateCloseTransport(FakeTransport):
            async def close(
                self, grace_seconds: float = 0.25, *, deadline_monotonic: float | None = None
            ) -> bool:
                assert deadline_monotonic == 160
                clock.mono = 161  # Simulated OS/scheduler delay, not a fresh wait allowance.
                return await super().close(deadline_monotonic=deadline_monotonic)

        transport = LateCloseTransport(clock.utcnow())
        adapter = RunnerHarness(lambda: transport, clock)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == Outcome.TIMED_OUT
        assert result.error_code == "deadline_reached"
        assert result.elapsed_seconds == 61
        assert result.deadline_overrun_seconds == 1
        assert result.payload is None
        assert result.process_stopped

    asyncio.run(verify())


def test_version_capability_reporting_and_no_metered_fallback() -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.version = "untested-version"
        report = await RunnerHarness(lambda: transport).capabilities()
        assert not report.validated_version
        assert not report.headless
        assert report.metered_fallback is False
        assert safe_environment(
            {
                "HOME": "/tmp/home",
                "PATH": "/usr/bin",
                "OPENAI_API_KEY": "secret",
                "CODEX_API_KEY": "secret",
                "CODEX_HOME": "/tmp/auth-copy",
                "OPENAI_BASE_URL": "https://example.com",
            }
        ) == {"HOME": "/tmp/home", "PATH": "/usr/bin"}

    asyncio.run(verify())


def test_request_validation_and_expired_deadline(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    with pytest.raises(ValidationError):
        request_factory(role="REV", sandbox="workspace-write")
    with pytest.raises(ValidationError):
        request_factory(time_budget_seconds=1801)
    with pytest.raises(ValidationError):
        request_factory(repository="another/project")

    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        adapter = RunnerHarness(lambda: transport)
        request = request_factory(deadline=datetime.now(UTC) - timedelta(seconds=1))
        result = await adapter.collect_result(await adapter.start(request))
        assert result.outcome == Outcome.TIMED_OUT
        assert transport.calls == []

    asyncio.run(verify())


def test_additional_quota_bucket_and_future_observation_cannot_bypass_guard() -> None:
    now = datetime.now(UTC)
    response = quota(now)
    response["rateLimitsByLimitId"]["unknown-extra-bucket"] = {}
    snapshot = parse_quota(response, now)
    assert quota_block_reason(snapshot, now, 0) == "quota_unknown"
    assert quota_block_reason(parse_quota(quota(now), now), now, -1) == "quota_stale"


@pytest.mark.parametrize("changed", [False, True])
def test_initial_account_notification_is_verified_and_real_change_stops_turn(
    request_factory: Callable[..., ExecutionRequest],
    changed: bool,
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.pre_events = [{"method": "account/updated", "params": {"authMode": "chatgpt"}}]
        if changed:
            transport.on_event = lambda: transport.account.update(email="different@example.invalid")
        adapter = RunnerHarness(lambda: transport)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == (Outcome.BLOCKED if changed else Outcome.SUCCEEDED)
        if changed:
            assert result.error_code == "subscription_account_changed"
        assert "example.invalid" not in result.model_dump_json()

    asyncio.run(verify())


def test_model_reroute_is_recorded_and_rejected_without_fallback(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.pre_events = [
            {
                "method": "model/rerouted",
                "params": {
                    "threadId": "thread-A",
                    "turnId": "turn-A",
                    "toModel": "unapproved-model",
                },
            }
        ]
        adapter = RunnerHarness(lambda: transport)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == Outcome.BLOCKED
        assert result.error_code == "model_mismatch"
        assert result.metadata.reported_model == "unapproved-model"
        assert result.metadata.requested_model == MODEL
        assert sum(name == "turn/start" for name, _ in transport.calls) == 1

    asyncio.run(verify())


def test_mid_turn_quota_revocation_interrupts_and_never_accepts_output(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.pre_events = [{"method": "account/rateLimits/updated", "params": {}}]
        transport.on_event = lambda: transport.quota.update(ordinaryUsageAllowed=False)
        adapter = RunnerHarness(lambda: transport)
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.outcome == Outcome.BLOCKED
        assert result.error_code == "included_usage_unavailable"
        assert result.payload is None
        assert "turn/interrupt" in dict(transport.calls)

    asyncio.run(verify())


def test_checkpoint_cannot_reuse_dev_session_for_rev_or_another_issue(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        adapter = RunnerHarness(lambda: FakeTransport(datetime.now(UTC)))
        result = await adapter.collect_result(await adapter.start(request_factory()))
        assert result.checkpoint is not None
        for update in [{"role": "REV"}, {"issue_id": "LLM-11"}]:
            with pytest.raises(ProviderError, match="checkpoint_reconciliation_required"):
                await adapter.resume(result.checkpoint, request_factory(**update))

    asyncio.run(verify())


def test_utc_deadline_limits_longer_requested_budget(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        transport = FakeTransport(datetime.now(UTC))
        transport.auto_complete = False
        adapter = RunnerHarness(lambda: transport)
        request = request_factory(deadline=datetime.now(UTC) + timedelta(seconds=0.15))
        result = await adapter.collect_result(await adapter.start(request))
        assert result.outcome == Outcome.TIMED_OUT
        assert result.deadline == request.deadline
        assert result.elapsed_seconds < 0.20

    asyncio.run(verify())


@pytest.mark.parametrize("expired", ["monotonic", "utc"])
def test_original_allowance_exhaustion_rejects_before_runner_dispatch(
    request_factory: Callable[..., ExecutionRequest], expired: str
) -> None:
    async def verify() -> None:
        clock = TestClock()
        transport = FakeTransport(clock.utcnow())
        adapter = RunnerHarness(lambda: transport, clock)
        request = request_factory(
            monotonic_deadline=clock.mono if expired == "monotonic" else clock.mono + 30,
            deadline=clock.wall if expired == "utc" else clock.wall + timedelta(seconds=30),
        )
        with pytest.raises(ProviderError, match="allowance_exhausted"):
            await adapter.start(request)
        assert not transport.calls and not adapter._handles

    asyncio.run(verify())


def test_delayed_runner_start_keeps_original_monotonic_cutoff(
    request_factory: Callable[..., ExecutionRequest],
) -> None:
    async def verify() -> None:
        clock = TestClock()
        request = request_factory(monotonic_deadline=101, time_budget_seconds=60)
        clock.mono = 100.95  # Most of the original allowance elapsed before start.
        transport = FakeTransport(clock.utcnow())
        transport.auto_complete = False
        adapter = RunnerHarness(lambda: transport, clock)
        started = time.monotonic()
        result = await adapter.collect_result(await adapter.start(request))
        assert result.outcome == Outcome.TIMED_OUT
        assert time.monotonic() - started < 0.3
        assert result.deadline == request.deadline and transport.closed

    asyncio.run(verify())
