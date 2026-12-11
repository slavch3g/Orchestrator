"""Codex adapter with dispatch disabled by unsupported funding controls."""

import asyncio
import contextlib
import hashlib
import json
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID

from pydantic import ValidationError

from orchestrator.domain.funding import FundingAssessment
from orchestrator.domain.runner import (
    AccountStatus,
    AgentPayload,
    CapabilityReport,
    ExecutionCheckpoint,
    ExecutionRequest,
    ExecutionResult,
    ModelMetadata,
    Outcome,
    QuotaSnapshot,
    QuotaWindow,
    RunnerEvent,
)
from orchestrator.providers.codex_funding import assess_funding, funding_capabilities
from orchestrator.providers.codex_transport import (
    READ_PROFILE,
    VALIDATED_CODEX_VERSION,
    WRITE_PROFILE,
    JsonObject,
    ProviderError,
    StdioTransport,
    Transport,
    safe_environment,
)


class Clock(Protocol):
    def utcnow(self) -> datetime: ...
    def monotonic(self) -> float: ...


class SystemClock:
    def utcnow(self) -> datetime:
        return datetime.now(UTC)

    def monotonic(self) -> float:
        return time.monotonic()


def parse_account(response: JsonObject) -> AccountStatus:
    account = response.get("account") or {}
    if not isinstance(account, dict):
        return AccountStatus()
    kind = account.get("type")
    return AccountStatus(
        auth_type=kind if kind in {"chatgpt", "apiKey"} else "unknown",
        plan=account.get("planType") if isinstance(account.get("planType"), str) else None,
    )


def _account_fingerprint(response: JsonObject) -> str | None:
    account = response.get("account") or {}
    if not isinstance(account, dict):
        return None
    identity = response.get("userId") or account.get("email")
    if not isinstance(identity, str) or not identity:
        return None
    # Ephemeral comparison only: never emit/store identity or its digest in
    # execution reports, checkpoints, logs or prompts.
    value = [identity, account.get("type"), account.get("planType"), account.get("workspaceName")]
    return hashlib.sha256(json.dumps(value).encode()).hexdigest()


def parse_quota(response: JsonObject, observed_at: datetime) -> QuotaSnapshot:
    """All returned buckets/windows must be understood; absence is never zero."""
    windows: list[QuotaWindow] = []
    complete = True
    restriction = None
    buckets = response.get("rateLimitsByLimitId")
    if not isinstance(buckets, dict) or not buckets or "codex" not in buckets:
        buckets = {"codex": response.get("rateLimits") or {}}
        complete = False
    try:
        for bucket, limits in buckets.items():
            if not isinstance(limits, dict):
                raise ValueError
            if limits.get("rateLimitReachedType") is not None:
                restriction = "provider_quota_restriction"
            if limits.get("spendControlReached") is not False:
                complete = False
            for name in ("primary", "secondary"):
                item = limits.get(name)
                if not isinstance(item, dict):
                    raise ValueError
                used, duration, reset = (
                    item.get("usedPercent"),
                    item.get("windowDurationMins"),
                    item.get("resetsAt"),
                )
                if (
                    type(used) not in {int, float}
                    or type(duration) is not int
                    or type(reset) is not int
                ):
                    raise ValueError
                windows.append(
                    QuotaWindow(
                        scope=f"{bucket}/{name}",
                        used_percent=used,
                        duration_minutes=duration,
                        resets_at=datetime.fromtimestamp(reset, UTC),
                    )
                )
    except (ValueError, TypeError, OverflowError, OSError):
        complete = False
    allowed = response.get("ordinaryUsageAllowed")
    return QuotaSnapshot(
        observed_at=observed_at,
        windows=tuple(windows),
        complete=complete,
        ordinary_usage_allowed=allowed if type(allowed) is bool else None,
        restriction=restriction,
    )


def quota_block_reason(
    snapshot: QuotaSnapshot, now: datetime, age_seconds: float, max_age_seconds: float = 30
) -> str | None:
    if age_seconds < 0 or age_seconds > max_age_seconds:
        return "quota_stale"
    if not snapshot.complete or not snapshot.windows:
        return "quota_unknown"
    if snapshot.ordinary_usage_allowed is not True:
        return "included_usage_unavailable"
    if snapshot.restriction:
        return snapshot.restriction
    for window in snapshot.windows:
        if window.resets_at <= now:
            return "quota_reset_requires_refresh"
        if window.used_percent >= 97:
            return "quota_reserve_reached"
    return None


@dataclass
class ExecutionHandle:
    request: ExecutionRequest = field(repr=False)
    cancel: asyncio.Event = field(default_factory=asyncio.Event, repr=False)
    queue: asyncio.Queue[RunnerEvent | None] = field(default_factory=asyncio.Queue, repr=False)
    task: asyncio.Task[ExecutionResult] | None = field(default=None, repr=False)
    stream_claimed: bool = False


@dataclass
class _Attempt:
    handle: ExecutionHandle
    started_at: datetime
    started_mono: float
    hard_deadline: float
    transport: Transport
    metadata: ModelMetadata
    thread_id: str | None = None
    turn_id: str | None = None
    terminal_confirmed: bool = False
    turn_requested: bool = False
    turn_started_received: bool = False
    events: list[RunnerEvent] = field(default_factory=list)
    output: str | None = None
    account_fingerprint: str | None = field(default=None, repr=False)
    warned: bool = False
    funding: FundingAssessment | None = None

    @property
    def interrupt_deadline(self) -> float:
        # Leave process termination/confirmation time inside the same hard bound.
        return self.hard_deadline - min(0.25, (self.hard_deadline - self.started_mono) / 20)


@dataclass
class _UnresolvedStop:
    checkpoint: ExecutionCheckpoint | None
    transport: Transport
    execution: asyncio.Task[Any] | None


def _consume_task(task: asyncio.Task[Any]) -> None:
    with contextlib.suppress(asyncio.CancelledError, Exception):
        task.result()


class CodexAdapter:
    def __init__(
        self,
        transport_factory: Callable[[], Transport] = StdioTransport,
        clock: Clock | None = None,
        quota_max_age_seconds: float = 30,
        quota_poll_seconds: float = 15,
    ) -> None:
        if not 0 < quota_max_age_seconds <= 60 or not 0 < quota_poll_seconds <= 30:
            raise ValueError("quota freshness/poll bounds are invalid")
        self._factory = transport_factory
        self._clock = clock or SystemClock()
        self._max_age = quota_max_age_seconds
        self._poll = quota_poll_seconds
        self._handles: dict[UUID, ExecutionHandle] = {}
        self._active: UUID | None = None
        self._unsafe_stop: _UnresolvedStop | None = None
        self._unsafe_probe_stop = False

    async def account_status(self) -> AccountStatus:
        transport = self._factory()
        try:
            await transport.open()
            return parse_account(await transport.request("account/read", {"refreshToken": False}))
        finally:
            if not await transport.close():
                self._unsafe_probe_stop = True
                raise ProviderError("process_stop_unconfirmed")

    async def quota_snapshot(self) -> QuotaSnapshot:
        transport = self._factory()
        try:
            await transport.open()
            account = parse_account(
                await transport.request("account/read", {"refreshToken": False})
            )
            if account.auth_type != "chatgpt":
                raise ProviderError("subscription_auth_required")
            return parse_quota(
                await transport.request("account/rateLimits/read"), self._clock.utcnow()
            )
        finally:
            if not await transport.close():
                self._unsafe_probe_stop = True
                raise ProviderError("process_stop_unconfirmed")

    async def capabilities(self) -> CapabilityReport:
        transport = self._factory()
        version = None
        quota = False
        limitations: list[str] = [
            "subscription_dispatch_disabled",
            "credit_dispatch_disabled",
            "trusted_funding_controls_unavailable",
        ]
        validated = False
        subscription = False
        model_selection = False
        profiles_available = False
        try:
            version = await transport.open()
            validated = version == VALIDATED_CODEX_VERSION
            account = parse_account(
                await transport.request("account/read", {"refreshToken": False})
            )
            subscription = account.auth_type == "chatgpt"
            models = await transport.request("model/list", {"limit": 100, "includeHidden": False})
            model_selection = bool(models.get("data")) and all(
                isinstance(item.get("model"), str) and item.get("supportedReasoningEfforts")
                for item in models.get("data", [])
            )
            profiles = await transport.request("permissionProfile/list")
            allowed = {item.get("id") for item in profiles.get("data", []) if item.get("allowed")}
            profiles_available = {READ_PROFILE, WRITE_PROFILE} <= allowed
            if not profiles_available:
                limitations.append("permission_profile_unavailable")
            if account.auth_type == "chatgpt":
                snapshot = parse_quota(
                    await transport.request("account/rateLimits/read"), self._clock.utcnow()
                )
                quota = snapshot.complete
                reason = quota_block_reason(snapshot, self._clock.utcnow(), 0, self._max_age)
                if reason:
                    limitations.append(reason)
            else:
                limitations.append("subscription_auth_required")
        except ProviderError as error:
            limitations.append(error.code)
        finally:
            if not await transport.close():
                self._unsafe_probe_stop = True
                limitations.append("process_stop_unconfirmed")
        return CapabilityReport(
            version=version,
            validated_version=validated,
            subscription_authentication=subscription,
            model_selection=validated and model_selection,
            reasoning_selection=validated and model_selection,
            permission_profiles=validated and profiles_available,
            headless=validated,
            structured_events=validated,
            structured_results=validated,
            session_resume=validated,
            cancellation=validated,
            deadlines=validated,
            monotonic_timing=True,
            quota_telemetry=quota,
            funding=funding_capabilities(),
            limitations=tuple(limitations),
        )

    async def start(self, request: ExecutionRequest) -> ExecutionHandle:
        return self._start(request, None)

    async def resume(
        self,
        checkpoint: ExecutionCheckpoint,
        request: ExecutionRequest,
        *,
        reconciled: bool = False,
    ) -> ExecutionHandle:
        if (
            checkpoint.attempt_id == request.attempt_id
            or checkpoint.repository != request.repository
            or checkpoint.issue_id != request.issue_id
            or checkpoint.role != request.role
            or checkpoint.worktree.resolve() != request.worktree.resolve()
            or checkpoint.base_sha != request.base_sha
            or (checkpoint.requires_reconciliation and not reconciled)
        ):
            raise ProviderError("checkpoint_reconciliation_required")
        if self._unsafe_stop is not None:
            unresolved = self._unsafe_stop
            # Acknowledging an older/sibling checkpoint cannot clear this latch.
            # Check the exact attempt, turn and scope, and independently confirm
            # its owned process stopped; caller-supplied flags are not stop proof.
            if (
                not reconciled
                or unresolved.checkpoint != checkpoint
                or self._active is not None
                or self._unsafe_probe_stop
                or not unresolved.transport.confirm_stopped()
                or (unresolved.execution is not None and not unresolved.execution.done())
            ):
                raise ProviderError("checkpoint_reconciliation_required")
            checkpoint = checkpoint.model_copy(
                update={"process_stopped": True, "requires_reconciliation": False}
            )
            self._unsafe_stop = None
        elif not checkpoint.process_stopped:
            raise ProviderError("checkpoint_reconciliation_required")
        return self._start(request, checkpoint)

    def _start(
        self, request: ExecutionRequest, checkpoint: ExecutionCheckpoint | None
    ) -> ExecutionHandle:
        if existing := self._handles.get(request.attempt_id):
            if existing.request != request:
                raise ProviderError("attempt_id_conflict")
            return existing
        if request.monotonic_deadline is not None and (
            self._clock.monotonic() >= request.monotonic_deadline
            or self._clock.utcnow() >= request.deadline
        ):
            raise ProviderError("attempt_allowance_exhausted")
        if self._active is not None or self._unsafe_stop is not None or self._unsafe_probe_stop:
            raise ProviderError("execution_slot_unavailable")
        handle = ExecutionHandle(request)
        self._handles[request.attempt_id] = handle
        self._active = request.attempt_id
        handle.task = asyncio.create_task(self._run(handle, checkpoint))
        return handle

    async def stream_events(self, handle: ExecutionHandle) -> AsyncIterator[RunnerEvent]:
        if handle.stream_claimed:
            raise ProviderError("event_stream_already_claimed")
        handle.stream_claimed = True
        while (event := await handle.queue.get()) is not None:
            yield event

    async def interrupt(self, handle: ExecutionHandle) -> None:
        handle.cancel.set()

    def owns_handle(self, handle: Any, request: ExecutionRequest) -> bool:
        """Local ownership, never authorization or process-stop proof."""
        return (
            isinstance(handle, ExecutionHandle)
            and self._handles.get(request.attempt_id) is handle
            and handle.request == request
        )

    async def collect_result(self, handle: ExecutionHandle) -> ExecutionResult:
        if handle.task is None:
            raise ProviderError("invalid_handle")
        # Caller timeout/cancellation must not orphan the owned process. Explicit
        # interrupt or the hard deadline performs the actual provider cancellation.
        return await asyncio.shield(handle.task)

    def _emit(self, state: _Attempt, kind: str) -> None:
        if kind == "deadline_warning":
            if state.warned:
                return
            state.warned = True
        if len(state.events) >= 256:
            return
        event = RunnerEvent(
            kind=kind,
            at=self._clock.utcnow(),
            elapsed_seconds=max(0, self._clock.monotonic() - state.started_mono),
            remaining_seconds=max(0, state.hard_deadline - self._clock.monotonic()),
        )
        state.events.append(event)
        state.handle.queue.put_nowait(event)

    async def _cancel_child(self, task: asyncio.Task[Any], deadline: float) -> None:
        task.cancel()
        task.add_done_callback(_consume_task)
        remaining = max(0, deadline - self._clock.monotonic())
        if remaining and not task.done():
            # asyncio.wait does not wait indefinitely for cancellation handlers.
            await asyncio.wait({task}, timeout=min(0.05, remaining))

    async def _close_attempt(self, state: _Attempt) -> bool:
        remaining = state.hard_deadline - self._clock.monotonic()
        if remaining <= 0:
            state.transport.abort()
            return state.transport.confirm_stopped()
        close = asyncio.create_task(state.transport.close(deadline_monotonic=state.hard_deadline))
        close.add_done_callback(_consume_task)
        done, _ = await asyncio.wait({close}, timeout=remaining)
        if close in done:
            try:
                return close.result() and state.transport.confirm_stopped()
            except Exception:
                state.transport.abort()
                return False
        close.cancel()
        state.transport.abort()
        # Never turn an expired close into a new waiting budget.
        return state.transport.confirm_stopped()

    async def _run(
        self, handle: ExecutionHandle, checkpoint: ExecutionCheckpoint | None
    ) -> ExecutionResult:
        request = handle.request
        started = self._clock.utcnow()
        mono = self._clock.monotonic()
        budget = min(request.time_budget_seconds, (request.deadline - started).total_seconds())
        if request.monotonic_deadline is not None:
            budget = min(budget, request.monotonic_deadline - mono)
        state = _Attempt(
            handle,
            started,
            mono,
            mono + max(0, budget),
            self._factory(),
            ModelMetadata(requested_model=request.model, requested_reasoning=request.reasoning),
        )
        outcome, payload, error_code = Outcome.FAILED, None, None
        task: asyncio.Task[tuple[Outcome, AgentPayload | None]] | None = None
        cancel_task: asyncio.Task[bool] | None = None
        warning_task: asyncio.Task[None] | None = None
        stopped = False
        self._emit(state, "attempt_started")
        try:
            if budget <= 0:
                outcome, error_code = Outcome.TIMED_OUT, "deadline_expired"
            elif handle.cancel.is_set():
                outcome = Outcome.CANCELLED
            else:
                # Reserve bounded time for interrupt/termination *inside* the
                # hard budget. Never grant a fresh budget after setup or resume.
                cleanup_reserve = min(2, budget / 10)

                async def warn() -> None:
                    await asyncio.sleep(max(0, budget - min(300, budget / 6)))
                    self._emit(state, "deadline_warning")

                warning_task = asyncio.create_task(warn())
                task = asyncio.create_task(self._execute(state, checkpoint))
                cancel_task = asyncio.create_task(handle.cancel.wait())
                done, _ = await asyncio.wait(
                    {task, cancel_task},
                    timeout=max(0, budget - cleanup_reserve),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if task in done:
                    outcome, payload = await task
                else:
                    outcome = Outcome.CANCELLED if cancel_task in done else Outcome.TIMED_OUT
                    error_code = None if outcome == Outcome.CANCELLED else "deadline_reached"
                    self._emit(
                        state,
                        "cancellation_requested" if cancel_task in done else "deadline_warning",
                    )
                    await self._cancel_child(task, state.interrupt_deadline)
                    await self._interrupt_turn(state)
        except ProviderError as error:
            error_code = error.code
            outcome = (
                Outcome.BLOCKED
                if error.code.startswith(
                    (
                        "quota_",
                        "funding_",
                        "included_",
                        "subscription_",
                        "cli_version_",
                        "model_",
                        "checkpoint_",
                        "provider_quota_",
                        "permission_",
                        "approval_",
                        "worktree_",
                    )
                )
                else Outcome.FAILED
            )
            await self._interrupt_turn(state)
        except asyncio.CancelledError:
            outcome, error_code = Outcome.INTERRUPTED, "owner_cancelled"
            if task is not None:
                await self._cancel_child(task, state.interrupt_deadline)
            await self._interrupt_turn(state)
        except Exception:
            outcome, error_code = Outcome.FAILED, "unexpected_provider_failure"
            await self._interrupt_turn(state)
        finally:
            if warning_task is not None:
                await self._cancel_child(warning_task, state.interrupt_deadline)
            if task is not None and not task.done():
                await self._cancel_child(task, state.interrupt_deadline)
            if cancel_task is not None:
                await self._cancel_child(cancel_task, state.interrupt_deadline)
            stopped = await self._close_attempt(state)
            # A hard-killed/unacknowledged turn requires external worktree/process
            # reconciliation before any further dispatch, even if parent exited.
            uncertain = (
                not stopped
                or (state.turn_requested and not state.terminal_confirmed)
                or (task is not None and not task.done())
            )
            self._active = None
        if not stopped:
            outcome, error_code = Outcome.INTERRUPTED, "process_stop_unconfirmed"
        self._emit(state, "attempt_finished")
        saved = None
        if state.thread_id is not None:
            saved = ExecutionCheckpoint(
                attempt_id=request.attempt_id,
                repository=request.repository,
                issue_id=request.issue_id,
                role=request.role,
                base_sha=request.base_sha,
                worktree=request.worktree.resolve(),
                thread_id=state.thread_id,
                turn_id=state.turn_id,
                recorded_at=self._clock.utcnow(),
                process_stopped=stopped,
                requires_reconciliation=uncertain,
            )
        if uncertain:
            self._unsafe_stop = _UnresolvedStop(saved, state.transport, task)
        elapsed = max(0, self._clock.monotonic() - mono)
        overrun = max(0, elapsed - max(0, budget))
        if overrun and outcome == Outcome.SUCCEEDED:
            outcome, payload, error_code = Outcome.TIMED_OUT, None, "deadline_reached"
        result = ExecutionResult(
            attempt_id=request.attempt_id,
            outcome=outcome,
            started_at=started,
            deadline=request.deadline,
            ended_at=self._clock.utcnow(),
            elapsed_seconds=elapsed,
            deadline_overrun_seconds=overrun,
            metadata=state.metadata,
            funding=state.funding,
            payload=payload,
            checkpoint=saved,
            error_code=error_code,
            process_stopped=stopped,
            events=tuple(state.events),
        )
        handle.queue.put_nowait(None)
        return result

    async def _check_worktree(self, request: ExecutionRequest) -> None:
        import os

        if not request.worktree.is_dir():
            raise ProviderError("worktree_unavailable")
        process = await asyncio.create_subprocess_exec(
            "git",
            "-C",
            str(request.worktree),
            "rev-parse",
            "HEAD",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            env=safe_environment(os.environ),
        )
        try:
            output, _ = await process.communicate()
        except asyncio.CancelledError:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            # The child watcher reaps it; teardown cannot await a fresh budget.
            raise
        if process.returncode != 0 or output.decode().strip() != request.base_sha:
            raise ProviderError("worktree_base_mismatch")

    async def _request_before(
        self, state: _Attempt, method: str, deadline: float, params: JsonObject | None = None
    ) -> JsonObject:
        remaining = min(deadline, state.interrupt_deadline) - self._clock.monotonic()
        if remaining <= 0:
            raise ProviderError("quota_refresh_timeout")
        task = asyncio.create_task(state.transport.request(method, params))
        task.add_done_callback(_consume_task)
        try:
            done, _ = await asyncio.wait({task}, timeout=remaining)
            if task not in done or self._clock.monotonic() >= deadline:
                raise ProviderError("quota_refresh_timeout")
            return task.result()
        finally:
            if not task.done():
                task.cancel()

    async def _read_quota(
        self, state: _Attempt, deadline: float | None = None
    ) -> tuple[QuotaSnapshot, float]:
        # Age starts at request dispatch, conservatively including RPC latency.
        observed = self._clock.monotonic()
        response = await self._request_before(
            state, "account/rateLimits/read", deadline or observed + self._max_age
        )
        return parse_quota(response, self._clock.utcnow()), observed

    def _guard_quota(self, snapshot: QuotaSnapshot, observed_mono: float) -> None:
        reason = quota_block_reason(
            snapshot, self._clock.utcnow(), self._clock.monotonic() - observed_mono, self._max_age
        )
        if reason:
            raise ProviderError(reason)

    def _reported_metadata(self, state: _Attempt, response: JsonObject, source: str) -> None:
        model = response.get("model")
        reasoning = response.get("reasoningEffort", response.get("effort"))
        updates: JsonObject = {"source": source}
        if isinstance(model, str) and 0 < len(model) <= 100:
            updates["reported_model"] = model
        if isinstance(reasoning, str) and 0 < len(reasoning) <= 20:
            updates["reported_reasoning"] = reasoning
        state.metadata = state.metadata.model_copy(update=updates)
        if isinstance(model, str) and model != state.handle.request.model:
            raise ProviderError("model_mismatch")
        if isinstance(reasoning, str) and reasoning != state.handle.request.reasoning:
            raise ProviderError("model_reasoning_mismatch")

    def _guard_funding(self, state: _Attempt) -> None:
        state.funding = self.funding_assessment(state.handle.request)
        raise ProviderError("funding_capability_gap")

    def funding_assessment(self, request: ExecutionRequest) -> FundingAssessment:
        """Offline typed boundary assessment; never opens a provider process."""
        return assess_funding(request, self._clock.utcnow())

    async def _execute(
        self, state: _Attempt, checkpoint: ExecutionCheckpoint | None
    ) -> tuple[Outcome, AgentPayload | None]:
        request, transport = state.handle.request, state.transport
        # Before even opening a provider process: neither inspected funding path
        # can enforce the required prospective controls. Resume shares this gate.
        self._guard_funding(state)
        await self._check_worktree(request)
        version = await transport.open()
        if version != VALIDATED_CODEX_VERSION:
            raise ProviderError("cli_version_unvalidated")
        account_response = await transport.request("account/read", {"refreshToken": False})
        account = parse_account(account_response)
        if account.auth_type != "chatgpt":
            raise ProviderError("subscription_auth_required")
        state.account_fingerprint = _account_fingerprint(account_response)
        if state.account_fingerprint is None:
            raise ProviderError("subscription_identity_unavailable")
        models = await transport.request("model/list", {"limit": 100, "includeHidden": False})
        supported = next(
            (
                item
                for item in models.get("data", [])
                if item.get("model") == request.model and not item.get("hidden", False)
            ),
            None,
        )
        if supported is None or request.reasoning not in {
            item.get("reasoningEffort") for item in supported.get("supportedReasoningEfforts", [])
        }:
            raise ProviderError("model_configuration_unavailable")
        snapshot, observed = await self._read_quota(state)
        self._guard_quota(snapshot, observed)
        profile = READ_PROFILE if request.sandbox == "read-only" else WRITE_PROFILE
        profiles = await transport.request(
            "permissionProfile/list", {"cwd": str(request.worktree.resolve())}
        )
        if not any(
            item.get("id") == profile and item.get("allowed") is True
            for item in profiles.get("data", [])
        ):
            raise ProviderError("permission_profile_unavailable")
        params: JsonObject = {
            "model": request.model,
            "modelProvider": "openai",
            "cwd": str(request.worktree.resolve()),
            "approvalPolicy": "never",
            "permissions": profile,
            "config": {"model_reasoning_effort": request.reasoning, "web_search": "disabled"},
        }
        if checkpoint is None:
            response = await transport.request("thread/start", params)
        else:
            params.update(threadId=checkpoint.thread_id, excludeTurns=True)
            response = await transport.request("thread/resume", params)
        thread = response.get("thread") or {}
        state.thread_id = thread.get("id")
        if not isinstance(state.thread_id, str) or not state.thread_id:
            raise ProviderError("thread_identity_missing")
        if checkpoint is not None and state.thread_id != checkpoint.thread_id:
            raise ProviderError("checkpoint_thread_mismatch")
        if response.get("modelProvider") != "openai":
            raise ProviderError("subscription_provider_required")
        if response.get("approvalPolicy") != "never":
            raise ProviderError("approval_policy_mismatch")
        if response.get("cwd") != str(request.worktree.resolve()):
            raise ProviderError("worktree_scope_mismatch")
        if (response.get("activePermissionProfile") or {}).get("id") != profile:
            raise ProviderError("permission_profile_mismatch")
        if checkpoint is not None and (thread.get("status") or {}).get("type") == "active":
            raise ProviderError("checkpoint_turn_still_active")
        self._reported_metadata(state, response, "thread/resume" if checkpoint else "thread/start")
        self._guard_quota(snapshot, observed)
        remaining = max(0, state.hard_deadline - self._clock.monotonic())
        effective_deadline = state.started_at + timedelta(
            seconds=state.hard_deadline - state.started_mono
        )
        prompt = (
            f"Attempt {request.attempt_id}; role {request.role}; issue {request.issue_id}.\n"
            f"Hard UTC deadline: {effective_deadline.isoformat()}; "
            f"remaining at dispatch: {remaining:.1f}s. "
            "Reserve time for validation and checkpoint before expiry. "
            "Return a structured checkpoint if incomplete. No merge, deploy, "
            "paid API, credential access or permission expansion.\n\n" + request.instructions
        )
        state.turn_requested = True
        result = await transport.request(
            "turn/start",
            {
                "threadId": state.thread_id,
                "input": [{"type": "text", "text": prompt}],
                "model": request.model,
                "effort": request.reasoning,
                "approvalPolicy": "never",
                "permissions": profile,
                "outputSchema": AgentPayload.model_json_schema(),
            },
        )
        state.turn_id = (result.get("turn") or {}).get("id")
        if not isinstance(state.turn_id, str) or not state.turn_id:
            raise ProviderError("turn_identity_missing")
        self._emit(state, "turn_dispatched")
        while True:
            refresh_at = observed + min(self._poll, self._max_age / 2)
            if self._clock.monotonic() >= refresh_at:
                snapshot, observed = await self._read_quota(state, observed + self._max_age)
                self._guard_quota(snapshot, observed)
                self._emit(state, "quota_refreshed")
                refresh_at = observed + min(self._poll, self._max_age / 2)
            try:
                message = await asyncio.wait_for(
                    transport.next_event(), max(0, refresh_at - self._clock.monotonic())
                )
            except TimeoutError:
                continue
            method, data = message.get("method"), message.get("params") or {}
            # Preserve matching lifecycle evidence even when quota expires while
            # next_event is completing. Never accept its output before refreshing.
            if (
                data.get("threadId") == state.thread_id
                and (data.get("turn") or {}).get("id") == state.turn_id
            ):
                if method == "turn/started":
                    state.turn_started_received = True
                elif method == "turn/completed" and (data.get("turn") or {}).get("status") in {
                    "completed",
                    "interrupted",
                    "failed",
                }:
                    state.terminal_confirmed = True
            if self._clock.monotonic() >= refresh_at:
                snapshot, observed = await self._read_quota(state, observed + self._max_age)
                self._emit(state, "quota_refreshed")
            self._guard_quota(snapshot, observed)
            if method == "account/updated":
                # App-server also emits the initial current-account notification.
                # Verify it against a fresh official read; never treat it as a
                # new principal, or ignore a genuine mid-turn account change.
                current = await self._request_before(
                    state, "account/read", observed + self._max_age, {"refreshToken": False}
                )
                if _account_fingerprint(current) != state.account_fingerprint:
                    raise ProviderError("subscription_account_changed")
                self._guard_quota(snapshot, observed)
                continue
            if method == "account/rateLimits/updated":
                snapshot, observed = await self._read_quota(state, observed + self._max_age)
                self._guard_quota(snapshot, observed)
                continue
            if data.get("threadId") != state.thread_id:
                continue
            if method == "thread/settings/updated":
                settings = data.get("threadSettings") or {}
                if (
                    settings.get("modelProvider") != "openai"
                    or settings.get("approvalPolicy") != "never"
                    or settings.get("cwd") != str(request.worktree.resolve())
                    or (settings.get("activePermissionProfile") or {}).get("id") != profile
                ):
                    raise ProviderError("permission_settings_changed")
                self._reported_metadata(state, settings, method)
            if data.get("turnId") not in {None, state.turn_id}:
                continue
            if method == "turn/started":
                if (data.get("turn") or {}).get("id") != state.turn_id:
                    raise ProviderError("turn_identity_mismatch")
                state.turn_started_received = True
                self._emit(state, "turn_started")
            if method == "model/rerouted":
                self._reported_metadata(state, {"model": data.get("toModel")}, method)
            if (
                method == "item/started"
                and (data.get("item") or {}).get("type") == "commandExecution"
            ):
                self._emit(state, "command_started")
            if method == "item/completed":
                item = data.get("item") or {}
                if item.get("type") == "agentMessage":
                    text = item.get("text")
                    if isinstance(text, str) and len(text) <= 64_000:
                        state.output = text
                self._emit(state, "item_completed")
            if method == "turn/completed":
                turn = data.get("turn") or {}
                if turn.get("id") != state.turn_id:
                    continue
                state.terminal_confirmed = True
                if turn.get("status") == "interrupted":
                    return Outcome.INTERRUPTED, None
                if turn.get("status") != "completed":
                    raise ProviderError("provider_turn_failed")
                try:
                    payload = AgentPayload.model_validate_json(state.output or "")
                except ValidationError:
                    raise ProviderError("invalid_structured_output") from None
                status = {
                    "completed": Outcome.SUCCEEDED,
                    "checkpoint": Outcome.INTERRUPTED,
                    "failed": Outcome.FAILED,
                }[payload.status]
                return status, payload

    async def _interrupt_turn(self, state: _Attempt) -> None:
        remaining = state.interrupt_deadline - self._clock.monotonic()
        if (
            state.terminal_confirmed
            or state.thread_id is None
            or state.turn_id is None
            or remaining <= 0
        ):
            return
        try:
            async with asyncio.timeout(remaining):
                # turn/start acknowledges dispatch before an active turn exists.
                # Interrupt only after the actual start notification; an early
                # cancel still has the same hard deadline and no new token budget.
                while not state.turn_started_received:
                    if self._clock.monotonic() >= state.interrupt_deadline:
                        raise TimeoutError
                    message = await state.transport.next_event()
                    data = message.get("params") or {}
                    turn = data.get("turn") or {}
                    if data.get("threadId") != state.thread_id or turn.get("id") != state.turn_id:
                        continue
                    if message.get("method") == "turn/started":
                        state.turn_started_received = True
                    elif message.get("method") == "turn/completed":
                        state.terminal_confirmed = True
                        return
                await state.transport.request(
                    "turn/interrupt",
                    {
                        "threadId": state.thread_id,
                        "turnId": state.turn_id,
                    },
                )
                while True:
                    if self._clock.monotonic() >= state.interrupt_deadline:
                        raise TimeoutError
                    message = await state.transport.next_event()
                    data = message.get("params") or {}
                    turn = data.get("turn") or {}
                    if (
                        message.get("method") == "turn/completed"
                        and data.get("threadId") == state.thread_id
                        and turn.get("id") == state.turn_id
                        and turn.get("status") in {"completed", "interrupted", "failed"}
                    ):
                        state.terminal_confirmed = True
                        return
        except ProviderError as error:
            self._emit(state, "interrupt_" + error.code)
            return
        except TimeoutError:
            self._emit(state, "interrupt_timeout")
            return
