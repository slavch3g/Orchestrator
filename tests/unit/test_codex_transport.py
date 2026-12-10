import asyncio
import os
import signal
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

from orchestrator.providers import codex_transport
from orchestrator.providers.codex_transport import (
    VALIDATED_CODEX_VERSION,
    ProviderError,
    StdioTransport,
)


@pytest.fixture
def fake_cli(tmp_path: Path) -> Path:
    executable = tmp_path / "codex"
    executable.write_text(
        f"#!{sys.executable}\n"
        + """import json, signal, sys, time
if '--version' in sys.argv:
    print('codex-cli 0.176.0-alpha.10')
    raise SystemExit(0)
signal.signal(signal.SIGTERM, signal.SIG_IGN)
def send(value):
    print(json.dumps(value), flush=True)
for line in sys.stdin:
    request = json.loads(line)
    method = request.get('method')
    if 'id' not in request:
        continue
    if method == 'stall':
        time.sleep(60)
    elif method == 'reject':
        send({'id': request['id'], 'error': {'code': -1, 'message': 'synthetic-private-error'}})
    elif method == 'approval':
        send({'method': 'item/commandExecution/requestApproval', 'id': 900,
              'params': {'command': 'synthetic-private-command'}})
    elif method == 'malformed':
        print('not-json', flush=True)
    else:
        send({'method': 'test/notification', 'params': {'safe': True}})
        send({'id': request['id'], 'result': {'safe': True}})
"""
    )
    executable.chmod(0o700)
    return executable


def test_stdio_rpc_notifications_and_bounded_group_termination(fake_cli: Path) -> None:
    async def verify() -> None:
        transport = StdioTransport(str(fake_cli), rpc_timeout_seconds=1)
        assert await transport.open() == VALIDATED_CODEX_VERSION
        assert await transport.request("safe") == {"safe": True}
        assert (await transport.next_event())["method"] == "test/notification"
        process = transport.process
        assert process is not None
        assert await transport.close(0.01)
        assert process.returncode is not None
        with pytest.raises(ProcessLookupError):
            os.killpg(process.pid, 0)

    asyncio.run(verify())


@pytest.mark.parametrize("method", ["reject", "approval", "malformed", "stall"])
def test_rpc_errors_and_unattended_approval_denial_are_safe_and_bounded(
    fake_cli: Path,
    method: str,
) -> None:
    async def verify() -> None:
        transport = StdioTransport(str(fake_cli), rpc_timeout_seconds=0.1)
        await transport.open()
        try:
            with pytest.raises(ProviderError) as raised:
                await transport.request(method)
            assert "synthetic-private" not in str(raised.value)
        finally:
            assert await transport.close(0.01)

    asyncio.run(verify())


def test_unvalidated_binary_is_not_started_as_app_server(fake_cli: Path) -> None:
    fake_cli.write_text(fake_cli.read_text().replace(VALIDATED_CODEX_VERSION, "9.99.0"))

    async def verify() -> None:
        transport = StdioTransport(str(fake_cli))
        with pytest.raises(ProviderError, match="cli_version_unvalidated"):
            await transport.open()
        assert transport.process is None
        assert await transport.close()

    asyncio.run(verify())


@pytest.mark.parametrize("remaining", [0.0, 0.15])
def test_stalled_process_cleanup_uses_only_absolute_remaining_budget(
    monkeypatch: pytest.MonkeyPatch, remaining: float
) -> None:
    async def verify() -> None:
        now = 100.0
        sleeps: list[float] = []
        signals: list[int] = []

        class StalledProcess:
            pid = 123456789  # Synthetic; all signals below are intercepted.
            returncode = None

            async def wait(self) -> int:
                raise AssertionError("cleanup must not introduce an unbounded process.wait")

        async def advance(seconds: float) -> None:
            nonlocal now
            sleeps.append(seconds)
            now += seconds

        transport = StdioTransport()
        transport.process = cast(asyncio.subprocess.Process, StalledProcess())
        monkeypatch.setattr(codex_transport, "time", SimpleNamespace(monotonic=lambda: now))
        monkeypatch.setattr(codex_transport, "asyncio", SimpleNamespace(sleep=advance))
        monkeypatch.setattr(os, "killpg", lambda pid, sig: signals.append(sig))
        assert not await transport.close(99, deadline_monotonic=100 + remaining)
        assert now == pytest.approx(100 + remaining)
        assert sum(sleeps) <= remaining + 1e-10
        assert signal.SIGKILL in signals
        if not remaining:
            assert not sleeps
        assert not transport.confirm_stopped()

    asyncio.run(verify())
