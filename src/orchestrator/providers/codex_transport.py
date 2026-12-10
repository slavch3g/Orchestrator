"""Bounded JSON-RPC stdio transport for the officially authenticated local CLI."""

import asyncio
import contextlib
import json
import os
import re
import shutil
import signal
import time
from collections.abc import Mapping
from typing import Any, Protocol

JsonObject = dict[str, Any]
VALIDATED_CODEX_VERSION = "0.176.0-alpha.10"
READ_PROFILE = "orchestrator-llm10-read"
WRITE_PROFILE = "orchestrator-llm10-write"


def permission_profile_arguments() -> list[str]:
    arguments: list[str] = ["-c", f'default_permissions="{READ_PROFILE}"']
    for name, mode in ((READ_PROFILE, "read"), (WRITE_PROFILE, "write")):
        # Invocation-local settings only; never edit the user's config/login store.
        value = (
            '{filesystem={":root"="deny",":minimal"="read",'
            f'":workspace_roots"={{"."="{mode}",".git"="read",'
            '".agents"="read",".codex"="read",".aws"="deny",'
            '".env"="deny",".env.*"="deny"}},network={enabled=false}}'
        )
        arguments.extend(["-c", f"permissions.{name}={value}"])
    return arguments


class ProviderError(Exception):
    """Safe classification only: never copy backend errors or stderr into reports."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class Transport(Protocol):
    async def open(self) -> str: ...
    async def request(self, method: str, params: JsonObject | None = None) -> JsonObject: ...
    async def next_event(self) -> JsonObject: ...
    async def close(
        self, grace_seconds: float = 0.25, *, deadline_monotonic: float | None = None
    ) -> bool: ...
    def abort(self) -> None: ...
    def confirm_stopped(self) -> bool: ...


def safe_environment(source: Mapping[str, str]) -> dict[str, str]:
    # CLI reads its own official login store. Keys and alternate API routing are
    # never forwarded; do not copy auth files or extract credentials ourselves.
    keep = {"PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "LANG", "SYSTEMROOT"}
    return {k: v for k, v in source.items() if k in keep or k.startswith("LC_")}


class StdioTransport:
    def __init__(self, executable: str | None = None, rpc_timeout_seconds: float = 20) -> None:
        self.executable = executable or shutil.which("codex") or "codex"
        self.rpc_timeout_seconds = rpc_timeout_seconds
        self.process: asyncio.subprocess.Process | None = None
        self._version_process: asyncio.subprocess.Process | None = None
        self._counter = 0
        self._pending: dict[int, asyncio.Future[JsonObject]] = {}
        self._events: asyncio.Queue[JsonObject | None] = asyncio.Queue(maxsize=1024)
        self._reader: asyncio.Task[None] | None = None
        self._write_lock = asyncio.Lock()
        self._failed = False

    async def open(self) -> str:
        env = safe_environment(os.environ)
        try:
            version_process = await asyncio.create_subprocess_exec(
                self.executable,
                "--version",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                env=env,
                start_new_session=True,
            )
            self._version_process = version_process
        except OSError:
            raise ProviderError("cli_unavailable") from None
        try:
            output, _ = await asyncio.wait_for(version_process.communicate(), timeout=5)
        except (TimeoutError, asyncio.CancelledError):
            self.abort()
            raise
        match = re.fullmatch(rb"codex-cli ([0-9A-Za-z.\-]+)\s*", output)
        if version_process.returncode != 0 or match is None:
            raise ProviderError("cli_version_unavailable")
        version = match[1].decode()
        if version != VALIDATED_CODEX_VERSION:
            raise ProviderError("cli_version_unvalidated")
        try:
            self.process = await asyncio.create_subprocess_exec(
                self.executable,
                "app-server",
                "--stdio",
                "-c",
                'model_provider="openai"',
                *permission_profile_arguments(),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                env=env,
                start_new_session=True,
                limit=1024 * 1024,
            )
        except OSError:
            raise ProviderError("cli_unavailable") from None
        self._reader = asyncio.create_task(self._pump())
        await self.request(
            "initialize",
            {
                "clientInfo": {"name": "orchestrator", "version": "0.1.0"},
                "capabilities": {"experimentalApi": True},
            },
        )
        await self._write({"method": "initialized", "params": {}})
        return version

    async def _write(self, message: JsonObject) -> None:
        if self.process is None or self.process.stdin is None:
            raise ProviderError("transport_closed")
        async with self._write_lock:
            try:
                self.process.stdin.write((json.dumps(message) + "\n").encode())
                await self.process.stdin.drain()
            except (OSError, ConnectionError):
                raise ProviderError("transport_closed") from None

    async def request(self, method: str, params: JsonObject | None = None) -> JsonObject:
        if self._failed:
            raise ProviderError("transport_failed")
        self._counter += 1
        ident = self._counter
        future: asyncio.Future[JsonObject] = asyncio.get_running_loop().create_future()
        self._pending[ident] = future
        try:
            await self._write({"id": ident, "method": method, "params": params or {}})
            return await asyncio.wait_for(future, self.rpc_timeout_seconds)
        except TimeoutError:
            raise ProviderError("rpc_timeout") from None
        finally:
            self._pending.pop(ident, None)

    async def _pump(self) -> None:
        assert self.process is not None and self.process.stdout is not None
        try:
            while line := await self.process.stdout.readline():
                message = json.loads(line)
                if not isinstance(message, dict):
                    raise ProviderError("invalid_rpc_message")
                if "method" in message and "id" in message:
                    # Approval/auth/tool requests are never auto-approved by this
                    # adapter. No raw params are retained or forwarded to agents.
                    await self._write(
                        {
                            "id": message["id"],
                            "error": {
                                "code": -32601,
                                "message": "Unsupported server request denied",
                            },
                        }
                    )
                    raise ProviderError("server_request_denied")
                if "id" in message:
                    future = self._pending.get(message["id"])
                    if future is not None and not future.done():
                        if "error" in message:
                            future.set_exception(ProviderError("rpc_rejected"))
                        elif isinstance(message.get("result"), dict):
                            future.set_result(message["result"])
                        else:
                            future.set_exception(ProviderError("invalid_rpc_result"))
                elif isinstance(message.get("method"), str):
                    self._events.put_nowait(message)
        except asyncio.CancelledError:
            raise
        except Exception:
            self._failed = True
        finally:
            self._failed = True
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(ProviderError("transport_failed"))
            with contextlib.suppress(asyncio.QueueFull):
                self._events.put_nowait(None)

    async def next_event(self) -> JsonObject:
        if self._failed and self._events.empty():
            raise ProviderError("transport_failed")
        event = await self._events.get()
        if event is None:
            raise ProviderError("transport_closed")
        return event

    def _signal_owned(self, sig: signal.Signals) -> None:
        for process in (self.process, self._version_process):
            if process is not None:
                # The exited version helper cannot have provider descendants.
                if process is self._version_process and process.returncode is not None:
                    continue
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, sig)

    def abort(self) -> None:
        """Immediate emergency signal; never starts a fresh waiting budget."""
        self._signal_owned(signal.SIGKILL)
        if self._reader is not None:
            self._reader.cancel()

    def confirm_stopped(self) -> bool:
        """Read-only confirmation for these exact owned process groups."""
        for process in (self.process, self._version_process):
            if process is None:
                continue
            if process.returncode is None:
                return False
            if process is self._version_process:
                continue
            try:
                os.killpg(process.pid, 0)
            except ProcessLookupError:
                continue
            except PermissionError:
                return False
            return False
        return True

    async def close(
        self, grace_seconds: float = 0.25, *, deadline_monotonic: float | None = None
    ) -> bool:
        stop_deadline = (
            time.monotonic() + max(0, grace_seconds)
            if deadline_monotonic is None
            else deadline_monotonic
        )
        self._signal_owned(signal.SIGTERM)
        # Give TERM at most half the remaining budget, then KILL even if the
        # parent exited but its group survived. No unconditional process.wait().
        remaining = max(0, stop_deadline - time.monotonic())
        if remaining and not self.confirm_stopped():
            await asyncio.sleep(min(0.1, remaining / 2))
        self.abort()
        while not self.confirm_stopped():
            remaining = stop_deadline - time.monotonic()
            if remaining <= 0:
                return False
            await asyncio.sleep(min(0.001, remaining))
        return True
