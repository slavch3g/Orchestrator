"""Exact local batch refs and owned Git startup transactions."""

import os
import subprocess
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from select import select
from threading import Event
from typing import Self, final
from uuid import UUID

from orchestrator.domain.batch import BatchRejected


class GitBatchBranches:
    def __init__(self, repository: Path) -> None:
        self.repository = repository.resolve()

    @staticmethod
    def _environment() -> dict[str, str]:
        env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0")
        return env

    def _git(self, *args: str) -> str:
        result = subprocess.run(
            ["git", "-C", str(self.repository), *args],
            env=self._environment(),
            capture_output=True,
            text=True,
            timeout=15,
        )
        if result.returncode:
            raise BatchRejected("scoped Git batch operation failed")
        return result.stdout.strip()

    @staticmethod
    def _branch(branch: str) -> None:
        if not branch.startswith("batch/") or str(UUID(branch[6:])) != branch[6:]:
            raise BatchRejected("exact UUID batch branch required")

    def head(self, branch: str) -> str:
        self._branch(branch)
        self._repository()
        return self._git("rev-parse", "refs/heads/" + branch)

    def _repository(self) -> None:
        if self._git("rev-parse", "--show-toplevel") != str(self.repository) or self._git(
            "remote", "get-url", "origin"
        ) not in {
            "https://github.com/slavch3g/Orchestrator.git",
            "git@github.com:slavch3g/Orchestrator.git",
        }:
            raise BatchRejected("unsupported repository")

    def ensure(self, branch: str, anchor: str) -> str:
        self._branch(branch)
        if len(anchor) != 40 or any(c not in "0123456789abcdef" for c in anchor):
            raise BatchRejected("exact commit required")
        self._repository()
        # Conditional local creation; a retry after lost acknowledgment only
        # accepts the identical branch/base. Never move an existing ref.
        subprocess.run(
            ["git", "-C", str(self.repository), "branch", branch, anchor],
            env=self._environment(),
            capture_output=True,
            timeout=15,
        )
        head = self.head(branch)
        if head != anchor:
            raise BatchRejected("existing batch branch differs from approved anchor")
        return head

    @contextmanager
    def guard_head(self, branch: str, expected: str) -> Iterator[None]:
        with self._lock_head(branch, expected):
            yield

    def guard_startup(self, batch_id: UUID, expected: str, attempt_id: UUID) -> "GitBatchStartup":
        return GitBatchStartup(self.repository, batch_id, expected, attempt_id)

    @contextmanager
    def _lock_head(self, branch: str, expected: str) -> Iterator[subprocess.Popen[bytes]]:
        self._branch(branch)
        self._repository()
        if len(expected) != 40 or any(c not in "0123456789abcdef" for c in expected):
            raise BatchRejected("exact commit required")
        ref = "refs/heads/" + branch
        # A verify-only transaction takes Git's normal writer lock at prepare.
        # It never updates the ref. Fail fast when a Git-first operation holds
        # the lock and a competing batch transaction already holds DB locks.
        with subprocess.Popen(
            [
                "git",
                "-C",
                str(self.repository),
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "core.filesRefLockTimeout=0",
                "-c",
                "core.packedRefsTimeout=0",
                "update-ref",
                "--stdin",
            ],
            env=self._environment(),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            bufsize=0,
        ) as process:
            assert process.stdin is not None and process.stdout is not None
            try:
                try:
                    process.stdin.write(
                        f"start\noption no-deref\nverify {ref} {expected}\nprepare\n".encode()
                    )
                    for ack in (b"start: ok\n", b"prepare: ok\n"):
                        if not select([process.stdout], [], [], 5)[0] or (
                            process.stdout.readline() != ack
                        ):
                            raise BatchRejected("cannot lock exact current batch target")
                    if (
                        self._git("for-each-ref", "--format=%(objecttype) %(symref)", ref)
                        != "commit"
                    ):
                        raise BatchRejected("batch target must be a direct commit ref")
                except (OSError, subprocess.TimeoutExpired) as exc:
                    raise BatchRejected("cannot verify exact current batch target") from exc
                yield process
            finally:
                try:
                    process.communicate(b"abort\n", timeout=5)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    try:
                        process.communicate(timeout=2)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.communicate()


@final
class GitBatchStartup:
    """Single-use ownership of a prepared Git transaction for one exact attempt."""

    def __init__(self, repository: Path, batch_id: UUID, head: str, attempt_id: UUID) -> None:
        self._branches = GitBatchBranches(repository)
        self._batch_id, self._head, self._attempt_id = batch_id, head, attempt_id
        self._stack = ExitStack()
        self._process: subprocess.Popen[bytes] | None = None
        self._entered = False
        self._reserved = False
        self._startup_cancelled = Event()
        self._registration_confirmed = False

    def __enter__(self) -> Self:
        if self._entered:
            raise BatchRejected("batch_target_guard_already_used")
        self._entered = True
        self._process = self._stack.enter_context(
            self._branches._lock_head(f"batch/{self._batch_id}", self._head)
        )
        return self

    def __exit__(self, *_: object) -> None:
        self.release()

    def require_live(self) -> None:
        process = self._process
        if process is None or process.poll() is not None:
            raise BatchRejected("batch_target_guard_not_live")
        if self._startup_cancelled.is_set():
            raise BatchRejected("batch_target_guard_startup_cancelled")

    @property
    def registration_confirmed(self) -> bool:
        return self._registration_confirmed

    def cancel_startup(self) -> None:
        # A cancelled await does not stop an in-flight database thread.
        self._startup_cancelled.set()

    def confirm_registration(self) -> None:
        self.require_live()
        self.release()
        self._registration_confirmed = True

    def _confirm_reservation(self, batch_id: UUID, head: str, attempt_id: UUID) -> None:
        # Called by the trusted store only after the new reservation commits.
        self.verify(batch_id, head, attempt_id)
        self._reserved = True

    def require_reservation(self) -> None:
        self.require_live()
        if not self._reserved:
            raise BatchRejected("batch_target_guard_reservation_required")

    def verify(
        self,
        batch_id: UUID,
        head: str,
        attempt_id: UUID,
        *,
        repository: Path | None = None,
        worktree: Path | None = None,
    ) -> None:
        self.require_live()
        if (batch_id, head, attempt_id) != (self._batch_id, self._head, self._attempt_id):
            raise BatchRejected("batch_target_guard_scope_mismatch")
        if repository is not None and repository != self._branches.repository:
            raise BatchRejected("batch_target_guard_repository_mismatch")
        if worktree is not None:
            args = ("rev-parse", "--path-format=absolute", "--git-common-dir")
            if GitBatchBranches(worktree)._git(*args) != self._branches._git(*args):
                raise BatchRejected("batch_target_guard_worktree_repository_mismatch")
        self.require_live()

    def release(self) -> None:
        self._process = None
        self._stack.close()
