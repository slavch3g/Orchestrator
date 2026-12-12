"""Scoped existing-intake projection and explicit local Git branch adapter."""

import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from select import select
from uuid import UUID

from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.intake import ORCHESTRATOR_PROJECT, IntakeManifest
from orchestrator.persistence.batch import PostgresBatchStore


class BatchIntakeAuthority:
    def __init__(self, store: PostgresBatchStore, *, backlog_discovery: bool = False) -> None:
        self.store, self.backlog_discovery = store, backlog_discovery

    def current(self, batch_id: UUID) -> IntakeManifest | None:
        try:
            m, plan, run = self.store.context(batch_id)
        except BatchRejected:
            return None
        # Exact issue-content/dependency projection was approved in control;
        # reconstruct from its persisted draft, never from mutable issue text.
        from orchestrator.persistence.control_events import PostgresControlStore

        snapshot = PostgresControlStore(self.store.engine).read(batch_id)
        if snapshot is None or snapshot.manifest.supervisor_plan != plan:
            return None
        # Re-read trusted context after the second port read to reject revisions.
        if self.store.context(batch_id) != (m, plan, run):
            return None
        return IntakeManifest(
            reference=run.reference,
            project_id=ORCHESTRATOR_PROJECT,
            repository=m.repository,
            base_sha=run.head_sha,
            approved_at=m.approved_at,
            valid_from=max(m.not_before, m.approved_at),
            expires_at=m.expires_at,
            mode="autonomous",
            tasks=snapshot.manifest.tasks,
            backlog_discovery=self.backlog_discovery,
        )


class GitBatchBranches:
    def __init__(self, repository: Path) -> None:
        self.repository = repository.resolve()

    def _git(self, *args: str) -> str:
        result = subprocess.run(
            ["git", "-C", str(self.repository), *args], capture_output=True, text=True, timeout=15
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
        if self._git("remote", "get-url", "origin") not in {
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
            capture_output=True,
            timeout=15,
        )
        head = self.head(branch)
        if head != anchor:
            raise BatchRejected("existing batch branch differs from approved anchor")
        return head

    @contextmanager
    def guard_head(self, branch: str, expected: str) -> Iterator[None]:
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
                yield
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
