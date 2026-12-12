"""Scoped existing-intake projection and explicit local Git branch adapter."""

import subprocess
from pathlib import Path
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
        if self._git("remote", "get-url", "origin") not in {
            "https://github.com/slavch3g/Orchestrator.git",
            "git@github.com:slavch3g/Orchestrator.git",
        }:
            raise BatchRejected("unsupported repository")
        return self._git("rev-parse", "refs/heads/" + branch)

    def ensure(self, branch: str, anchor: str) -> str:
        self._branch(branch)
        if len(anchor) != 40 or any(c not in "0123456789abcdef" for c in anchor):
            raise BatchRejected("exact commit required")
        if self._git("remote", "get-url", "origin") not in {
            "https://github.com/slavch3g/Orchestrator.git",
            "git@github.com:slavch3g/Orchestrator.git",
        }:
            raise BatchRejected("unsupported repository")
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
