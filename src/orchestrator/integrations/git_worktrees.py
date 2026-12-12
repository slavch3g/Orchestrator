"""Exact owned Git worktrees. No fetch/push, reset, clean or candidate deletion."""

import os
import re
import subprocess
from datetime import datetime
from pathlib import Path
from uuid import UUID, uuid4

from orchestrator.domain.handoffs import HandoffRejected, SessionRecord, WorktreeRecord
from orchestrator.domain.policy import TaskPacket
from orchestrator.persistence.worktree_records import FileWorktreeRecords, safe_directory


class GitWorktrees:
    def __init__(
        self,
        repository: Path,
        worktree_root: Path,
        records: FileWorktreeRecords,
        integration_branch: str,
        integration_sha: str,
    ) -> None:
        self.repository = safe_directory(repository)
        self.root = safe_directory(worktree_root)
        self.records = records
        if (
            self.root.is_relative_to(repository)
            or repository.is_relative_to(self.root)
            or records.root.is_relative_to(repository)
            or repository.is_relative_to(records.root)
            or records.root.is_relative_to(self.root)
            or self.root.is_relative_to(records.root)
            or not re.fullmatch(
                r"(?:develop|llm-[0-9]+-[a-z0-9-]+|batch/[a-zA-Z0-9_-]+)", integration_branch
            )
            or not re.fullmatch(r"[0-9a-f]{40}", integration_sha)
        ):
            raise HandoffRejected("unsafe_or_overlapping_control_worktree_scope")
        self.integration_branch, self.integration_sha = integration_branch, integration_sha
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._repository_guard()

    def _git(self, directory: Path, *args: str) -> str:
        safe_directory(directory)
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0")
        try:
            result = subprocess.run(
                [
                    "git",
                    "-c",
                    "core.hooksPath=" + os.devnull,
                    "-c",
                    "core.fsmonitor=false",
                    "-c",
                    "submodule.recurse=false",
                    "-C",
                    str(directory),
                    *args,
                ],
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
            )
        except (OSError, subprocess.TimeoutExpired):
            raise HandoffRejected("git_outcome_unknown_preserve_worktree") from None
        if result.returncode:
            raise HandoffRejected("git_scope_or_state_rejected")
        return result.stdout.rstrip("\n")

    def _repository_guard(self) -> None:
        names = self._git(self.repository, "config", "--local", "--name-only", "--list")
        if any(name.startswith("filter.") for name in names.splitlines()):
            raise HandoffRejected("external_checkout_filters_unsupported")
        if self._git(self.repository, "remote", "get-url", "origin") not in {
            "https://github.com/slavch3g/Orchestrator.git",
            "git@github.com:slavch3g/Orchestrator.git",
        }:
            raise HandoffRejected("repository_identity_mismatch")
        if self._git(self.repository, "rev-parse", "--show-toplevel") != str(self.repository):
            raise HandoffRejected("repository_root_mismatch")
        ref = "refs/heads/" + self.integration_branch
        if self.integration_branch.startswith("batch/"):
            observed = self._git(
                self.repository,
                "for-each-ref",
                "--format=%(objectname):%(objecttype):%(symref)",
                ref,
            )
            expected = f"{self.integration_sha}:commit:"
        else:
            observed, expected = self._git(self.repository, "rev-parse", ref), self.integration_sha
        if observed != expected:
            raise HandoffRejected("authorized_integration_head_changed")

    def _path(self, issue: str, role: str, attempt: UUID) -> Path:
        if not re.fullmatch(r"LLM-[0-9]+", issue) or role not in {"DEV", "REV"}:
            raise HandoffRejected("invalid_worktree_identity")
        return safe_directory(self.root / f"{issue.lower()}-{role.lower()}-{attempt.hex}")

    def create(self, packet: TaskPacket, checkout_sha: str, now: datetime) -> WorktreeRecord:
        self._repository_guard()
        if packet.base_sha != self.integration_sha or not re.fullmatch(
            r"[0-9a-f]{40}", checkout_sha
        ):
            raise HandoffRejected("unauthorized_worktree_base")
        if packet.attempt.role == "DEV" and checkout_sha != packet.base_sha:
            raise HandoffRejected("DEV_must_start_at_authorized_base")
        self._git(self.repository, "merge-base", "--is-ancestor", packet.base_sha, checkout_sha)
        if self._git(self.repository, "status", "--porcelain=v1", "--untracked-files=all"):
            raise HandoffRejected("dirty_repository_rejected")
        path = self._path(packet.task_data.issue_id, packet.attempt.role, packet.attempt.attempt_id)
        branch = path.name if packet.attempt.role == "DEV" else None
        with self.records.lock():
            if path.exists() or path.is_symlink():
                raise HandoffRejected("occupied_worktree_preserved")
            registered = self._git(self.repository, "worktree", "list", "--porcelain")
            if f"worktree {path}\n" in registered + "\n":
                raise HandoffRejected("registered_worktree_collision")
            if branch and self._git(
                self.repository, "for-each-ref", "--format=%(refname)", "refs/heads/" + branch
            ):
                raise HandoffRejected("worktree_branch_collision")
            record = WorktreeRecord(
                ownership_id=uuid4(),
                repository=packet.repository,
                issue_id=packet.task_data.issue_id,
                attempt_id=packet.attempt.attempt_id,
                session_id=packet.attempt.session_id,
                role=packet.attempt.role,
                packet_hash=packet.digest,
                authorized_base_sha=packet.base_sha,
                checkout_sha=checkout_sha,
                path=str(path),
                branch=branch,
                created_at=now,
            )
            # Durable intent first. Failure/crash retains it and any partial Git
            # work; no automatic deletion/retry can overwrite unknown ownership.
            self.records.write("worktrees", record.attempt_id, record)
            arguments = ("-b", branch) if branch else ("--detach",)
            self._git(self.repository, "worktree", "add", *arguments, str(path), checkout_sha)
            self.inspect(record, clean=True)
            return record

    def recover(self, attempt_id: UUID) -> WorktreeRecord:
        record = self.records.read("worktrees", attempt_id, WorktreeRecord)
        self.inspect(record, clean=False)
        return record  # Inspection only. No handle, time budget or authority.

    def inspect(self, record: WorktreeRecord, *, clean: bool) -> str:
        saved = self.records.read("worktrees", record.attempt_id, WorktreeRecord)
        if saved != record or Path(record.path) != self._path(
            record.issue_id, record.role, record.attempt_id
        ):
            raise HandoffRejected("worktree_ownership_mismatch")
        path = safe_directory(Path(record.path))
        if self._git(path, "rev-parse", "--show-toplevel") != str(path):
            raise HandoffRejected("worktree_root_mismatch")
        common = Path(self._git(path, "rev-parse", "--path-format=absolute", "--git-common-dir"))
        expected = Path(
            self._git(self.repository, "rev-parse", "--path-format=absolute", "--git-common-dir")
        )
        if common != expected:
            raise HandoffRejected("foreign_repository_worktree")
        branch = self._git(path, "branch", "--show-current")
        if branch != (record.branch or ""):
            raise HandoffRejected("worktree_branch_mismatch")
        head = self._git(path, "rev-parse", "HEAD")
        self._git(path, "merge-base", "--is-ancestor", record.authorized_base_sha, head)
        if record.role == "REV" and head != record.checkout_sha:
            raise HandoffRejected("read_only_review_head_changed")
        if clean and self._git(path, "status", "--porcelain=v1", "--untracked-files=all"):
            raise HandoffRejected("dirty_worktree_preserved")
        return head

    def changed_files(self, record: WorktreeRecord, candidate: str) -> tuple[str, ...]:
        if self.inspect(record, clean=True) != candidate:
            raise HandoffRejected("candidate_head_changed")
        data = self._git(
            Path(record.path),
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--name-only",
            "-z",
            record.authorized_base_sha,
            candidate,
        )
        return tuple(sorted(x for x in data.split("\0") if x))

    def discard_unused(self, record: WorktreeRecord) -> None:
        """Only unused, empty prepared work. Candidate/ignored/dirty work is retained."""
        with self.records.lock():
            if any(
                r.worktree.attempt_id == record.attempt_id
                for r in self.records.all("sessions", SessionRecord)
            ):
                raise HandoffRejected("bound_session_worktree_must_be_preserved")
            if self.inspect(record, clean=True) != record.authorized_base_sha:
                raise HandoffRejected("candidate_work_must_be_preserved")
            if self._git(
                Path(record.path), "status", "--porcelain=v1", "--ignored", "--untracked-files=all"
            ):
                raise HandoffRejected("ignored_work_must_be_preserved")
            self._git(self.repository, "worktree", "remove", record.path)
            if record.branch:
                self._git(self.repository, "branch", "-d", record.branch)
