"""Conservative cleanup of exact, stopped, privately owned DEV worktrees."""

from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import datetime
from pathlib import Path

from orchestrator.domain.handoffs import WorktreeRecord
from orchestrator.domain.integration_completion import (
    CleanupProof,
    IntegrationPlan,
    IntegrationRejected,
    MergeProof,
)
from orchestrator.integrations.git_worktrees import GitWorktrees


class GitSourceCleanup:
    def __init__(self, git: GitWorktrees, clock: Callable[[], datetime]) -> None:
        self.git, self.clock = git, clock

    def _ref(self, name: str) -> str | None:
        value = self.git._git(
            self.git.repository, "for-each-ref", "--format=%(refname) %(objectname)", name
        )
        return next(
            (line.split()[1] for line in value.splitlines() if line.split()[0] == name), None
        )

    def _target(self, plan: IntegrationPlan, merge: MergeProof) -> None:
        self.git._git(
            self.git.repository,
            "merge-base",
            "--is-ancestor",
            merge.merge_sha,
            "refs/heads/" + plan.target,
        )

    def cleanup_if_current(
        self,
        plan: IntegrationPlan,
        merge: MergeProof,
        worktree: WorktreeRecord,
        authorize: Callable[[], AbstractContextManager[None]],
    ) -> None:
        if (
            plan.source in {"main", "develop"}
            or (worktree.branch != plan.source and plan.kind != "batch")
            or worktree.role != "DEV"
        ):
            raise IntegrationRejected("unsafe_local_source")
        with self.git.records.lock():
            self._target(plan, merge)
            head = self._ref("refs/heads/" + plan.source)
            tracking = self._ref("refs/remotes/origin/" + plan.source)
            if head not in {None, plan.head} or tracking not in {None, plan.head}:
                raise IntegrationRejected("changed_local_or_tracking_ref_preserved")
            if (
                head is not None
                and self.git._git(self.git.repository, "rev-parse", head + "^{tree}")
                != merge.head_tree
            ):
                raise IntegrationRejected("unmerged_content_preserved")
            registered = self.git._git(self.git.repository, "worktree", "list", "--porcelain")
            owners = [
                block.splitlines()[0][9:]
                for block in registered.split("\n\n")
                if "branch refs/heads/" + plan.source in block.splitlines()
            ]
            owned_source = worktree.branch == plan.source
            if owners and (not owned_source or owners != [worktree.path]):
                raise IntegrationRejected("concurrently_owned_branch_preserved")
            path = Path(worktree.path)
            if path.exists() and owned_source:
                if (
                    owners != [worktree.path]
                    or path == self.git.repository
                    or self.git.inspect(worktree, clean=True) != plan.head
                ):
                    raise IntegrationRejected("unknown_local_worktree_preserved")
                if self.git._git(
                    path, "status", "--porcelain=v1", "--untracked-files=all", "--ignored"
                ):
                    raise IntegrationRejected("ignored_files_preserved")
                with authorize():
                    self.git._git(self.git.repository, "worktree", "remove", str(path))
            elif owners:
                raise IntegrationRejected("missing_registered_worktree_preserved")
            if head is not None:
                with authorize():
                    self.git._git(
                        self.git.repository,
                        "update-ref",
                        "-d",
                        "refs/heads/" + plan.source,
                        plan.head,
                    )
            if tracking is not None:
                with authorize():
                    self.git._git(
                        self.git.repository,
                        "update-ref",
                        "-d",
                        "refs/remotes/origin/" + plan.source,
                        plan.head,
                    )
            self._target(plan, merge)

    def inspect(
        self, plan: IntegrationPlan, merge: MergeProof, worktree: WorktreeRecord
    ) -> CleanupProof:
        self._target(plan, merge)
        registered = self.git._git(self.git.repository, "worktree", "list", "--porcelain")
        return CleanupProof(
            remote_absent=False,
            local_absent=self._ref("refs/heads/" + plan.source) is None
            and (worktree.branch != plan.source or not Path(worktree.path).exists())
            and "branch refs/heads/" + plan.source not in registered.splitlines(),
            tracking_absent=self._ref("refs/remotes/origin/" + plan.source) is None,
            target_preserved=True,
            observed_at=self.clock(),
        )
