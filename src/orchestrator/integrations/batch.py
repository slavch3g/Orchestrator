"""Scoped existing-intake projection and local batch Git adapter export."""

from uuid import UUID

from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.intake import ORCHESTRATOR_PROJECT, IntakeManifest
from orchestrator.integrations.git_batch import GitBatchBranches as GitBatchBranches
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
            issue_content_rule=snapshot.manifest.issue_content_rule,
            backlog_discovery=self.backlog_discovery,
        )
