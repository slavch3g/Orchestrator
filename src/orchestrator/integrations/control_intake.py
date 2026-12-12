"""Read-only projection of explicit owner approval; never creates queue/write grants."""

from collections.abc import Callable
from datetime import datetime
from uuid import UUID

from orchestrator.application.control import ControlDenied, ControlSafety, ControlStore
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    IntakeManifest,
)


class ControlIntakeAuthority:
    def __init__(
        self,
        store: ControlStore,
        clock: Callable[[], datetime],
        safety: ControlSafety | None = None,
    ) -> None:
        self._store, self._clock, self._safety = store, clock, safety

    def current(self, batch_id: UUID) -> IntakeManifest | None:
        current = self._store.read(batch_id)
        if current is None:
            return None
        draft = current.manifest
        approved = current.approved_at
        if self._safety is None:
            return None
        try:
            base = self._safety.base_sha()
            policy = self._safety.policy_sha256()
            models = self._safety.allowed_models()
        except (ControlDenied, OSError):
            return None
        if (
            draft.base_sha != base
            or draft.policy_sha256 != policy
            or not isinstance(models, frozenset)
            or not models
            or not set(draft.allowed_models) <= models
            or draft.batch_id != batch_id
            or current.state != "authorized"
            or not current.approved_by
            or approved is None
            or current.approved_manifest != draft.reference()
            or draft.project_id != ORCHESTRATOR_PROJECT
            or draft.repository != ORCHESTRATOR_REPOSITORY
            or not draft.valid_from <= self._clock() < draft.expires_at
            or not approved <= self._clock() < draft.expires_at
        ):
            return None
        return IntakeManifest(
            reference=draft.reference(),
            project_id=draft.project_id,
            repository=draft.repository,
            base_sha=draft.base_sha,
            approved_at=approved,
            valid_from=max(draft.valid_from, approved),
            expires_at=draft.expires_at,
            mode="autonomous",
            tasks=draft.tasks,
            issue_content_rule=draft.issue_content_rule,
        )
