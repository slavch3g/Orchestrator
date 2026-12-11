"""Read-only projection of explicit owner approval; never creates queue/write grants."""

from collections.abc import Callable
from datetime import datetime
from uuid import UUID

from orchestrator.application.control import ControlStore
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    IntakeManifest,
)


class ControlIntakeAuthority:
    def __init__(self, store: ControlStore, clock: Callable[[], datetime]) -> None:
        self._store, self._clock = store, clock

    def current(self, batch_id: UUID) -> IntakeManifest | None:
        current = self._store.read(batch_id)
        if current is None:
            return None
        draft = current.manifest
        approved = current.approved_at
        if (
            draft.batch_id != batch_id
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
        )
