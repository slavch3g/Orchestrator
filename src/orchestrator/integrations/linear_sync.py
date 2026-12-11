"""Scoped reconciliation against current authoritative history and Linear state."""

import hashlib
import json
from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from orchestrator.application.linear_sync import (
    SyncConflict,
    canonical_projection,
    desired_state,
    reconcile_description,
    render_block,
    validate_history,
)
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    IssueIdentity,
    ManifestReference,
    acceptance_content_digest,
)
from orchestrator.domain.linear_sync import (
    GENERAL_TEAM,
    AuthorizedIssueProjection,
    IssueProjection,
    LinearSyncPatch,
    LinearSyncView,
    PhaseCatalog,
    SyncCheckpoint,
    SyncGrant,
    SyncResult,
)


class CurrentSyncRecords(Protocol):
    def current(self, identity: IssueIdentity) -> AuthorizedIssueProjection | None:
        """Full current trusted-control projection; no cached approvals/agent timing."""
        ...


class SyncCheckpointStore(Protocol):
    def read(self, identity: IssueIdentity) -> SyncCheckpoint | None: ...

    def prepare(
        self,
        identity: IssueIdentity,
        projection: IssueProjection,
        initial_digest: str,
        expected: SyncCheckpoint | None,
        *,
        recovery: bool = False,
    ) -> SyncCheckpoint: ...

    def confirm(self, expected: SyncCheckpoint) -> SyncCheckpoint: ...


class LinearSyncClient(Protocol):
    def issue(self, identity: IssueIdentity) -> LinearSyncView: ...

    def phase_catalog(self) -> PhaseCatalog: ...

    def apply_if_unchanged(
        self, expected: LinearSyncView, patch: LinearSyncPatch, grant: SyncGrant
    ) -> bool:
        """Trusted serialized/CAS write boundary; false on external/version conflict.

        Validate current write authority and expected issue/project/title/content,
        status/labels/version, persisted checkpoint generation and current
        projection revision/digest at mutation,
        scoped to this issue. Not a claim that
        native Linear supports conditional updates. Without this boundary fail
        closed; a read-followed-by-unconditional-write is not an implementation.
        """
        ...


class LinearSyncAdapter:
    def __init__(
        self,
        source: CurrentSyncRecords,
        client: LinearSyncClient,
        clock: Callable[[], datetime],
        checkpoints: SyncCheckpointStore,
    ) -> None:
        self._source, self._client, self._clock = source, client, clock
        self._checkpoints = checkpoints

    def _current(
        self, identity: IssueIdentity, manifest: ManifestReference
    ) -> AuthorizedIssueProjection:
        current = self._source.current(identity)
        if current is None:
            raise SyncConflict("missing current sync write authority")
        grant = current.grant
        now = self._clock()
        if now.tzinfo is None or now.utcoffset() is None:
            raise SyncConflict("timezone-aware current time required")
        if (
            grant.identity != identity
            or grant.manifest != manifest
            or grant.project_id != ORCHESTRATOR_PROJECT
            or grant.repository != ORCHESTRATOR_REPOSITORY
            or not grant.allow_sync
            or not grant.valid_from <= now < grant.expires_at
        ):
            raise SyncConflict("stale, invalid or out-of-scope sync authority")
        return current

    @staticmethod
    def _validate_issue(issue: LinearSyncView, identity: IssueIdentity) -> None:
        if (
            issue.identity != identity
            or issue.project_id != ORCHESTRATOR_PROJECT
            or issue.team_id != GENERAL_TEAM
            or issue.archived
        ):
            raise SyncConflict("unknown, archived or cross-project sync issue")

    def reconcile(self, identity: IssueIdentity, manifest: ManifestReference) -> SyncResult:
        return self._reconcile(identity, manifest, recovery=False)

    def recover(self, identity: IssueIdentity, manifest: ManifestReference) -> SyncResult:
        """Explicit metadata-only permission; never approves the resulting content digest."""
        return self._reconcile(identity, manifest, recovery=True)

    def _reconcile(
        self, identity: IssueIdentity, manifest: ManifestReference, *, recovery: bool
    ) -> SyncResult:
        current = self._current(identity, manifest)
        if recovery and not current.grant.allow_recovery:
            raise SyncConflict("explicit current metadata recovery authority required")
        projection = canonical_projection(current.projection)
        status, phase = desired_state(projection)
        issue = self._client.issue(identity)
        self._validate_issue(issue, identity)
        checkpoint = self._checkpoints.read(identity)
        if recovery and checkpoint is None:
            raise SyncConflict("persisted checkpoint required for recovery")
        if checkpoint is not None and checkpoint.identity != identity:
            raise SyncConflict("checkpoint identity mismatch")
        catalog = self._client.phase_catalog()
        excluded = {label.id for label in catalog.labels} | set(catalog.retired_phase_ids)
        labels = set(issue.label_ids) - excluded
        if phase is not None:
            labels.add(next(label.id for label in catalog.labels if label.name == phase))
        label_ids = tuple(sorted(labels, key=str))
        description = reconcile_description(issue.description, projection, checkpoint=checkpoint)
        changed = (
            issue.status,
            tuple(sorted(issue.label_ids, key=str)),
            issue.description,
        ) != (status, label_ids, description)
        # Source/catalog must be read through again immediately before every
        # write/no-op. The actual mutation boundary must enforce authority too.
        if self._current(identity, manifest) != current or self._client.phase_catalog() != catalog:
            raise SyncConflict("authority, records or phase catalog changed during reconciliation")
        if self._checkpoints.read(identity) != checkpoint:
            raise SyncConflict("trusted checkpoint changed during reconciliation")
        if (
            checkpoint is not None
            and not checkpoint.confirmed
            and render_block(checkpoint.projection) in issue.description
        ):
            checkpoint = self._checkpoints.confirm(checkpoint)
        if changed:
            checkpoint = self._checkpoints.prepare(
                identity,
                projection,
                hashlib.sha256(issue.description.encode()).hexdigest(),
                checkpoint,
                recovery=recovery,
            )
            projection_digest = hashlib.sha256(projection.model_dump_json().encode()).hexdigest()
            canonical = json.dumps(
                {
                    "expected": issue.model_dump(mode="json"),
                    "projection_sha256": projection_digest,
                    "grant": current.grant.model_dump(mode="json"),
                    "status": status,
                    "labels": [str(label) for label in label_ids],
                    "description": description,
                    "manifest": manifest.model_dump(mode="json"),
                },
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
            patch = LinearSyncPatch(
                checkpoint_generation=checkpoint.generation,
                projection_revision=projection.revision,
                projection_sha256=projection_digest,
                status=status,
                label_ids=label_ids,
                description=description,
                operation_id=hashlib.sha256(canonical.encode()).hexdigest(),
                manifest=manifest,
            )
            if not self._client.apply_if_unchanged(issue, patch, current.grant):
                raise SyncConflict("concurrent Linear update; reread before retry")
            observed = self._client.issue(identity)
            self._validate_issue(observed, identity)
            if (
                observed.title,
                observed.status,
                tuple(sorted(observed.label_ids, key=str)),
                observed.description,
            ) != (
                issue.title,
                status,
                label_ids,
                description,
            ):
                raise SyncConflict("Linear write readback mismatch; reconcile before retry")
            if self._client.phase_catalog() != catalog:
                raise SyncConflict("phase catalog changed at write; reconcile before retry")
            self._checkpoints.confirm(checkpoint)
        digest = acceptance_content_digest(issue.title, description)
        return SyncResult(
            changed=changed,
            status=status,
            phase=phase,
            observed_content_sha256=digest,
            manifest_refresh_required=digest != current.grant.approved_content_sha256,
        )

    def verify_synchronized(
        self, identity: IssueIdentity, manifest: ManifestReference
    ) -> AuthorizedIssueProjection:
        """Read-only integration gate; no cached mirror or implicit refresh."""
        current = self._current(identity, manifest)
        projection = canonical_projection(current.projection)
        checkpoint = self._checkpoints.read(identity)
        if checkpoint is None or not checkpoint.confirmed:
            raise SyncConflict("confirmed persisted synchronization required before integration")
        validate_history(checkpoint.projection, projection)
        if checkpoint.projection != projection:
            raise SyncConflict("current authoritative history is not synchronized")
        issue = self._client.issue(identity)
        self._validate_issue(issue, identity)
        reconcile_description(issue.description, projection, checkpoint=checkpoint)
        if (
            acceptance_content_digest(issue.title, issue.description)
            != current.grant.approved_content_sha256
        ):
            raise SyncConflict("explicit approved manifest refresh required before integration")
        if (
            self._current(identity, manifest) != current
            or self._checkpoints.read(identity) != checkpoint
        ):
            raise SyncConflict("synchronization authority/checkpoint changed during verification")
        return current
