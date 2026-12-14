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
    requirements_description,
    validate_history,
)
from orchestrator.domain.batch import BatchFailure
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    REQUIREMENTS_V1,
    IntakeTask,
    IssueContentRule,
    IssueIdentity,
    LinearIssue,
    ManifestReference,
    acceptance_content_digest,
)
from orchestrator.domain.integration_completion import MergeProof
from orchestrator.domain.linear_sync import (
    GENERAL_TEAM,
    AgentPhase,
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
        expected_issue_version: str | None = None,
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
            grant.issue_content_rule not in (None, REQUIREMENTS_V1)
            or grant.identity != identity
            or grant.manifest != manifest
            or grant.project_id != ORCHESTRATOR_PROJECT
            or grant.repository != ORCHESTRATOR_REPOSITORY
            or not grant.allow_sync
            or not grant.valid_from <= now < grant.expires_at
        ):
            raise SyncConflict("stale, invalid or out-of-scope sync authority")
        return current

    @staticmethod
    def _require_approval(
        grant: SyncGrant, task: IntakeTask, rule: IssueContentRule | None
    ) -> None:
        if (grant.identity, grant.approved_content_sha256, grant.issue_content_rule) != (
            task.identity,
            task.content_sha256,
            rule,
        ):
            raise SyncConflict("sync grant does not match approved issue content")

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

    def reconcile_completion(
        self,
        task: IntakeTask,
        manifest: ManifestReference,
        merge: MergeProof,
        *,
        rule: IssueContentRule | None,
        expected_issue: LinearIssue,
    ) -> SyncResult:
        return self._reconcile(
            task.identity, manifest, recovery=False, settlement=(task, rule, merge, expected_issue)
        )

    def reconcile_failure(
        self,
        task: IntakeTask,
        manifest: ManifestReference,
        failure: BatchFailure,
        *,
        rule: IssueContentRule | None,
        expected_issue: LinearIssue,
    ) -> SyncResult:
        return self._reconcile(
            task.identity,
            manifest,
            recovery=False,
            settlement=(task, rule, failure, expected_issue),
        )

    def recover(self, identity: IssueIdentity, manifest: ManifestReference) -> SyncResult:
        """Explicit metadata-only permission; never approves the resulting content digest."""
        return self._reconcile(identity, manifest, recovery=True)

    def _reconcile(
        self,
        identity: IssueIdentity,
        manifest: ManifestReference,
        *,
        recovery: bool,
        settlement: tuple[
            IntakeTask, IssueContentRule | None, MergeProof | BatchFailure, LinearIssue
        ]
        | None = None,
    ) -> SyncResult:
        current = self._current(identity, manifest)
        expected_issue: LinearIssue | None = None
        if settlement is not None:
            task, rule, proof, expected_issue = settlement
            self._require_approval(current.grant, task, rule)
            if isinstance(proof, BatchFailure):
                self._verify_failure(current.projection, task, proof)
            else:
                self._verify_completion(current.projection, proof)
        if recovery and not current.grant.allow_recovery:
            raise SyncConflict("explicit current metadata recovery authority required")
        projection = canonical_projection(current.projection)
        status, phase = desired_state(projection)
        issue = self._client.issue(identity)
        self._validate_issue(issue, identity)
        if expected_issue is not None:
            self._require_same_issue(issue, expected_issue)
        checkpoint = self._checkpoints.read(identity)
        if recovery and checkpoint is None:
            raise SyncConflict("persisted checkpoint required for recovery")
        if checkpoint is not None and checkpoint.identity != identity:
            raise SyncConflict("checkpoint identity mismatch")
        requirements_v1 = current.grant.issue_content_rule == REQUIREMENTS_V1
        if (
            requirements_v1
            and acceptance_content_digest(
                issue.title,
                requirements_description(issue.description, checkpoint),
                rule=REQUIREMENTS_V1,
            )
            != current.grant.approved_content_sha256
        ):
            raise SyncConflict("approved requirements changed; explicit manifest refresh required")
        if requirements_v1 and checkpoint is not None:
            if checkpoint.expected_issue_version is None:
                raise SyncConflict("versioned persisted execution log intent required")
            if not checkpoint.confirmed:
                already_written = render_block(checkpoint.projection) in issue.description
                unchanged_version = checkpoint.expected_issue_version == issue.version
                # A missing intended block is safe to retry only on the exact
                # original issue version. A readback of that block must be newer.
                if unchanged_version != (not already_written):
                    raise SyncConflict("execution log changed while write outcome was uncertain")
        catalog = self._client.phase_catalog()
        if (
            settlement is not None
            and checkpoint is not None
            and checkpoint.confirmed
            and checkpoint.projection == projection
        ):
            self._verify_phase(issue, projection, catalog)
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
        if (
            settlement is not None
            and not requirements_v1
            and changed
            and acceptance_content_digest(issue.title, issue.description)
            != current.grant.approved_content_sha256
        ):
            raise SyncConflict(
                "explicit approved manifest refresh required before completion write"
            )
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
            if requirements_v1:
                self._verify_phase(issue, checkpoint.projection, catalog)
            checkpoint = self._checkpoints.confirm(checkpoint)
        if changed:
            checkpoint = self._checkpoints.prepare(
                identity,
                projection,
                hashlib.sha256(issue.description.encode()).hexdigest(),
                checkpoint,
                recovery=recovery,
                expected_issue_version=issue.version if requirements_v1 else None,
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
            if requirements_v1 and observed.version == issue.version:
                raise SyncConflict("sync version did not advance at write")
            if (requirements_v1 or settlement is not None) and self._current(
                identity, manifest
            ) != current:
                raise SyncConflict("sync authority changed after write; reconcile before retry")
            self._checkpoints.confirm(checkpoint)
        digest = acceptance_content_digest(issue.title, description)
        return SyncResult(
            changed=changed,
            status=status,
            phase=phase,
            observed_content_sha256=digest,
            manifest_refresh_required=(
                not requirements_v1 and digest != current.grant.approved_content_sha256
            ),
        )

    def verify_synchronized(
        self, identity: IssueIdentity, manifest: ManifestReference
    ) -> AuthorizedIssueProjection:
        """Read-only integration gate; no cached mirror or implicit refresh."""
        current, _, _ = self._verified_readback(identity, manifest)
        return current

    def verify_synchronized_result(
        self, identity: IssueIdentity, manifest: ManifestReference
    ) -> SyncResult:
        """Return the full observed content digest after the exact readback gate."""
        current, issue, _ = self._verified_readback(identity, manifest)
        status, phase = desired_state(current.projection)
        return SyncResult(
            changed=False,
            status=status,
            phase=phase,
            observed_content_sha256=acceptance_content_digest(issue.title, issue.description),
            manifest_refresh_required=False,
        )

    @staticmethod
    def _verify_phase(
        issue: LinearSyncView, projection: IssueProjection, catalog: PhaseCatalog
    ) -> None:
        status, phase = desired_state(projection)
        managed_labels = {label.id for label in catalog.labels} | set(catalog.retired_phase_ids)
        expected = {label.id for label in catalog.labels if label.name == phase}
        if issue.status != status or set(issue.label_ids) & managed_labels != expected:
            raise SyncConflict("verified execution log status or phase readback changed")

    def verify_completed_requirements(
        self,
        task: IntakeTask,
        manifest: ManifestReference,
        *,
        merge: MergeProof,
        rule: IssueContentRule | None,
        expected_issue: LinearIssue,
    ) -> str:
        current, requirements = self._verified_task_readback(task, manifest, expected_issue, rule)
        self._verify_completion(current.projection, merge)
        return requirements

    def verify_failed_requirements(
        self,
        task: IntakeTask,
        manifest: ManifestReference,
        *,
        failure: BatchFailure,
        rule: IssueContentRule | None,
        expected_issue: LinearIssue,
    ) -> str:
        current, requirements = self._verified_task_readback(task, manifest, expected_issue, rule)
        self._verify_failure(current.projection, task, failure)
        return requirements

    @staticmethod
    def _verify_failure(
        projection: IssueProjection, task: IntakeTask, failure: BatchFailure
    ) -> None:
        projection = canonical_projection(projection)
        if (
            task.identity.identifier != failure.issue_id
            or desired_state(projection) != ("In Progress", AgentPhase.IDLE)
            or projection.integration is not None
            or not failure.attempts
        ):
            raise SyncConflict("exact stopped failure projection required")
        attempts = {item.attempt_id: item for item in projection.attempts}
        for expected in failure.attempts:
            attempt = attempts.get(str(expected.attempt_id))
            if (
                attempt is None
                or attempt.operation != ("attempt" if expected.registered else "preparation")
                or (attempt.role, attempt.correction, attempt.base_sha)
                != (expected.role, expected.correction, expected.base_sha)
                or attempt.outcome != expected.log_outcome
                or attempt.merge_sha is not None
                or (
                    attempt.candidate_sha is not None
                    and attempt.candidate_sha != expected.candidate_sha
                )
            ):
                raise SyncConflict("exact stopped failure attempt history required")

    @staticmethod
    def _verify_completion(projection: IssueProjection, merge: MergeProof) -> None:
        proof = projection.integration
        if (
            proof is None
            or desired_state(projection) != ("Done", None)
            or (proof.head_sha, proof.base_sha, proof.merge_sha)
            != (merge.head, merge.base, merge.merge_sha)
        ):
            raise SyncConflict("verified exact integration and cleanup projection required")

    def verify_active_requirements(
        self,
        task: IntakeTask,
        manifest: ManifestReference,
        expected_issue: LinearIssue,
        *,
        rule: IssueContentRule | None,
    ) -> str:
        if self._checkpoints.read(task.identity) is None:
            # There is no registered log yet. Hash the exact original bytes.
            requirements = requirements_description(expected_issue.description)
            if (
                acceptance_content_digest(expected_issue.title, requirements, rule=rule)
                != task.content_sha256
            ):
                raise SyncConflict(
                    "approved requirements changed; explicit manifest refresh required"
                )
            return requirements
        return self._verified_task_readback(task, manifest, expected_issue, rule)[1]

    @staticmethod
    def _require_same_issue(observed: LinearSyncView, expected: LinearIssue) -> None:
        if (
            observed.identity,
            observed.project_id,
            observed.title,
            observed.description,
            observed.status,
            observed.archived,
        ) != (
            expected.identity,
            expected.project_id,
            expected.title,
            expected.description,
            expected.state,
            expected.archived,
        ):
            raise SyncConflict("inconsistent issue readback across Linear transports")

    def _verified_task_readback(
        self,
        task: IntakeTask,
        manifest: ManifestReference,
        expected_issue: LinearIssue,
        rule: IssueContentRule | None,
    ) -> tuple[AuthorizedIssueProjection, str]:
        current, observed, requirements = self._verified_readback(
            task.identity, manifest, approval=(task, rule)
        )
        self._require_same_issue(observed, expected_issue)
        return current, requirements

    def _verified_readback(
        self,
        identity: IssueIdentity,
        manifest: ManifestReference,
        *,
        approval: tuple[IntakeTask, IssueContentRule | None] | None = None,
    ) -> tuple[AuthorizedIssueProjection, LinearSyncView, str]:
        current = self._current(identity, manifest)
        if approval is not None:
            task, rule = approval
            self._require_approval(current.grant, task, rule)
        projection = canonical_projection(current.projection)
        checkpoint = self._checkpoints.read(identity)
        if checkpoint is None or checkpoint.identity != identity or not checkpoint.confirmed:
            raise SyncConflict("confirmed persisted synchronization required before integration")
        validate_history(checkpoint.projection, projection)
        if checkpoint.projection != projection:
            raise SyncConflict("current authoritative history is not synchronized")
        issue = self._client.issue(identity)
        self._validate_issue(issue, identity)
        reconcile_description(issue.description, projection, checkpoint=checkpoint)
        rule = current.grant.issue_content_rule
        requirements = issue.description
        catalog = None
        if rule == REQUIREMENTS_V1:
            if (
                checkpoint.expected_issue_version is None
                or checkpoint.expected_issue_version == issue.version
            ):
                raise SyncConflict("versioned execution log write readback required")
            requirements = requirements_description(issue.description, checkpoint)
            catalog = self._client.phase_catalog()
            self._verify_phase(issue, projection, catalog)
        if (
            acceptance_content_digest(issue.title, requirements, rule=rule)
            != current.grant.approved_content_sha256
        ):
            raise SyncConflict("explicit approved manifest refresh required before integration")
        if (
            self._current(identity, manifest) != current
            or self._checkpoints.read(identity) != checkpoint
            or (catalog is not None and self._client.phase_catalog() != catalog)
        ):
            raise SyncConflict("synchronization authority/checkpoint changed during verification")
        return current, issue, requirements
