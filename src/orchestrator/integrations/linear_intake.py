"""Scoped read-only Linear adapter. No queue, mutation or dispatch capability."""

import hashlib
import json
from collections.abc import Callable
from datetime import datetime
from typing import Protocol
from uuid import UUID

from orchestrator.application.linear_sync import SyncConflict, requirements_description
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    REQUIREMENTS_V1,
    BacklogCandidate,
    BacklogPage,
    IntakeManifest,
    IntakeMapping,
    IntakeTask,
    IssueIdentity,
    LinearIssue,
    ManifestReference,
    SupDiscoveryHandoff,
    acceptance_content_digest,
)


class IntakeRejected(ValueError):
    """Deterministic denial; messages never contain source descriptions."""


class CurrentIntakeAuthority(Protocol):
    def current(self, batch_id: UUID) -> IntakeManifest | None:
        """Read current authenticated authority; None for revoked/missing approval.

        Must read through to the trusted store on every call, without caching an
        old approval. An agent-provided manifest or provenance string is invalid.
        """
        ...


class LinearReadClient(Protocol):
    """Read transport normalizes complete responses, including all dependencies.

    Implementations must reject GraphQL errors/partial or truncated relationship
    pages rather than interpreting missing data as an empty dependency set.
    """

    def issue(self, issue_id: UUID) -> LinearIssue | None: ...

    def backlog(self, project_id: UUID, *, first: int, after: str | None) -> BacklogPage: ...


class LinearIntakeAdapter:
    def __init__(
        self,
        client: LinearReadClient,
        authority: CurrentIntakeAuthority,
        clock: Callable[[], datetime],
        *,
        project_id: UUID = ORCHESTRATOR_PROJECT,
        repository: str = ORCHESTRATOR_REPOSITORY,
    ) -> None:
        if project_id != ORCHESTRATOR_PROJECT or repository != ORCHESTRATOR_REPOSITORY:
            raise IntakeRejected("unsupported configured project/repository")
        self._client = client
        self._authority = authority
        self._clock = clock

    def _current(self, reference: ManifestReference) -> IntakeManifest:
        manifest = self._authority.current(reference.batch_id)
        if manifest is None:
            raise IntakeRejected("missing current authorization")
        if manifest.reference != reference:
            raise IntakeRejected("stale manifest reference")
        if (
            manifest.project_id != ORCHESTRATOR_PROJECT
            or manifest.repository != ORCHESTRATOR_REPOSITORY
        ):
            raise IntakeRejected("manifest project/repository mismatch")
        now = self._clock()
        if now.tzinfo is None or now.utcoffset() is None:
            raise IntakeRejected("clock must be timezone aware")
        if not manifest.valid_from <= now < manifest.expires_at:
            raise IntakeRejected("authorization outside valid window")
        return manifest

    def require_unchanged(self, manifest: IntakeManifest) -> None:
        if self._current(manifest.reference) != manifest:
            raise IntakeRejected("authorization changed during read")

    @staticmethod
    def _identity(issue: LinearIssue | None, expected: IssueIdentity) -> LinearIssue:
        if issue is None or issue.identity != expected:
            raise IntakeRejected("unknown or mismatched issue identity")
        if issue.project_id != ORCHESTRATOR_PROJECT:
            raise IntakeRejected("issue project mismatch")
        if issue.archived:
            raise IntakeRejected("archived issue")
        return issue

    @staticmethod
    def _require_task_policy(manifest: IntakeManifest, task: IntakeTask) -> None:
        if manifest.mode == "autonomous" and (task.risk != "low" or task.kind != "ordinary"):
            raise IntakeRejected("unsupported autonomous task")
        if task.kind == "nested":
            raise IntakeRejected("unsupported supervised nested intake")

    def read_approved_issue(self, manifest: IntakeManifest, task: IntakeTask) -> LinearIssue:
        """Check the approved scope and current dependencies for existing batch work."""
        if task not in manifest.tasks:
            raise IntakeRejected("issue not explicitly authorized")
        self._require_task_policy(manifest, task)
        issue = self._identity(self._client.issue(task.identity.id), task.identity)
        self._verify_relationships(manifest, task, issue)
        self.require_unchanged(manifest)
        return issue

    def intake(self, reference: ManifestReference, identity: IssueIdentity) -> IntakeMapping:
        manifest = self._current(reference)
        task = next((task for task in manifest.tasks if task.identity == identity), None)
        if task is None:
            raise IntakeRejected("issue not explicitly authorized")
        self._require_task_policy(manifest, task)
        issue = self._identity(self._client.issue(identity.id), identity)
        # This is fresh intake only. Started/terminal/custom or inconsistent
        # states cannot become new work, even under an otherwise current grant.
        if (issue.state, issue.state_type) not in {
            ("Backlog", "backlog"),
            ("Todo", "unstarted"),
        }:
            raise IntakeRejected("target issue not eligible for new intake")
        try:
            description = (
                requirements_description(issue.description)
                if manifest.issue_content_rule == REQUIREMENTS_V1
                else issue.description
            )
            digest = acceptance_content_digest(
                issue.title, description, rule=manifest.issue_content_rule
            )
        except (SyncConflict, ValueError):
            raise IntakeRejected("unsupported or unregistered execution log") from None
        if digest != task.content_sha256:
            raise IntakeRejected("issue acceptance snapshot changed")
        self._verify_relationships(manifest, task, issue)
        self.require_unchanged(manifest)
        canonical = json.dumps(
            {
                "manifest": reference.model_dump(mode="json"),
                "issue": identity.model_dump(mode="json"),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return IntakeMapping(
            manifest=reference,
            identity=identity,
            content_sha256=task.content_sha256,
            base_sha=manifest.base_sha,
            mapping_key=hashlib.sha256(canonical.encode()).hexdigest(),
        )

    def _verify_relationships(
        self, manifest: IntakeManifest, task: IntakeTask, issue: LinearIssue
    ) -> None:
        if issue.created_at > manifest.approved_at:
            raise IntakeRejected("issue created after manifest approval")
        if issue.parent_id is not None or issue.child_ids:
            # No approved topology/route contract exists in this projection.
            # Keep all nested intake closed, including supervised requests.
            if manifest.mode == "autonomous":
                raise IntakeRejected("nested autonomous task")
            raise IntakeRejected("unsupported supervised nested intake")
        if set(issue.dependencies) != set(task.dependencies):
            raise IntakeRejected("dependency snapshot changed")
        for dependency in sorted(task.dependencies, key=lambda item: str(item.id)):
            ready = self._identity(self._client.issue(dependency.id), dependency)
            if ready.created_at > manifest.approved_at:
                raise IntakeRejected("dependency created after manifest approval")
            if ready.state != "Done" or ready.state_type != "completed":
                raise IntakeRejected("dependency not ready")

    def discover_backlog(
        self, reference: ManifestReference, *, first: int = 25, after: str | None = None
    ) -> SupDiscoveryHandoff:
        manifest = self._current(reference)
        if not manifest.backlog_discovery:
            raise IntakeRejected("backlog discovery not authorized")
        if type(first) is not int or not 1 <= first <= 100:
            raise IntakeRejected("backlog page limit must be 1..100")
        if after is not None and not 1 <= len(after) <= 1000:
            raise IntakeRejected("invalid backlog cursor")
        page = self._client.backlog(ORCHESTRATOR_PROJECT, first=first, after=after)
        if len(page.issues) > first:
            raise IntakeRejected("oversized backlog response")
        identities: dict[UUID, IssueIdentity] = {}
        identifiers: dict[str, UUID] = {}
        candidates: dict[UUID, BacklogCandidate] = {}
        authorized = {task.identity.id: task.identity for task in manifest.tasks}
        authorized_identifiers = {
            task.identity.identifier: task.identity for task in manifest.tasks
        }
        for issue in page.issues:
            self._identity(issue, issue.identity)
            if issue.state != "Backlog" or issue.state_type != "backlog":
                raise IntakeRejected("non-backlog discovery response")
            prior = identities.setdefault(issue.identity.id, issue.identity)
            prior_id = identifiers.setdefault(issue.identity.identifier, issue.identity.id)
            if prior != issue.identity or prior_id != issue.identity.id:
                raise IntakeRejected("conflicting discovery identities")
            for expected in (
                authorized.get(issue.identity.id),
                authorized_identifiers.get(issue.identity.identifier),
            ):
                if expected is not None and expected != issue.identity:
                    raise IntakeRejected("discovery conflicts with authorized identity")
            if issue.identity.id not in authorized:
                candidate = BacklogCandidate(identity=issue.identity, title=issue.title)
                if candidates.setdefault(issue.identity.id, candidate) != candidate:
                    raise IntakeRejected("conflicting duplicate discovery response")
        self.require_unchanged(manifest)
        return SupDiscoveryHandoff(
            manifest=reference,
            candidates=tuple(candidates[key] for key in sorted(candidates, key=str)),
            next_cursor=page.next_cursor,
        )
