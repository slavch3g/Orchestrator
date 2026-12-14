"""Narrow authenticated control transitions, never scheduler/merge authority."""

from collections.abc import Callable
from datetime import datetime
from typing import Protocol
from uuid import UUID

from orchestrator.application.linear_sync import MANAGED_MARKER, requirements_description
from orchestrator.application.model_routing import RoutingConfigurationSource
from orchestrator.application.supervisor import prepare_approved_manifest, validate_supervisor_draft
from orchestrator.domain.authorization import ApprovedManifest, AuthorizationDenied
from orchestrator.domain.control import (
    Capability,
    ControlCommand,
    ControlEvent,
    ControlReply,
    ControlSnapshot,
    ManifestDraft,
    Principal,
)
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    REQUIREMENTS_V1,
    IssueIdentity,
    LinearIssue,
    acceptance_content_digest,
)
from orchestrator.domain.policy import PolicyRejected
from orchestrator.policies import load_policy


class ControlDenied(ValueError):
    pass


class ReplayDenied(ControlDenied):
    pass


class PrincipalAuthority(Protocol):
    """Current principal with a nonserialized credential fingerprint binding."""

    def current(self, credential_id: UUID) -> Principal | None: ...


class ControlStore(Protocol):
    def transact(
        self,
        command: ControlCommand,
        principal: Principal,
        now: datetime,
        transition: Callable[[ControlSnapshot | None], ControlSnapshot],
    ) -> ControlSnapshot: ...
    def read(self, batch_id: UUID) -> ControlSnapshot | None: ...
    def evidence(self, batch_id: UUID) -> tuple[ControlEvent, ...]: ...


class ControlSafety(Protocol):
    """Trusted current facts; no candidate/model can supply these attestations."""

    def base_sha(self) -> str: ...
    def policy_sha256(self) -> str: ...
    def allowed_models(self) -> frozenset[str]: ...
    def quiescent(self, batch_id: UUID) -> bool: ...
    def issue(self, issue_id: UUID) -> LinearIssue | None: ...


class WorkerRequirements(Protocol):
    def verify_worker_requirements(
        self, draft: ManifestDraft, issues: tuple[LinearIssue, ...]
    ) -> tuple[tuple[LinearIssue, ...], frozenset[IssueIdentity]]: ...


class ControlService:
    def __init__(
        self,
        store: ControlStore,
        authority: PrincipalAuthority,
        safety: ControlSafety,
        clock: Callable[[], datetime],
        routing_configuration: RoutingConfigurationSource | None = None,
        worker_requirements: WorkerRequirements | None = None,
    ) -> None:
        self._store, self._authority, self._safety, self._clock = store, authority, safety, clock
        self._routing_configuration = routing_configuration
        self._worker_requirements = worker_requirements

    def _permit(self, principal: Principal, capability: Capability) -> None:
        now = self._clock()
        if (
            principal.credential_fingerprint is None
            or self._authority.current(principal.credential_id) != principal
            or principal.project_id != ORCHESTRATOR_PROJECT
            or principal.repository != ORCHESTRATOR_REPOSITORY
            or not principal.valid_from <= now < principal.expires_at
            or capability not in principal.capabilities
            or (capability == "authorize" and principal.kind != "owner")
            or (capability == "worker_connect") != (principal.kind == "worker")
        ):
            raise ControlDenied("current scoped capability required")

    def _manifest(self, draft: ManifestDraft, *, worker_connect: bool = False) -> None:
        now = self._clock()
        if (
            draft.project_id != ORCHESTRATOR_PROJECT
            or draft.repository != ORCHESTRATOR_REPOSITORY
            or draft.base_sha != self._safety.base_sha()
            or draft.policy_sha256 != self._safety.policy_sha256()
            or not set(draft.allowed_models) <= self._safety.allowed_models()
            or not draft.valid_from <= now < draft.expires_at
        ):
            raise ControlDenied("stale/out-of-scope manifest or unsupported policy/model")
        observed_tasks: dict[UUID, LinearIssue] = {}
        if draft.supervisor_plan is not None:
            configuration = (
                self._routing_configuration.current(draft.batch_id)
                if self._routing_configuration is not None
                else None
            )
            if configuration is None:
                raise ControlDenied("current trusted routing configuration required")
            identities = {t.identity.id for t in draft.tasks} | {
                d.id for t in draft.tasks for d in t.dependencies
            }
            issues = tuple(self._safety.issue(i) for i in sorted(identities, key=str))
            if any(i is None for i in issues):
                raise ControlDenied("current issue/dependency evidence required")
            try:
                issue_views = tuple(i for i in issues if i is not None)
                approved_ids = {t.identity.id for t in draft.tasks}
                completed: frozenset[IssueIdentity] = frozenset()
                if worker_connect and draft.issue_content_rule == REQUIREMENTS_V1:
                    if self._worker_requirements is not None:
                        issue_views, completed = (
                            self._worker_requirements.verify_worker_requirements(draft, issue_views)
                        )
                    elif any(
                        i.identity.id in approved_ids
                        and (
                            i.state_type == "completed"
                            or i.state == "Done"
                            or MANAGED_MARKER in i.description
                        )
                        for i in issue_views
                    ):
                        raise ControlDenied("trusted worker progress verification unavailable")
                    observed_tasks = {i.identity.id: i for i in issue_views}
                validate_supervisor_draft(
                    draft,
                    issue_views,
                    configuration,
                    load_policy(),
                    now,
                    verified_completed=completed,
                )
            except (ValueError, PolicyRejected, AuthorizationDenied):
                raise ControlDenied("invalid or changed SUP proposal") from None
        preceding = set()
        for task in draft.tasks:
            issue = observed_tasks.get(task.identity.id) or self._safety.issue(task.identity.id)
            if (
                task.risk != "low"
                or task.kind != "ordinary"
                or issue is None
                or issue.identity != task.identity
                or issue.project_id != ORCHESTRATOR_PROJECT
                or issue.archived
                or issue.created_at > now
                or issue.parent_id is not None
                or issue.child_ids
                or self._content_digest(draft, issue) != task.content_sha256
                or set(issue.dependencies) != set(task.dependencies)
            ):
                raise ControlDenied("unknown/changed issue or unsupported nested/exceptional task")
            for dependency in task.dependencies:
                if draft.supervisor_plan is not None and dependency in preceding:
                    # Proposal ordering is not runtime dependency readiness;
                    # LLM-66 must still wait for validated integration.
                    continue
                observed = self._safety.issue(dependency.id)
                if (
                    observed is None
                    or observed.identity != dependency
                    or observed.project_id != ORCHESTRATOR_PROJECT
                    or observed.archived
                    or observed.state != "Done"
                    or observed.state_type != "completed"
                ):
                    raise ControlDenied("dependency readiness required")
            preceding.add(task.identity)

    @staticmethod
    def _content_digest(draft: ManifestDraft, issue: LinearIssue) -> str:
        try:
            description = (
                requirements_description(issue.description)
                if draft.issue_content_rule == REQUIREMENTS_V1
                else issue.description
            )
            return acceptance_content_digest(
                issue.title, description, rule=draft.issue_content_rule
            )
        except ValueError:
            raise ControlDenied("unsupported or unregistered execution log") from None

    @staticmethod
    def _require_new_sup_content_rule(draft: ManifestDraft) -> None:
        if draft.supervisor_plan is not None and draft.issue_content_rule != REQUIREMENTS_V1:
            raise ControlDenied("new SUP approval requires an explicit requirements content rule")
        if draft.supervisor_plan is not None and draft.supervisor_plan.pilot_attempt_limit != 2:
            raise ControlDenied("new SUP approval requires a pinned pilot attempt limit")

    def execute(self, principal: Principal, command: ControlCommand) -> ControlReply:
        self._permit(principal, command.action)
        if (
            command.project_id != ORCHESTRATOR_PROJECT
            or command.repository != ORCHESTRATOR_REPOSITORY
        ):
            raise ControlDenied("unsupported command scope")

        def transition(current: ControlSnapshot | None) -> ControlSnapshot:
            self._permit(principal, command.action)
            if (
                command.action != "worker_connect"
                and (current.version if current else 0) != command.expected_version
            ):
                raise ControlDenied("stale control version")
            if command.action == "plan":
                assert command.draft is not None
                self._require_new_sup_content_rule(command.draft)
                self._manifest(command.draft)
                if (
                    current is None
                    and command.draft.supervisor_plan is not None
                    and command.draft.revision != 1
                ):
                    raise ControlDenied("initial SUP revision must be one")
                if current is not None and (
                    current.state not in {"planned", "paused"}
                    or command.draft.revision != current.manifest.revision + 1
                ):
                    raise ControlDenied(
                        "changed manifest requires paused/quiescent explicit revision"
                    )
                if not self._safety.quiescent(command.batch_id()):
                    raise ControlDenied("verified quiescence required")
                result = ControlSnapshot(
                    manifest=command.draft, version=command.expected_version + 1, state="planned"
                )
            else:
                if current is None or command.manifest != current.manifest.reference():
                    raise ControlDenied("exact current manifest reference required")
                if command.action == "worker_connect":
                    if principal.worker_id != command.worker_id or principal.worker_id is None:
                        raise ControlDenied("authenticated worker identity mismatch")
                    if (
                        current.state == "authorized"
                        and current.manifest.valid_from
                        <= self._clock()
                        < current.manifest.expires_at
                    ):
                        self._manifest(current.manifest, worker_connect=True)
                    # No queue/lease/dispatch endpoint is enabled by this ticket.
                    result = current
                elif command.action == "authorize":
                    if current.state != "planned" or not self._safety.quiescent(command.batch_id()):
                        raise ControlDenied("fresh planned manifest and verified stop required")
                    self._require_new_sup_content_rule(current.manifest)
                    self._manifest(current.manifest)
                    result = current.model_copy(
                        update={
                            "version": current.version + 1,
                            "state": "authorized",
                            "approved_by": principal.subject,
                            "approved_at": self._clock(),
                            "approved_manifest": command.manifest,
                            "approval_id": command.request_id,
                        }
                    )
                else:
                    if current.state == "cancelled":
                        raise ControlDenied("cancelled batch is terminal")
                    result = current.model_copy(
                        update={
                            "version": current.version + 1,
                            "state": "paused" if command.action == "pause" else "cancelled",
                        }
                    )
            self._permit(principal, command.action)
            return result

        result = self._store.transact(command, principal, self._clock(), transition)
        stop = (
            result.state != "authorized"
            or not result.manifest.valid_from <= self._clock() < result.manifest.expires_at
        )
        return ControlReply(
            request_id=command.request_id,
            reference=result.manifest.reference(),
            snapshot=result,
            worker_id=command.worker_id,
            stop_required=stop,
        )

    def approved_manifest(self, principal: Principal, batch_id: UUID) -> ApprovedManifest:
        """Internal authenticated handoff; no ledger writes or execution capability.

        Persisting/using this preparation still requires the existing trusted
        authorization boundary, current revocation checks and transactional gates.
        """
        self._permit(principal, "authorize")
        current = self._store.read(batch_id)
        if current is None or current.state != "authorized":
            raise ControlDenied("current authorized SUP manifest required")
        self._manifest(current.manifest)
        result = prepare_approved_manifest(current)
        self._permit(principal, "authorize")
        return result

    def status(self, principal: Principal, batch_id: UUID) -> ControlSnapshot:
        self._permit(principal, "read")
        result = self._store.read(batch_id)
        if result is None:
            raise ControlDenied("unknown scoped batch")
        self._permit(principal, "read")
        return result

    def evidence(self, principal: Principal, batch_id: UUID) -> tuple[ControlEvent, ...]:
        self.status(principal, batch_id)
        result = self._store.evidence(batch_id)
        self._permit(principal, "read")
        return result
