"""Read-only bounded selection gates. Scheduler/ledgers retain dispatch authority."""

from datetime import datetime
from typing import Protocol, get_args
from uuid import UUID

from pydantic import ValidationError

from orchestrator.application.authorization import dispatch_base, require_manifest_policy
from orchestrator.application.model_recommendations import recommend_models
from orchestrator.application.policy_packets import pin_batch
from orchestrator.application.quota import decide_quota
from orchestrator.application.subscription_quota import assess_subscription
from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDenied,
    DispatchBaseProof,
    Model,
    TaskPermission,
)
from orchestrator.domain.credits import CreditPermit
from orchestrator.domain.intake import ORCHESTRATOR_PROJECT, ORCHESTRATOR_REPOSITORY
from orchestrator.domain.model_capabilities import CapabilityCatalog, ModelCapability
from orchestrator.domain.model_routing import (
    CandidateRoutingEvidence,
    RoutingConfiguration,
    RoutingDecision,
    RoutingObservation,
    RoutingRequest,
)
from orchestrator.domain.quota import QuotaContext
from orchestrator.policies import load_policy


class RoutingAuthority(Protocol):
    def current_time(self) -> datetime: ...
    def current_manifest(self, batch_id: UUID) -> ApprovedManifest | None: ...


class RoutingConfigurationSource(Protocol):
    """Current reviewed internal configuration, never a request-supplied policy."""

    def current(self, batch_id: UUID) -> RoutingConfiguration | None: ...


class BatchBaseAuthority(Protocol):
    def current_base(self, batch_id: UUID, issue_id: str) -> DispatchBaseProof | None: ...


class RoutingResources(Protocol):
    """Current scoped trusted observations; missing verifiers return None.

    Never derive consumption bounds from LLM-52 estimates, elapsed time or tier.
    This port cannot enable the literal-false LLM-48 funding contracts.
    """

    def observe(self, request: RoutingRequest, profile: ModelCapability) -> RoutingObservation: ...
    def validate_credit(self, reservation_id: UUID) -> CreditPermit: ...


class RoutingDenied(ValueError):
    """No new selection; current authorization refresh or manual planning required."""


class BoundedModelRouter:
    def __init__(
        self,
        authority: RoutingAuthority,
        configuration: RoutingConfigurationSource,
        resources: RoutingResources,
        bases: BatchBaseAuthority | None = None,
    ) -> None:
        self._authority, self._configuration = authority, configuration
        self._resources = resources
        self._bases = bases
        # Persisted approval/expiry decisions share the authority's time domain.
        self._clock = authority.current_time

    def _current(
        self, request: RoutingRequest
    ) -> tuple[ApprovedManifest, RoutingConfiguration, TaskPermission]:
        manifest = self._authority.current_manifest(request.batch_id)
        config = self._configuration.current(request.batch_id)
        if manifest is None or config is None:
            raise RoutingDenied("missing current authorization or configuration")
        # Round-trip even copied/constructed nested objects; no cached objects
        # or schema-valid provenance strings are execution permission.
        manifest = ApprovedManifest.model_validate(manifest.model_dump())
        config = RoutingConfiguration.model_validate(config.model_dump())
        try:
            require_manifest_policy(manifest)
        except AuthorizationDenied as exc:
            raise RoutingDenied(str(exc)) from None
        now = self._clock()
        proof = (
            self._bases.current_base(request.batch_id, request.identity.identifier)
            if self._bases
            else None
        )
        if (
            manifest.batch_id != request.batch_id
            or manifest.revision != request.manifest_revision
            or manifest.digest != request.manifest_hash
            or dispatch_base(manifest, proof, request.identity.identifier) != request.base_sha
            or proof != request.integration_base
            or manifest.routing_configuration_hash != config.digest
            or manifest.policy_revision != request.engineering_policy_reference
            or config.digest != request.configuration_hash
            or not manifest.approved_at <= now
            or not manifest.not_before <= now < manifest.expires_at
        ):
            raise RoutingDenied(
                "stale approval or material change requires explicit manifest refresh"
            )
        task = next(
            (
                t
                for t in manifest.tasks
                if (t.issue_id, t.role) == (request.identity.identifier, request.role)
            ),
            None,
        )
        facts = next((t for t in config.tasks if t.task.identity == request.identity), None)
        if (
            task is None
            or facts is None
            or task.scope_hash != request.scope_hash
            or facts.task.content_sha256 != request.scope_hash
            or facts.project_id != str(ORCHESTRATOR_PROJECT)
            or facts.repository != ORCHESTRATOR_REPOSITORY
        ):
            raise RoutingDenied("issue, role, scope or project not explicitly approved")
        if (
            request.deadline > task.deadline
            or request.time_budget_seconds > task.time_budget_seconds
            or (request.deadline - now).total_seconds() < request.time_budget_seconds
        ):
            raise RoutingDenied("deadline or attempt budget insufficient/outside approval")
        return manifest, config, task

    def _candidate(
        self,
        request: RoutingRequest,
        profile: ModelCapability,
        permission: TaskPermission,
    ) -> CandidateRoutingEvidence:
        reasons: list[str] = []
        envelope = (
            profile.provider == "codex"
            and profile.model in get_args(Model)
            and profile.reasoning == profile.tier
            and profile.tier not in {"max", "ultra"}
            and any(
                profile.model == m.model and profile.reasoning in m.efforts
                for m in permission.models
            )
        )
        if not envelope:
            return CandidateRoutingEvidence(
                profile=profile,
                envelope_eligible=False,
                quota=None,
                reasons=("unsupported model/provider/tier or outside approved role envelope",),
            )
        ability = next(item for item in profile.roles if item.role == request.role)
        if ability.duration_minutes is None:
            reasons.append("duration_unknown")
        elif ability.duration_minutes.high * 60 > min(
            request.time_budget_seconds, (request.deadline - self._clock()).total_seconds()
        ):
            reasons.append("expected_duration_exceeds_deadline_or_budget")
        quota = None
        try:
            observation = self._resources.observe(request, profile)
            observation = RoutingObservation.model_validate(observation.model_dump())
            if (observation.attempt_id, observation.profile_id) != (request.attempt_id, profile.id):
                raise RoutingDenied("runtime observation identity mismatch")
            if not (
                observation.observed_at <= self._clock() < observation.valid_until
                and (self._clock() - observation.observed_at).total_seconds() < 30
            ):
                raise RoutingDenied("runtime observation stale")
            capability = observation.capability
            if (
                capability is None
                or not capability.version
                or not all(
                    (
                        capability.validated_version,
                        capability.subscription_authentication,
                        capability.model_selection,
                        capability.reasoning_selection,
                        capability.permission_profiles,
                        capability.headless,
                        capability.structured_events,
                        capability.structured_results,
                        capability.session_resume,
                        capability.quota_telemetry,
                        capability.cancellation,
                        capability.deadlines,
                        capability.monotonic_timing,
                    )
                )
            ):
                reasons.append("current_runtime_capability_unsupported")
            if observation.quota_state is None:
                reasons.append("shared_quota_state_missing")
            else:
                shared = assess_subscription(
                    observation.quota_state,
                    observation.quota,
                    observation.consumption,
                    self._clock(),
                )
                quota = decide_quota(
                    QuotaContext(
                        operation="dispatch",
                        reservation=observation.reservation,
                        available_at=self._clock(),
                        deadline=request.deadline,
                        prior=shared.decision,
                    ),
                    observation.quota,
                    observation.consumption,
                    self._clock(),
                )
                if quota.action != "dispatch":
                    reasons.append("quota_" + quota.reason)
            funding = observation.funding
            if (
                funding is None
                or (funding.attempt_id, funding.model, funding.reasoning, funding.funding_mode)
                != (request.attempt_id, profile.model, profile.reasoning, request.funding_mode)
                or not 0 <= (self._clock() - funding.evaluated_at).total_seconds() < 30
            ):
                reasons.append("funding_missing_stale_or_mismatched")
            # LLM-48 has no established prospective funding verifier. No fixture,
            # estimate, credit permission or preference may turn this into True.
            if funding is None or funding.dispatch_enabled is not True:
                reasons.append("funding_capability_gap")
            if request.funding_mode == "credits":
                if observation.credit_reservation_id is None:
                    reasons.append("credit_reservation_missing")
                else:
                    permit = CreditPermit.model_validate(
                        self._resources.validate_credit(
                            observation.credit_reservation_id
                        ).model_dump()
                    )
                    if (
                        permit.reservation_id != observation.credit_reservation_id
                        or not permit.evaluated_at <= self._clock() < permit.valid_until
                        or permit.live_dispatch_enabled is not True
                    ):
                        reasons.append("credit_denied_or_dispatch_disabled")
        except Exception:
            # Unknown port/read/commit state is a denial, never a fallback path.
            reasons.append("runtime_or_funding_unavailable")
        return CandidateRoutingEvidence(
            profile=profile, envelope_eligible=envelope, quota=quota, reasons=tuple(reasons)
        )

    def route(self, request: RoutingRequest) -> RoutingDecision:
        try:
            request = RoutingRequest.model_validate(request.model_dump())
            now = self._clock()
            if now.tzinfo is None or now.utcoffset() is None:
                raise RoutingDenied("aware current clock required")
            manifest, config, permission = self._current(request)
            facts = next(t for t in config.tasks if t.task.identity == request.identity)
            plan = recommend_models(facts, config.catalog, config.policy, config.preferences)
            recommendation = plan.recommendations[0 if request.role == "DEV" else 1]
            if plan.manual_planning_reasons:
                raise RoutingDenied(
                    "manual planning required; never downgrade exceptional technical need"
                )
            assessments: list[CandidateRoutingEvidence] = []
            for profile in sorted(config.catalog.models, key=lambda p: p.id):
                single = CapabilityCatalog(
                    revision=config.catalog.revision,
                    source=config.catalog.source,
                    models=(profile,),
                )
                fit = recommend_models(facts, single, config.policy, config.preferences)
                role_fit = fit.recommendations[0 if request.role == "DEV" else 1]
                if role_fit.technical_best_fit is None:
                    continue
                assessments.append(self._candidate(request, profile, permission))
            # Rank only candidates meeting every non-funding constraint; funding
            # gaps remain explicit and block executable selection below.
            diagnostic = [
                a.profile
                for a in assessments
                if a.envelope_eligible
                and all(r.startswith(("funding_", "credit_")) for r in a.reasons)
            ]
            best = recommendation.technical_best_fit
            if config.optimization == "faster":

                def rank(p: ModelCapability) -> tuple[float, str]:
                    ability = next(r for r in p.roles if r.role == request.role)
                    return ability.duration_minutes.high if ability.duration_minutes else float(
                        "inf"
                    ), p.id
            else:

                def rank(p: ModelCapability) -> tuple[float, str]:
                    # Preserve founder's best fit unless a comparable configured
                    # resource scale proves another adequate option less costly.
                    if best is not None and p.id == best.id:
                        return -1, p.id
                    if (
                        best is not None
                        and p.resource_scale == best.resource_scale
                        and p.resource_units is not None
                    ):
                        return p.resource_units, p.id
                    return float("inf"), p.id

            diagnostic.sort(key=rank)
            candidate = diagnostic[0] if diagnostic else None
            if (
                config.optimization == "sustainable"
                and best in diagnostic
                and (best is not None and best.resource_units is None)
            ):
                candidate = best
            # All control reads are repeated. No current authority is cached as
            # permission. Scheduler must independently re-read again at dispatch.
            final_manifest, final_config, _ = self._current(request)
            if final_manifest != manifest or final_config != config:
                raise RoutingDenied("authority changed during routing; refresh required")
            return RoutingDecision(
                policy_pin=pin_batch(manifest, load_policy(), request.integration_base),
                request=request,
                evaluated_at=self._clock(),
                planned_profile=best,
                constrained_candidate=candidate,
                selected_profile=None,
                candidates=tuple(assessments),
                reasons=("live_funding_unverified_execution_deferred",),
                rationale=(
                    f"Founder optimization: {config.optimization}; role {request.role}; "
                    f"floor {recommendation.quality_floor}.",
                    "Only current approved, supported quality-qualified ordinary models "
                    "are considered.",
                    "Candidate estimates remain scenarios, not conservative quota bounds "
                    "or measured consumption.",
                    "No additional Extra High/lower approval inside the current envelope; "
                    "no escalation/fallback.",
                    "Selection cannot authorize or reserve execution; independent "
                    "scheduler/ledger checks remain mandatory.",
                ),
            )
        except RoutingDenied:
            raise
        except (ValidationError, TypeError, ValueError, AttributeError):
            raise RoutingDenied("invalid current routing input; fail closed") from None
        except Exception:
            raise RoutingDenied(
                "current routing authority/resources unavailable; fail closed"
            ) from None
