"""Deterministic packet preparation; current control-service gates remain required."""

from datetime import datetime, timedelta

from pydantic import ValidationError

from orchestrator.application.authorization import evaluate_authorization, require_manifest_policy
from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDenied,
    DispatchBaseProof,
    ExceptionalApproval,
)
from orchestrator.domain.jobs import JobClaim
from orchestrator.domain.policy import (
    BatchPolicyPin,
    EngineeringPolicy,
    FundingConstraints,
    PacketAttempt,
    PolicyRejected,
    TaskPacket,
    TaskSnapshot,
)
from orchestrator.policies import validate_policy


def pin_batch(
    manifest: ApprovedManifest,
    policy: EngineeringPolicy,
    integration_base: DispatchBaseProof | None = None,
) -> BatchPolicyPin:
    """Bind the content hash through the existing immutable manifest field.

    This is derived from an already approved snapshot, never a new approval.
    Callers must persist/reuse the pin and recheck current authority at use time.
    """
    try:
        policy = validate_policy(policy)
        manifest = ApprovedManifest.model_validate(manifest.model_dump(warnings="none"))
        if manifest.policy_revision != policy.manifest_reference:
            raise PolicyRejected("manifest_policy_pin_mismatch")
        routing_hash = require_manifest_policy(manifest)
        if integration_base is not None:
            from orchestrator.application.authorization import dispatch_base

            dispatch_base(manifest, integration_base, integration_base.issue_id)
        return BatchPolicyPin(
            batch_id=manifest.batch_id,
            manifest_revision=manifest.revision,
            manifest_hash=manifest.digest,
            policy_revision=policy.revision,
            policy_hash=policy.digest,
            routing_configuration_hash=routing_hash,
            integration_base=integration_base,
        )
    except (ValidationError, AuthorizationDenied, TypeError, ValueError, AttributeError):
        raise PolicyRejected("invalid_policy_or_manifest") from None


def compile_packet(
    policy: EngineeringPolicy,
    manifest: ApprovedManifest,
    claim: JobClaim,
    attempt: PacketAttempt,
    task: TaskSnapshot,
    now: datetime,
    *,
    exceptional: ExceptionalApproval | None = None,
    lifecycle_round: int | None = None,
) -> TaskPacket:
    """Compile only exact approved data, never mutable descriptions as instructions.

    No DB, provider, approval write, lifecycle transition or dispatch is performed.
    The manifest/claim/session inputs come from trusted control code, not agents.
    """
    try:
        policy = validate_policy(policy)
        manifest = ApprovedManifest.model_validate(manifest.model_dump(warnings="none"))
        claim = JobClaim.model_validate(claim.model_dump(warnings="none"))
        attempt = PacketAttempt.model_validate(attempt.model_dump(warnings="none"))
        task = TaskSnapshot.model_validate(task.model_dump(warnings="none"))
        if attempt.policy_pin != pin_batch(manifest, policy, attempt.policy_pin.integration_base):
            raise PolicyRejected("attempt_policy_pin_mismatch")
        if task.mode == "autonomous" and (
            task.topology != "flat" or task.risk != "low" or attempt.reasoning in {"max", "ultra"}
        ):
            raise PolicyRejected("unsupported_autonomous_task_do_not_flatten_or_downgrade")
        job, owned = claim.job, claim.attempt
        if task.issue_id != job.issue_id or task.digest != job.scope_hash:
            raise PolicyRejected("task_acceptance_snapshot_mismatch")
        permission = next(
            (t for t in manifest.tasks if (t.issue_id, t.role) == (job.issue_id, job.role)), None
        )
        if permission is None or task.scope != permission.scope:
            raise PolicyRejected("task_not_explicitly_approved")
        if (
            (attempt.attempt_id, attempt.role, attempt.number, attempt.model, attempt.reasoning)
            != (owned.attempt_id, owned.role, owned.attempt_number, owned.model, owned.reasoning)
            or attempt.correction_round
            != (attempt.number - 1 if lifecycle_round is None else lifecycle_round)
            or (
                lifecycle_round is not None
                and (type(lifecycle_round) is not int or not 0 <= lifecycle_round <= 3)
            )
            or attempt.deadline > owned.deadline
            or attempt.time_budget_seconds > job.time_budget_seconds
            or attempt.deadline > owned.claimed_at + timedelta(seconds=attempt.time_budget_seconds)
            or not owned.claimed_at <= now < attempt.deadline
            or (attempt.deadline - owned.claimed_at).total_seconds() > 1800
        ):
            raise PolicyRejected("attempt_scope_budget_or_deadline_mismatch")
        if attempt.role == "REV":
            target = attempt.review_target
            if (
                attempt.sandbox != "read-only"
                or target is None
                or target.implementation_attempt_id == attempt.attempt_id
                or target.implementation_session_id == attempt.session_id
                or target.base_sha != job.base_sha
            ):
                raise PolicyRejected("independent_exact_head_base_review_required")
        elif attempt.review_target is not None:
            raise PolicyRejected("DEV_cannot_claim_independent_review")
        decision = evaluate_authorization(
            manifest,
            job,
            owned,
            now,
            exceptional,
            integration_base=attempt.policy_pin.integration_base,
        )
        return TaskPacket(
            project_id=manifest.project_id,
            repository=manifest.repository,
            attempt=attempt,
            base_sha=job.base_sha,
            scope_hash=task.digest,
            common_instructions=policy.common,
            role_instructions=next(r.instructions for r in policy.roles if r.role == attempt.role),
            task_data=task,
            compiled_at=now,
            authorization_snapshot_valid_until=decision.valid_until,
            max_attempts=min(job.max_attempts, permission.max_attempts, 4),
            funding=FundingConstraints(),
        )
    except (ValidationError, AuthorizationDenied, TypeError, ValueError, AttributeError):
        raise PolicyRejected("invalid_or_unauthorized_task_packet") from None


def verify_packet(
    packet: TaskPacket,
    policy: EngineeringPolicy,
    manifest: ApprovedManifest,
    claim: JobClaim,
    attempt: PacketAttempt,
    task: TaskSnapshot,
    now: datetime,
    *,
    exceptional: ExceptionalApproval | None = None,
    lifecycle_round: int | None = None,
) -> TaskPacket:
    """Verify transported/stored output against trusted inputs, not its own claims.

    Schema validity alone does not authenticate instructions or authority. Rebuild
    at the recorded compilation time and check current bounded eligibility again.
    Persisted revocation/session authentication still belong to trusted control.
    """
    try:
        packet = TaskPacket.model_validate(packet.model_dump(warnings="none"))
        if not packet.compiled_at <= now < packet.authorization_snapshot_valid_until:
            raise PolicyRejected("packet_stale_or_future")
        expected = compile_packet(
            policy,
            manifest,
            claim,
            attempt,
            task,
            packet.compiled_at,
            exceptional=exceptional,
            lifecycle_round=lifecycle_round,
        )
        if packet != expected:
            raise PolicyRejected("packet_content_or_trusted_context_changed")
        compile_packet(
            policy,
            manifest,
            claim,
            attempt,
            task,
            now,
            exceptional=exceptional,
            lifecycle_round=lifecycle_round,
        )
        return packet
    except (ValidationError, TypeError, ValueError, AttributeError):
        raise PolicyRejected("invalid_transported_task_packet") from None
