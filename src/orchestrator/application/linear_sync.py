"""Deterministic phase/history projection; remote content never grants authority."""

import base64
import hashlib
import html
from decimal import Decimal

from orchestrator.domain.linear_sync import (
    AgentPhase,
    AttemptRecord,
    EstimateRevision,
    IssueProjection,
    SyncCheckpoint,
)

BEGIN = "<!-- orchestrator-linear-sync:v1:start -->"
END = "<!-- orchestrator-linear-sync:v1:end -->"
STATE = "<!-- orchestrator-linear-sync-state:v1:"
MANAGED_MARKER = "<!-- orchestrator-linear-sync"


class SyncConflict(ValueError):
    """Fail closed and retry from current authoritative records, never blindly."""


def validate_attempt_update(old: AttemptRecord, new: AttemptRecord) -> None:
    if new.revision < old.revision or (new.revision == old.revision and new != old):
        raise SyncConflict("stale or conflicting attempt revision")
    for field in (
        "role",
        "operation",
        "correction",
        "provider",
        "model",
        "reasoning",
        "started_at",
        "ended_at",
        "candidate_sha",
        "base_sha",
        "merge_sha",
        "outcome",
    ):
        value = getattr(old, field)
        if value is not None and value != getattr(new, field):
            raise SyncConflict("immutable attempt history changed")
    if not set(old.evidence) <= set(new.evidence):
        raise SyncConflict("attempt evidence removed")
    if old.elapsed_seconds is not None:
        if new.elapsed_seconds is None or new.elapsed_seconds < old.elapsed_seconds:
            raise SyncConflict("attempt measurement regressed")
        if old.duration_complete and new.elapsed_seconds != old.elapsed_seconds:
            raise SyncConflict("completed duration changed")
    if old.duration_complete and not new.duration_complete:
        raise SyncConflict("completed duration became partial")


def canonical_projection(value: IssueProjection) -> IssueProjection:
    attempts: dict[str, AttemptRecord] = {}
    for record in sorted(value.attempts, key=lambda a: (a.attempt_id, a.revision)):
        record = record.model_copy(update={"evidence": tuple(sorted(set(record.evidence)))})
        previous = attempts.get(record.attempt_id)
        if previous is not None:
            validate_attempt_update(previous, record)
        attempts[record.attempt_id] = record
    estimates: dict[int, EstimateRevision] = {}
    for estimate in value.estimates:
        previous_estimate = estimates.setdefault(estimate.revision, estimate)
        if previous_estimate != estimate:
            raise SyncConflict("immutable estimate revision changed")
    if estimates and min(estimates) != 1:
        raise SyncConflict("original estimate revision missing")
    return value.model_copy(
        update={
            "attempts": tuple(attempts[key] for key in sorted(attempts)),
            "estimates": tuple(estimates[key] for key in sorted(estimates)),
        }
    )


def validate_history(old: IssueProjection, new: IssueProjection) -> None:
    if new.revision < old.revision or (new.revision == old.revision and new != old):
        raise SyncConflict("stale or conflicting issue projection")
    attempts = {attempt.attempt_id: attempt for attempt in new.attempts}
    for attempt in old.attempts:
        current = attempts.get(attempt.attempt_id)
        if current is None:
            raise SyncConflict("historical attempt missing")
        validate_attempt_update(attempt, current)
    estimates = {estimate.revision: estimate for estimate in new.estimates}
    if any(estimates.get(estimate.revision) != estimate for estimate in old.estimates):
        raise SyncConflict("original or revised estimate removed/changed")
    if not set(old.resolved_decision_ids) <= set(new.resolved_decision_ids):
        raise SyncConflict("founder decision history removed")
    if (
        old.pending_decision_id is not None
        and new.pending_decision_id != old.pending_decision_id
        and old.pending_decision_id not in new.resolved_decision_ids
    ):
        raise SyncConflict("explicit founder decision resolution required")


def desired_state(value: IssueProjection) -> tuple[str, AgentPhase | None]:
    approval_stage = value.stage == "approval" or (
        value.stage == "merged" and value.cleanup_activity == "approval"
    )
    if value.pending_decision_id is not None and not approval_stage:
        raise SyncConflict("unresolved founder decision cannot be ignored")
    if value.stage == "backlog":
        if value.attempts:
            raise SyncConflict("active history cannot be untouched backlog")
        return "Backlog", None
    if value.stage == "dev":
        if value.dev_phase not in {
            AgentPhase.INVESTIGATING,
            AgentPhase.IMPLEMENTING,
            AgentPhase.DEBUGGING,
            AgentPhase.VERIFYING,
        }:
            raise SyncConflict("invalid active DEV phase")
        return "In Progress", value.dev_phase
    if value.stage == "paused":
        return "In Progress", AgentPhase.IDLE
    if value.stage == "approval":
        if not value.pending_decision or value.pending_decision_id is None:
            raise SyncConflict("specific founder decision required")
        return "In Review", AgentPhase.APPROVAL
    if value.stage == "merged":
        proof = value.integration
        if proof is None or not proof.merged():
            raise SyncConflict("verified authorized reviewed integration required")
        for attempt_id, role in ((proof.dev_attempt_id, "DEV"), (proof.rev_attempt_id, "REV")):
            record = next((a for a in value.attempts if a.attempt_id == attempt_id), None)
            if (
                record is None
                or record.role != role
                or record.operation != "attempt"
                or record.outcome != "passed"
                or record.candidate_sha != proof.head_sha
                or record.base_sha != proof.base_sha
                or (record.merge_sha is not None and record.merge_sha != proof.merge_sha)
            ):
                raise SyncConflict("matching successful integrated DEV/REV records required")
        if value.cleanup_activity == "approval":
            if not value.pending_decision or value.pending_decision_id is None:
                raise SyncConflict("specific cleanup decision required")
            return "In Progress", AgentPhase.APPROVAL
        if value.pending_decision:
            raise SyncConflict("unresolved decision cannot be ignored")
        if proof.complete():
            cleanup = next(
                (a for a in value.attempts if a.attempt_id == proof.cleanup_attempt_id), None
            )
            if (
                cleanup is None
                or cleanup.operation != "cleanup"
                or cleanup.outcome != "passed"
                or cleanup.role not in {"DEV", "REV"}
                or cleanup.candidate_sha != proof.head_sha
                or cleanup.base_sha != proof.base_sha
                or cleanup.merge_sha != proof.merge_sha
            ):
                raise SyncConflict(
                    "distinct successful cleanup record must match integrated head/base/merge"
                )
            return "Done", None
        phase = AgentPhase.CLEANUP if value.cleanup_activity == "active" else AgentPhase.IDLE
        return "In Progress", phase
    attempt = next((a for a in value.attempts if a.attempt_id == value.current_attempt_id), None)
    role = "DEV" if value.stage == "dev_handoff" else "REV"
    if attempt is None or attempt.role != role or attempt.operation != "attempt":
        raise SyncConflict("current role attempt required for handoff/review")
    if value.stage == "review":
        if attempt.outcome is not None:
            raise SyncConflict("review is no longer active")
        return "In Review", AgentPhase.REVIEWING
    if value.stage == "changes_required":
        if attempt.outcome not in {
            "changes_required",
            "failed",
            "timed_out",
            "interrupted",
            "cancelled",
        }:
            raise SyncConflict("unsuccessful review outcome required")
        return "In Progress", AgentPhase.IDLE
    proof = value.integration
    if (
        attempt.outcome != "passed"
        or proof is None
        or not proof.acceptance_passed
        or not proof.ci_passed
        or attempt.candidate_sha != proof.head_sha
        or attempt.base_sha != proof.base_sha
        or (value.stage == "review_passed" and not proof.independent_rev_passed)
    ):
        raise SyncConflict("exact-head checks and role success required")
    return "In Review", AgentPhase.SUCCEEDED


def cell(value: object) -> str:
    if value is None:
        return "Unknown"
    return html.escape(str(value)).replace("|", "&#124;").replace("\r", "").replace("\n", "<br>")


def minutes(seconds: Decimal) -> str:
    return f"{seconds / 60:.2f}"


def variance(actual: Decimal | None, planned: Decimal | None) -> str:
    if actual is None or planned is None:
        return "Unknown"
    difference = actual - planned
    percent = f" ({difference / planned * 100:+.1f}%)" if planned > 0 else " (percentage N/A)"
    return f"{difference:+.2f}" + percent


def render_block(value: IssueProjection) -> str:
    lines = [
        BEGIN,
        "## Agent execution log",
        "",
        "Managed authoritative projection; success is not issue completion or authorization.",
        "Description edits require explicit approved manifest refresh before intake/continuation.",
        f"Lifecycle: {value.stage}; current attempt: {cell(value.current_attempt_id)}; "
        f"pending founder decision: {cell(value.pending_decision_id)} / "
        f"{cell(value.pending_decision)}.",
    ]
    if value.integration is not None:
        proof = value.integration
        lines += [
            f"Exact head/base: {proof.head_sha} / {proof.base_sha}; "
            f"verified merge: {cell(proof.merge_sha)}. "
            "Acceptance/CI/independent REV/merge authority: "
            f"{proof.acceptance_passed}/{proof.ci_passed}/"
            f"{proof.independent_rev_passed}/{proof.merge_authorized}.",
            f"Cleanup remote/local verified: {proof.remote_cleanup_verified}/"
            f"{proof.local_cleanup_verified}; logged: {proof.cleanup_logged}; "
            f"distinct cleanup attempt: {cell(proof.cleanup_attempt_id)}.",
        ]
    lines += [
        "",
        "| Role | Original plan (min) | Actual total (min) | Known subtotal (min) | "
        "Variance vs initial | Variance incl correction allowance | Latest forecast / variance |",
        "| -- | -- | -- | -- | -- | -- | -- |",
    ]
    baseline = value.estimates[0] if value.estimates else None
    latest = value.estimates[-1] if value.estimates else None
    roles = ["DEV", "REV"] + (["SUP"] if any(a.role == "SUP" for a in value.attempts) else [])
    for role in roles:
        records = [a for a in value.attempts if a.role == role]
        known = sum(
            (a.elapsed_seconds for a in records if a.elapsed_seconds is not None), Decimal(0)
        )
        complete = (
            value.history_complete
            and bool(records)
            and all(a.elapsed_seconds is not None and a.duration_complete for a in records)
        )
        actual = known / 60 if complete else None
        plan = (
            baseline.dev_minutes
            if baseline and role == "DEV"
            else baseline.rev_minutes
            if baseline and role == "REV"
            else None
        )
        allowance = (
            baseline.dev_correction_minutes
            if baseline and role == "DEV"
            else baseline.rev_correction_minutes
            if baseline and role == "REV"
            else None
        )
        total_plan = plan + allowance if plan is not None and allowance is not None else None
        forecast = (
            latest.dev_minutes
            if latest and role == "DEV"
            else latest.rev_minutes
            if latest and role == "REV"
            else None
        )
        lines.append(
            f"| {role} | {cell(plan)} | "
            f"{cell(f'{actual:.2f}' if actual is not None else None)} | "
            f"{minutes(known)} (partial if total unknown) | {variance(actual, plan)} | "
            f"{variance(actual, total_plan)} | {cell(forecast)} / {variance(actual, forecast)} |"
        )
    total_known = sum(
        (a.elapsed_seconds for a in value.attempts if a.elapsed_seconds is not None), Decimal(0)
    )
    issue_complete = (
        value.history_complete
        and bool(value.attempts)
        and all(a.duration_complete and a.elapsed_seconds is not None for a in value.attempts)
        and any(a.role == "DEV" for a in value.attempts)
        and any(a.role == "REV" for a in value.attempts)
    )
    cleanup_known = sum(
        (
            a.elapsed_seconds
            for a in value.attempts
            if a.operation == "cleanup" and a.elapsed_seconds is not None
        ),
        Decimal(0),
    )
    issue_plan = (
        baseline.dev_minutes + baseline.rev_minutes
        if baseline
        and baseline.dev_minutes is not None
        and baseline.rev_minutes is not None
        and "SUP" not in roles
        else None
    )
    issue_actual = total_known / 60 if issue_complete else None
    lines += [
        "",
        f"Issue effort total: {minutes(total_known) if issue_complete else 'Unknown'} min; "
        f"known subtotal {minutes(total_known)} min. "
        f"Cleanup known subtotal {minutes(cleanup_known)} min, included once in role totals. "
        "Partial measurements are lower bounds, never complete totals. "
        f"Issue variance vs original DEV+REV initial plan: {variance(issue_actual, issue_plan)}.",
        f"Separate CI: {cell(value.ci_seconds)} s; idle/queue: {cell(value.idle_seconds)} s; "
        f"issue calendar elapsed: {cell(value.issue_elapsed_seconds)} s. "
        "These are not added to agent effort.",
        "",
        "| Attempt | Role | Provider/model | Reasoning | Duration (min) | Outcome/evidence |",
        "| -- | -- | -- | -- | -- | -- |",
    ]
    for attempt in value.attempts:
        duration = (
            minutes(attempt.elapsed_seconds) if attempt.elapsed_seconds is not None else "Unknown"
        )
        if not attempt.duration_complete:
            duration += (
                " (partial; total unknown)"
                if attempt.elapsed_seconds is not None
                else " (total unknown)"
            )
        evidence = "; ".join(attempt.evidence)
        details = (
            f"{attempt.outcome or 'active/incomplete'}; revision {attempt.revision}; "
            f"correction {attempt.correction}; {attempt.operation}; "
            f"UTC {attempt.started_at or 'Unknown'} → {attempt.ended_at or 'Unknown'}; "
            f"seconds {cell(attempt.elapsed_seconds)}; "
            f"timing {attempt.timing_source}; {evidence}"
        )
        lines.append(
            f"| {cell(attempt.attempt_id)} | {attempt.role} | "
            f"{cell(attempt.provider)}/{cell(attempt.model)} | {cell(attempt.reasoning)} | "
            f"{duration} | {cell(details)} |"
        )
    lines += [
        "",
        "### Immutable estimate revisions",
        "",
        "| Revision/date | DEV/REV initial min | DEV/REV correction min | "
        "Planned models and reasoning | Assumptions |",
        "| -- | -- | -- | -- | -- |",
    ]
    for estimate in value.estimates:
        lines.append(
            f"| {estimate.revision} / {cell(estimate.estimated_at)} | "
            f"{cell(estimate.dev_minutes)} / {cell(estimate.rev_minutes)} | "
            f"{cell(estimate.dev_correction_minutes)} / {cell(estimate.rev_correction_minutes)} | "
            f"{cell(estimate.dev_model)} ({cell(estimate.dev_reasoning)}) / "
            f"{cell(estimate.rev_model)} ({cell(estimate.rev_reasoning)}) | "
            f"{cell(estimate.assumptions)} |"
        )
    payload = base64.urlsafe_b64encode(value.model_dump_json().encode()).decode()
    lines += ["", STATE + payload + " -->", END]
    return "\n".join(lines)


def reconcile_description(
    description: str, value: IssueProjection, *, checkpoint: SyncCheckpoint | None
) -> str:
    block = render_block(value)
    if checkpoint is not None:
        validate_history(checkpoint.projection, value)
    absent = not any(marker in description for marker in (BEGIN, END, STATE))
    if checkpoint is None:
        if not absent:
            raise SyncConflict("unregistered managed history requires trusted reconciliation")
        result = description + ("\n\n" if description else "") + block
    elif absent and not checkpoint.confirmed and checkpoint.previous_projection is None:
        if (
            hashlib.sha256(description.encode()).hexdigest()
            != checkpoint.initial_description_sha256
        ):
            raise SyncConflict("pending initialization content changed")
        result = description + ("\n\n" if description else "") + block
    else:
        if (
            description.count(BEGIN) != 1
            or description.count(END) != 1
            or description.count(STATE) != 1
        ):
            raise SyncConflict("missing or corrupted persisted managed history")
        start, end = description.index(BEGIN), description.index(END) + len(END)
        previous_block = description[start:end]
        allowed = {render_block(checkpoint.projection)}
        if not checkpoint.confirmed and checkpoint.previous_projection is not None:
            allowed.add(render_block(checkpoint.previous_projection))
        if previous_block not in allowed:
            raise SyncConflict("managed section differs from trusted persisted history")
        result = description[:start] + block + description[end:]
    if len(result) > 100_000:
        raise SyncConflict("description exceeds bounded synchronization limit")
    return result


def requirements_description(description: str, checkpoint: SyncCheckpoint | None = None) -> str:
    """Recover exact requirements only from a registered, byte-exact owned suffix."""
    if MANAGED_MARKER not in description:
        if checkpoint is None or (
            not checkpoint.confirmed
            and checkpoint.previous_projection is None
            and hashlib.sha256(description.encode()).hexdigest()
            == checkpoint.initial_description_sha256
        ):
            return description
        raise SyncConflict("persisted execution log was removed")
    if checkpoint is None:
        raise SyncConflict("unregistered execution log")
    # Use the same parser and history checks as the managed-write path. The
    # suffix must also be exactly where the original writer appended it.
    reconcile_description(description, checkpoint.projection, checkpoint=checkpoint)
    start = description.index(BEGIN)
    if not description.endswith(END):
        raise SyncConflict("execution log is not the registered suffix")
    original = description[:start]
    if MANAGED_MARKER in original:
        raise SyncConflict("extra or malformed execution log marker")
    if not original:
        return ""
    if not original.endswith("\n\n") or len(original) == 2:
        raise SyncConflict("execution log separator changed")
    return original[:-2]
