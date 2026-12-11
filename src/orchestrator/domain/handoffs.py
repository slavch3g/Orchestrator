"""Untrusted role reports and trusted control records are distinct contracts."""

from pathlib import PurePosixPath
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from orchestrator.domain.authorization import AuthorizationContract
from orchestrator.domain.jobs import LeaseIdentity
from orchestrator.domain.policy import BatchPolicyPin, TaskPacket, TaskSnapshot


def relative_path(value: str) -> str:
    path = PurePosixPath(value)
    if (
        not value
        or path.is_absolute()
        or ".." in path.parts
        or ":" in value
        or "\\" in value
        or str(path) != value
        or str(path) == "."
        or ".git" in path.parts
        or any(ord(char) < 32 for char in value)
    ):
        raise ValueError("safe relative artifact path required")
    return value


class EvidenceReference(AuthorizationContract):
    path: str = Field(min_length=1, max_length=512)
    content_hash: str | None = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def safe_path(self) -> "EvidenceReference":
        relative_path(self.path)
        return self


class ValidationResult(AuthorizationContract):
    command: str = Field(min_length=1, max_length=2000)
    outcome: Literal["passed", "failed", "unknown"]
    exit_code: int | None
    evidence: tuple[EvidenceReference, ...]

    @model_validator(mode="after")
    def consistent(self) -> "ValidationResult":
        if self.outcome == "passed" and self.exit_code != 0:
            raise ValueError("passed validation requires observed exit0")
        return self


class HandoffContext(AuthorizationContract):
    issue_id: str
    attempt_id: UUID
    session_id: UUID
    packet_hash: str
    policy_pin: BatchPolicyPin
    acceptance_snapshot: TaskSnapshot
    base_sha: str
    correction_round: int = Field(strict=True, ge=0, le=3)

    @classmethod
    def from_packet(cls, packet: TaskPacket) -> "HandoffContext":
        return cls(
            issue_id=packet.task_data.issue_id,
            attempt_id=packet.attempt.attempt_id,
            session_id=packet.attempt.session_id,
            packet_hash=packet.digest,
            policy_pin=packet.attempt.policy_pin,
            acceptance_snapshot=packet.task_data,
            base_sha=packet.base_sha,
            correction_round=packet.attempt.correction_round,
        )


class DEVHandoff(AuthorizationContract):
    context: HandoffContext
    outcome: Literal["completed", "failed", "interrupted", "timed_out", "checkpoint", "cancelled"]
    candidate_sha: str | None = Field(pattern=r"^[0-9a-f]{40}$")
    changed_files: tuple[str, ...]
    validations: tuple[ValidationResult, ...]
    evidence: tuple[EvidenceReference, ...]
    checkpoint: EvidenceReference | None
    blockers: tuple[str, ...]
    limitations: tuple[str, ...]
    reported_model: str | None
    reported_reasoning: str | None
    measured_seconds: float | None = Field(ge=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def valid_report(self) -> "DEVHandoff":
        for path in self.changed_files:
            relative_path(path)
        if len(set(self.changed_files)) != len(self.changed_files):
            raise ValueError("duplicate changed file")
        if self.outcome == "completed" and (
            self.candidate_sha is None
            or self.blockers
            or not self.validations
            or any(v.outcome != "passed" for v in self.validations)
            or not self.evidence
        ):
            raise ValueError("completed DEV requires candidate, passing validation and evidence")
        return self


class ReviewFinding(AuthorizationContract):
    severity: Literal["P0", "P1", "P2", "P3"]
    path: str
    line: int = Field(strict=True, gt=0)
    requirement: str = Field(min_length=1)
    reproduction: str = Field(min_length=1)
    evidence: tuple[EvidenceReference, ...] = Field(min_length=1)
    required_correction: str = Field(min_length=1)

    @model_validator(mode="after")
    def safe_path(self) -> "ReviewFinding":
        relative_path(self.path)
        return self


class REVHandoff(AuthorizationContract):
    context: HandoffContext
    reviewed_head_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    reviewed_base_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    dev_record_id: UUID
    verdict: Literal["PASS", "CHANGES_REQUIRED", "INCOMPLETE"]
    findings: tuple[ReviewFinding, ...]
    validations: tuple[ValidationResult, ...]
    evidence: tuple[EvidenceReference, ...]
    blockers: tuple[str, ...]
    limitations: tuple[str, ...]

    @model_validator(mode="after")
    def complete_verdict(self) -> "REVHandoff":
        if self.verdict == "PASS" and (
            self.findings
            or self.blockers
            or not self.validations
            or not self.evidence
            or any(v.outcome != "passed" for v in self.validations)
        ):
            raise ValueError("incomplete or findings-bearing review cannot pass")
        if self.verdict == "CHANGES_REQUIRED" and not self.findings:
            raise ValueError("changes required needs structured findings")
        if self.verdict == "INCOMPLETE" and not self.blockers:
            raise ValueError("incomplete review requires checkpoint/blocker")
        return self


class WorktreeRecord(AuthorizationContract):
    ownership_id: UUID
    repository: Literal["slavch3g/Orchestrator"]
    issue_id: str
    attempt_id: UUID
    session_id: UUID
    role: Literal["DEV", "REV"]
    packet_hash: str
    authorized_base_sha: str
    checkout_sha: str
    path: str
    branch: str | None
    created_at: AwareDatetime


class SessionRecord(AuthorizationContract):
    record_id: UUID
    sequence: int = Field(strict=True, gt=0)
    worktree: WorktreeRecord
    packet: TaskPacket
    lease_identity: LeaseIdentity
    request_hash: str
    registered_at: AwareDatetime


class DEVRecord(AuthorizationContract):
    record_id: UUID
    session: SessionRecord
    report: DEVHandoff
    accepted_at: AwareDatetime
    runner_elapsed_seconds: float = Field(ge=0, allow_inf_nan=False)
    grants_execution_authority: Literal[False] = False
    grants_merge_authority: Literal[False] = False


class REVRecord(AuthorizationContract):
    record_id: UUID
    session: SessionRecord
    report: REVHandoff
    accepted_at: AwareDatetime
    runner_elapsed_seconds: float = Field(ge=0, allow_inf_nan=False)
    grants_execution_authority: Literal[False] = False
    grants_merge_authority: Literal[False] = False


class InterruptionRecord(AuthorizationContract):
    record_id: UUID
    worktree: WorktreeRecord
    checkpoint: EvidenceReference | None
    evidence: tuple[EvidenceReference, ...]
    observed_at: AwareDatetime
    reason: str
    grants_execution_authority: Literal[False] = False


class HandoffSubmission(AuthorizationContract):
    """Preserved untrusted report, never a successful DEV/REV receipt."""

    record_id: UUID
    session_record_id: UUID
    report: DEVHandoff | REVHandoff
    received_at: AwareDatetime
    grants_execution_authority: Literal[False] = False


class HandoffRejected(Exception):
    """Preserve work/evidence. This failure never releases or authorizes execution."""
