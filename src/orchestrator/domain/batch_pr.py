"""Immutable whole-batch PR evidence and internal delivery decisions."""

from _thread import LockType
from dataclasses import dataclass
from datetime import datetime
from os import getpid
from threading import Lock
from typing import Annotated, Literal
from uuid import UUID, uuid5

from pydantic import AwareDatetime, Field, TypeAdapter, model_validator

from orchestrator.domain.authorization import AuthorizationContract
from orchestrator.domain.github import Sha
from orchestrator.domain.intake import Digest
from orchestrator.domain.policy import BatchPolicyPin, content_hash

Reference = Annotated[str, Field(min_length=1, max_length=200)]
_timestamp_adapter: TypeAdapter[datetime] = TypeAdapter(AwareDatetime)


class BatchPRReceipt(AuthorizationContract):
    operation_id: UUID
    receipt_sha256: Digest


class BatchPRBinding(AuthorizationContract):
    """The journal's batch ID is also its unique run ID."""

    policy: BatchPolicyPin
    approval_id: UUID
    task_ids: tuple[str, ...] = Field(min_length=1)
    receipts: tuple[BatchPRReceipt, ...] = Field(min_length=1)
    anchor_sha: Sha
    head_sha: Sha

    @property
    def operations(self) -> tuple[UUID, ...]:
        return tuple(receipt.operation_id for receipt in self.receipts)

    @model_validator(mode="after")
    def exact_chain(self) -> "BatchPRBinding":
        if (
            self.policy.integration_base is not None
            or self.anchor_sha == self.head_sha
            or len(self.task_ids) != len(self.receipts)
            or len(set(self.task_ids)) != len(self.task_ids)
            or len(set(self.operations)) != len(self.operations)
        ):
            raise ValueError("unique complete batch receipt chain required")
        return self


class BatchPRIdentity(AuthorizationContract):
    """Canonical identity and actual session assigned by trusted control."""

    principal_id: UUID
    session_id: UUID


class BatchPRScope(AuthorizationContract):
    binding: BatchPRBinding
    repository: Literal["slavch3g/Orchestrator"]
    source_ref: str
    base_ref: Literal["refs/heads/develop"]
    source_ownership_ref: Reference
    source_generation: Reference | None = None
    develop_base_sha: Sha
    full_diff_sha256: Digest
    contributors: tuple[BatchPRIdentity, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def exact_refs(self) -> "BatchPRScope":
        if self.source_ref != f"refs/heads/batch/{self.binding.policy.batch_id}":
            raise ValueError("source must be the owned batch ref")
        return self

    @property
    def digest(self) -> str:
        return content_hash(self.model_dump(mode="json"))


class BatchPRCheck(AuthorizationContract):
    kind: Literal["full_regression", "independent_review"]
    evidence_id: UUID
    artifact_sha256: Digest
    scope_sha256: Digest
    identity: BatchPRIdentity
    verdict: Literal["PASS", "FAIL"]
    completed_at: AwareDatetime
    observed_at: AwareDatetime
    expires_at: AwareDatetime


class BatchPROpenPermit(AuthorizationContract):
    permission_id: UUID
    scope_sha256: Digest
    credential_subject: Reference
    action: Literal["open_pr"]
    valid_from: AwareDatetime
    expires_at: AwareDatetime


class BatchPREvidence(AuthorizationContract):
    scope: BatchPRScope
    refs_observed_at: AwareDatetime
    refs_expires_at: AwareDatetime
    regression: BatchPRCheck
    review: BatchPRCheck
    permit: BatchPROpenPermit


class BatchPRRequest(AuthorizationContract):
    operation_id: UUID
    journal_version: int = Field(strict=True, gt=1)
    reserved_at: AwareDatetime
    evidence: BatchPREvidence
    evidence_digest: Digest

    @classmethod
    def reserve(cls, evidence: BatchPREvidence, version: int, now: datetime) -> "BatchPRRequest":
        operation = uuid5(evidence.scope.binding.policy.batch_id, "orchestrator:final-batch-pr")
        digest = content_hash(
            {
                "operation_id": str(operation),
                "journal_version": version,
                "reserved_at": _timestamp_adapter.dump_python(now, mode="json"),
                "evidence": evidence.model_dump(mode="json"),
            }
        )
        return cls(
            operation_id=operation,
            journal_version=version,
            reserved_at=now,
            evidence=evidence,
            evidence_digest=digest,
        )

    @model_validator(mode="after")
    def exact_digest(self) -> "BatchPRRequest":
        if self.evidence_digest != content_hash(
            self.model_dump(mode="json", exclude={"evidence_digest"})
        ):
            raise ValueError("batch PR request digest mismatch")
        if self.operation_id != uuid5(
            self.evidence.scope.binding.policy.batch_id, "orchestrator:final-batch-pr"
        ):
            raise ValueError("batch PR operation identity mismatch")
        return self


class BatchPRConfirmation(AuthorizationContract):
    proof_id: UUID
    proof_sha256: Digest
    operation_id: UUID
    request_digest: Digest
    pr_number: int = Field(strict=True, gt=0)
    route_revision: Reference
    observed_at: AwareDatetime

    def matches(self, request: BatchPRRequest) -> bool:
        return (
            self.operation_id == request.operation_id
            and self.request_digest == request.evidence_digest
            and self.observed_at >= request.reserved_at
        )


@dataclass(frozen=True)
class BatchPRLookup:
    batch_id: UUID
    reason: Literal["already_reserved", "stale_version", "commit_unknown"]


class BatchPRSendDecision:
    """Process-local, single consumption. A durable request cannot recreate it."""

    _request: BatchPRRequest | None
    _pid: int
    _lock: LockType

    def __init__(self, _request: BatchPRRequest) -> None:
        raise TypeError("only an acknowledged first reservation issues a send decision")

    @classmethod
    def _after_commit(cls, request: BatchPRRequest) -> "BatchPRSendDecision":
        decision = object.__new__(cls)
        decision._request = request
        decision._pid = getpid()
        decision._lock = Lock()
        return decision

    def __copy__(self) -> "BatchPRSendDecision":
        return self

    def take(self) -> BatchPRRequest | None:
        if getpid() != self._pid:
            return None
        with self._lock:
            request, self._request = self._request, None
            return request
