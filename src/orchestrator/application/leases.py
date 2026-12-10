"""Trusted control-plane lease contracts; worker reports never prove termination."""

from typing import Literal, Protocol
from uuid import UUID

from orchestrator.domain.jobs import (
    AttemptRecord,
    CheckpointRecord,
    CheckpointSpec,
    LeaseIdentity,
    ReconciliationTarget,
    StopVerification,
)

TerminalOutcome = Literal["succeeded", "failed", "timed_out", "interrupted", "cancelled"]
ReconciliationReason = Literal["worker_restart", "control_restart", "disconnected", "ambiguous"]


class StopVerifier(Protocol):
    def verify(self, target: ReconciliationTarget) -> StopVerification | None: ...


class LeaseStore(Protocol):
    def start(self, identity: LeaseIdentity, execution_ref: str) -> AttemptRecord: ...
    def heartbeat(self, identity: LeaseIdentity, lease_seconds: float = 30) -> AttemptRecord: ...
    def checkpoint(self, identity: LeaseIdentity, spec: CheckpointSpec) -> CheckpointRecord: ...
    def get_checkpoint(self, attempt_id: UUID) -> CheckpointRecord | None: ...
    def report_outcome(
        self, identity: LeaseIdentity, outcome: TerminalOutcome
    ) -> AttemptRecord: ...
    def require_reconciliation(
        self, identity: LeaseIdentity, reason: ReconciliationReason
    ) -> AttemptRecord: ...
    def expire_active(self) -> AttemptRecord | None: ...
    def reconcile(
        self,
        identity: LeaseIdentity,
        verification_id: UUID,
        outcome: TerminalOutcome,
        *,
        verifier: StopVerifier | None = None,
        retry: bool = False,
    ) -> AttemptRecord: ...
