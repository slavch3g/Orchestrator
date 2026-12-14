"""Read current approval from the existing ledger; no new authorization writes."""

from datetime import datetime
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Engine

from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDenied,
    AuthorizationUnavailable,
    DispatchBaseProof,
)
from orchestrator.domain.jobs import QueueUnavailable
from orchestrator.persistence.batch_authority import current_manifest as read_current_manifest
from orchestrator.persistence.batch_authority import run_base
from orchestrator.persistence.transactions import database_now, queue_transaction


class PostgresRoutingAuthority:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def current_time(self) -> datetime:
        try:
            with queue_transaction(self._engine) as connection:
                return database_now(connection)
        except QueueUnavailable:
            raise AuthorizationUnavailable("routing_clock_unavailable") from None

    def current_manifest(self, batch_id: UUID) -> ApprovedManifest | None:
        try:
            with queue_transaction(self._engine) as connection:
                return read_current_manifest(connection, batch_id)
        except (QueueUnavailable, ValidationError, AuthorizationDenied, ValueError, TypeError):
            raise AuthorizationUnavailable("current routing approval unavailable") from None

    def current_base(self, batch_id: UUID, issue_id: str) -> DispatchBaseProof | None:
        try:
            with queue_transaction(self._engine) as connection:
                manifest = read_current_manifest(connection, batch_id)
                if manifest is None:
                    raise AuthorizationDenied("current approval missing")
                return run_base(connection, manifest, issue_id)
        except (QueueUnavailable, ValidationError, AuthorizationDenied, ValueError, TypeError):
            raise AuthorizationUnavailable("current batch base unavailable") from None
