"""Read current approval from the existing ledger; no new authorization writes."""

from datetime import datetime
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Engine, select

from orchestrator.application.authorization import require_manifest_policy
from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDenied,
    AuthorizationUnavailable,
)
from orchestrator.domain.jobs import QueueUnavailable
from orchestrator.persistence.authorization_tables import batches, manifests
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
                revision = connection.scalar(
                    select(batches.c.current_revision)
                    .where(batches.c.batch_id == batch_id)
                    .with_for_update()
                )
                row = (
                    connection.execute(
                        select(manifests)
                        .where(manifests.c.batch_id == batch_id, manifests.c.revision == revision)
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                if row is None or row["revoked_at"] is not None:
                    return None
                manifest = ApprovedManifest.model_validate(row["payload"])
                require_manifest_policy(manifest)
                now = database_now(connection)
                if (
                    manifest.batch_id != batch_id
                    or manifest.revision != revision
                    or manifest.digest != row["manifest_hash"]
                    or manifest.approval_id != row["approval_id"]
                    or not manifest.approved_at <= now
                    or not manifest.not_before <= now < manifest.expires_at
                ):
                    return None
                return manifest
        except (QueueUnavailable, ValidationError, AuthorizationDenied, ValueError, TypeError):
            raise AuthorizationUnavailable("current routing approval unavailable") from None
