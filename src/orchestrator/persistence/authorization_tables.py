"""Immutable approval payloads and serialized current-revision pointers."""

from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    ForeignKeyConstraint,
    Integer,
    PrimaryKeyConstraint,
    String,
    Table,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB

from orchestrator.persistence.base import Base

metadata = Base.metadata
batches = Table(
    "authorization_batches",
    metadata,
    Column("batch_id", Uuid, primary_key=True),
    Column("current_revision", Integer, nullable=False),
    CheckConstraint("current_revision >= 0", name="revision"),
    schema="orchestration",
)
manifests = Table(
    "approved_manifests",
    metadata,
    Column("batch_id", Uuid, nullable=False),
    Column("revision", Integer, nullable=False),
    Column("manifest_hash", String(64), nullable=False),
    Column("approval_id", Uuid, nullable=False, unique=True),
    Column("payload", JSONB, nullable=False),
    Column("revoked_at", DateTime(timezone=True)),
    PrimaryKeyConstraint("batch_id", "revision"),
    ForeignKeyConstraint(["batch_id"], ["orchestration.authorization_batches.batch_id"]),
    CheckConstraint("revision > 0", name="revision"),
    CheckConstraint("manifest_hash ~ '^[0-9a-f]{64}$'", name="digest"),
    schema="orchestration",
)
exceptional_approvals = Table(
    "exceptional_approvals",
    metadata,
    Column("approval_id", Uuid, primary_key=True),
    Column("attempt_id", Uuid, nullable=False),
    Column("batch_id", Uuid, nullable=False),
    Column("revision", Integer, nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("revoked_at", DateTime(timezone=True)),
    UniqueConstraint("attempt_id"),
    ForeignKeyConstraint(
        ["batch_id", "revision"],
        ["orchestration.approved_manifests.batch_id", "orchestration.approved_manifests.revision"],
    ),
    schema="orchestration",
)

authorized_attempts = Table(
    "authorized_attempts",
    metadata,
    Column("attempt_id", Uuid, primary_key=True),
    Column("batch_id", Uuid, nullable=False),
    Column("revision", Integer, nullable=False),
    Column("issue_id", String(32), nullable=False),
    Column("role", String(3), nullable=False),
    Column("authorized_at", DateTime(timezone=True), nullable=False),
    ForeignKeyConstraint(["attempt_id"], ["orchestration.attempts.attempt_id"]),
    ForeignKeyConstraint(
        ["batch_id", "revision"],
        ["orchestration.approved_manifests.batch_id", "orchestration.approved_manifests.revision"],
    ),
    schema="orchestration",
)
