"""LLM-61 projection plus immutable transition journal, explicit migrations only."""

from sqlalchemy import (
    CheckConstraint,
    Column,
    ForeignKey,
    Index,
    Integer,
    String,
    Table,
    UniqueConstraint,
    Uuid,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB

from orchestrator.persistence.base import Base

metadata = Base.metadata
lifecycles = Table(
    "issue_lifecycles",
    metadata,
    Column("lifecycle_id", Uuid, primary_key=True),
    Column("batch_id", Uuid, nullable=False),
    Column("issue_id", String(32), nullable=False),
    Column("version", Integer, nullable=False),
    Column("corrections", Integer, nullable=False),
    Column("payload", JSONB, nullable=False),
    UniqueConstraint("batch_id", "issue_id"),
    CheckConstraint("version > 0", name="version"),
    CheckConstraint("corrections BETWEEN 0 AND 3", name="correction_limit"),
    schema="orchestration",
)
lifecycle_events = Table(
    "lifecycle_events",
    metadata,
    Column("event_id", Uuid, primary_key=True),
    Column(
        "lifecycle_id",
        Uuid,
        ForeignKey("orchestration.issue_lifecycles.lifecycle_id"),
        nullable=False,
    ),
    Column("version", Integer, nullable=False),
    Column("command_hash", String(64), nullable=False),
    Column("payload", JSONB, nullable=False),
    UniqueConstraint("lifecycle_id", "version"),
    schema="orchestration",
)

preparation_intents = Table(
    "lifecycle_preparations",
    metadata,
    Column("attempt_id", Uuid, ForeignKey("orchestration.attempts.attempt_id"), primary_key=True),
    Column("lifecycle_id", Uuid, nullable=False),
    Column("batch_id", Uuid, nullable=False),
    Column("issue_id", String(32), nullable=False),
    Column("lifecycle_version", Integer, nullable=False),
    Column("phase", String(16), nullable=False),
    Column("payload", JSONB, nullable=False),
    CheckConstraint(
        "phase IN ('prepared','dispatching','registered','reconciling','resolved')", name="phase"
    ),
    schema="orchestration",
)
Index(
    "ix_lifecycle_preparation_version",
    preparation_intents.c.batch_id,
    preparation_intents.c.issue_id,
    preparation_intents.c.lifecycle_version,
)
Index(
    "uq_lifecycle_preparation_active",
    preparation_intents.c.batch_id,
    preparation_intents.c.issue_id,
    unique=True,
    postgresql_where=text("phase <> 'resolved'"),
)
preparation_events = Table(
    "lifecycle_preparation_events",
    metadata,
    Column("event_id", Uuid, primary_key=True),
    Column(
        "attempt_id",
        Uuid,
        ForeignKey("orchestration.lifecycle_preparations.attempt_id"),
        nullable=False,
    ),
    Column("phase", String(16), nullable=False),
    schema="orchestration",
)
