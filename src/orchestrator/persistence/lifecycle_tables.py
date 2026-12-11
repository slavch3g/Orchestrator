"""LLM-61 projection plus immutable transition journal, explicit migrations only."""

from sqlalchemy import (
    CheckConstraint,
    Column,
    ForeignKey,
    Integer,
    String,
    Table,
    UniqueConstraint,
    Uuid,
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
