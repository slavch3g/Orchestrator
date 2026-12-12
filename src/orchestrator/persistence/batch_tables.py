"""Batch projection, immutable external-action reservations and transition evidence."""

from sqlalchemy import (
    CheckConstraint,
    Column,
    Float,
    ForeignKey,
    Integer,
    String,
    Table,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB

from orchestrator.persistence.base import Base

batch_runs = Table(
    "supervisor_batches",
    Base.metadata,
    Column(
        "batch_id",
        Uuid,
        ForeignKey("orchestration.authorization_batches.batch_id"),
        primary_key=True,
    ),
    Column("branch", String(100), nullable=False, unique=True),
    Column("version", Integer, nullable=False),
    Column("payload", JSONB, nullable=False),
    CheckConstraint("version > 0", name="version"),
    schema="orchestration",
)
batch_events = Table(
    "supervisor_batch_events",
    Base.metadata,
    Column("event_id", Uuid, primary_key=True),
    Column(
        "batch_id", Uuid, ForeignKey("orchestration.supervisor_batches.batch_id"), nullable=False
    ),
    Column("version", Integer, nullable=False),
    Column("payload", JSONB, nullable=False),
    UniqueConstraint("batch_id", "version"),
    schema="orchestration",
)
batch_attempts = Table(
    "supervisor_batch_attempts",
    Base.metadata,
    Column("attempt_id", Uuid, ForeignKey("orchestration.attempts.attempt_id"), primary_key=True),
    Column(
        "batch_id", Uuid, ForeignKey("orchestration.supervisor_batches.batch_id"), nullable=False
    ),
    Column("seconds", Float, nullable=False),
    Column("payload", JSONB, nullable=False),
    CheckConstraint("seconds > 0 AND seconds <= 1800", name="bounded_seconds"),
    schema="orchestration",
)
