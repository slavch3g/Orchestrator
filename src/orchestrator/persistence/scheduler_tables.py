"""Immutable scheduler boundary observations, including uncertain stops."""

from sqlalchemy import Column, ForeignKey, Index, String, Table, Uuid, text
from sqlalchemy.dialects.postgresql import JSONB

from orchestrator.persistence.base import Base

scheduler_events = Table(
    "scheduler_events",
    Base.metadata,
    Column("event_id", Uuid, primary_key=True),
    Column("attempt_id", Uuid, ForeignKey("orchestration.attempts.attempt_id"), nullable=False),
    Column("operation", String(16), nullable=False),
    Column("payload", JSONB, nullable=False),
    schema="orchestration",
)
Index(
    "uq_scheduler_dispatch_attempt",
    scheduler_events.c.attempt_id,
    unique=True,
    postgresql_where=text("operation = 'dispatch'"),
)
