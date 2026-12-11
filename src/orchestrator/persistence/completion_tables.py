"""LLM-64 integration projection and immutable outcomes, distinct from LLM-15 transport."""

from sqlalchemy import (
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
integrations = Table(
    "source_integrations",
    metadata,
    Column("operation_id", Uuid, primary_key=True),
    Column("lifecycle_id", Uuid, nullable=False),
    Column("lifecycle_version", Integer, nullable=False),
    Column("source", String(160), nullable=False),
    Column("target", String(160), nullable=False),
    Column("phase", String(16), nullable=False),
    Column("version", Integer, nullable=False),
    Column("payload", JSONB, nullable=False),
    UniqueConstraint("lifecycle_id", "lifecycle_version"),
    schema="orchestration",
)
for name in ("source", "target"):
    Index(
        "uq_source_integration_active_" + name,
        integrations.c[name],
        unique=True,
        postgresql_where=text("phase <> 'done'"),
    )
integration_events = Table(
    "source_integration_events",
    metadata,
    Column("event_id", Uuid, primary_key=True),
    Column(
        "operation_id",
        Uuid,
        ForeignKey("orchestration.source_integrations.operation_id"),
        nullable=False,
    ),
    Column("version", Integer, nullable=False),
    Column("payload", JSONB, nullable=False),
    UniqueConstraint("operation_id", "version"),
    schema="orchestration",
)
