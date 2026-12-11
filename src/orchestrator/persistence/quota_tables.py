"""Latest persistent quota pause state; never an execution reservation."""

from sqlalchemy import BigInteger, CheckConstraint, Column, ForeignKey, Integer, String, Table, Uuid
from sqlalchemy.dialects.postgresql import JSONB

from orchestrator.persistence.base import Base

metadata = Base.metadata
VALID_DISPATCH = """decision IS NULL OR decision->>'action' <> 'dispatch' OR
    (decision->>'evaluated_at' IS NOT NULL AND decision->>'valid_until' IS NOT NULL AND
     (decision->>'valid_until')::timestamptz > (decision->>'evaluated_at')::timestamptz)"""
quota_states = Table(
    "quota_states",
    metadata,
    Column("job_id", Uuid, ForeignKey("orchestration.jobs.job_id"), primary_key=True),
    Column("version", Integer, nullable=False),
    Column("attempt_id", Uuid),
    Column("fencing_token", BigInteger),
    Column("decision", JSONB, nullable=False),
    CheckConstraint("version > 0", name="version"),
    CheckConstraint(
        "(attempt_id IS NULL AND fencing_token IS NULL) OR "
        "(attempt_id IS NOT NULL AND fencing_token IS NOT NULL AND fencing_token > 0)",
        name="identity",
    ),
    CheckConstraint(VALID_DISPATCH, name="positive_dispatch"),
    schema="orchestration",
)


subscription_quota_state = Table(
    "subscription_quota_state",
    metadata,
    Column("subscription_id", Integer, primary_key=True),
    Column("version", Integer, nullable=False, server_default="0"),
    Column("decision", JSONB),
    Column("observation_hash", String(64)),
    CheckConstraint("subscription_id = 1", name="single_subscription"),
    CheckConstraint("version >= 0", name="version"),
    CheckConstraint(
        "observation_hash IS NULL OR observation_hash ~ '^[0-9a-f]{64}$'", name="observation_hash"
    ),
    CheckConstraint(VALID_DISPATCH, name="positive_dispatch"),
    schema="orchestration",
)
