"""Latest persistent quota pause state; never an execution reservation."""

from sqlalchemy import BigInteger, CheckConstraint, Column, ForeignKey, Integer, Table, Uuid
from sqlalchemy.dialects.postgresql import JSONB

from orchestrator.persistence.base import Base

metadata = Base.metadata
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
    schema="orchestration",
)
