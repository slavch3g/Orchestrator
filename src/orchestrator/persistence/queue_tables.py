"""LLM-43 queue metadata; migrations remain explicit operator operations."""

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Table,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB

from orchestrator.persistence.base import Base

metadata = Base.metadata
jobs = Table(
    "jobs",
    metadata,
    Column("job_id", Uuid, primary_key=True),
    Column("idempotency_key", String(128), nullable=False, unique=True),
    Column("project_id", String(36), nullable=False),
    Column("repository", String(100), nullable=False),
    Column("issue_id", String(32), nullable=False),
    Column("batch_id", Uuid, nullable=False),
    Column("manifest_revision", Integer, nullable=False),
    Column("manifest_hash", String(64), nullable=False),
    Column("scope_hash", String(64), nullable=False),
    Column("policy_revision", String(100), nullable=False),
    Column("base_sha", String(40), nullable=False),
    Column("role", String(3), nullable=False),
    Column("provider", String(32), nullable=False),
    Column("model", String(100), nullable=False),
    Column("reasoning", String(20), nullable=False),
    Column("state", String(16), nullable=False),
    Column("available_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("time_budget_seconds", Float, nullable=False),
    Column("max_attempts", Integer, nullable=False, server_default="1"),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("project_id = '3d39f6ee-a82d-45c8-bbab-541b3bbc93b6'", name="single_project"),
    CheckConstraint("repository = 'slavch3g/Orchestrator'", name="single_repository"),
    CheckConstraint("issue_id ~ '^LLM-[0-9]+$'", name="issue_id"),
    CheckConstraint("manifest_revision > 0", name="manifest_revision"),
    CheckConstraint("manifest_hash ~ '^[0-9a-f]{64}$'", name="manifest_hash"),
    CheckConstraint("scope_hash ~ '^[0-9a-f]{64}$'", name="scope_hash"),
    CheckConstraint("base_sha ~ '^[0-9a-f]{40}$'", name="base_sha"),
    CheckConstraint("role IN ('DEV', 'REV', 'SUP')", name="role"),
    CheckConstraint("provider = 'codex'", name="provider"),
    CheckConstraint(
        "state IN ('queued','leased','expired','running','reconciling',"
        "'succeeded','failed','cancelled')",
        name="state",
    ),
    CheckConstraint("max_attempts BETWEEN 1 AND 4", name="max_attempts"),
    CheckConstraint("available_at < expires_at", name="window"),
    CheckConstraint("time_budget_seconds > 0 AND time_budget_seconds <= 1800", name="budget"),
    CheckConstraint(
        "length(idempotency_key) > 0 AND length(model) > 0 AND length(reasoning) > 0 "
        "AND length(policy_revision) > 0",
        name="nonempty",
    ),
    schema="orchestration",
)
Index(
    "ix_jobs_eligibility",
    jobs.c.available_at,
    jobs.c.created_at,
    postgresql_where=text("state = 'queued'"),
)

attempts = Table(
    "attempts",
    metadata,
    Column("attempt_id", Uuid, primary_key=True),
    Column("job_id", Uuid, ForeignKey("orchestration.jobs.job_id"), nullable=False),
    Column("attempt_number", Integer, nullable=False),
    Column("worker_id", String(100), nullable=False),
    Column("state", String(16), nullable=False),
    Column("role", String(3), nullable=False),
    Column("provider", String(32), nullable=False),
    Column("model", String(100), nullable=False),
    Column("reasoning", String(20), nullable=False),
    Column("claimed_at", DateTime(timezone=True), nullable=False),
    Column("deadline", DateTime(timezone=True), nullable=False),
    Column("lease_id", Uuid, nullable=False, unique=True),
    Column("fencing_token", BigInteger, nullable=False),
    Column("state_version", Integer, nullable=False, server_default="1"),
    Column("heartbeat_at", DateTime(timezone=True), nullable=False),
    Column("lease_expires_at", DateTime(timezone=True), nullable=False),
    Column("execution_ref", String(200)),
    Column("reported_outcome", String(16)),
    Column("reconciliation_reason", String(32)),
    Column("ended_at", DateTime(timezone=True)),
    Column("verification_id", Uuid, unique=True),
    Column("stop_verification", JSONB),
    Column("reconciled_retry", Boolean),
    UniqueConstraint("job_id", "attempt_number"),
    CheckConstraint("attempt_number BETWEEN 1 AND 4", name="attempt_number"),
    CheckConstraint(
        "state IN ('leased','running','reconciling','succeeded','failed',"
        "'timed_out','interrupted','cancelled')",
        name="state",
    ),
    CheckConstraint("fencing_token > 0 AND state_version > 0", name="fence_version"),
    CheckConstraint(
        "lease_expires_at > claimed_at AND lease_expires_at <= deadline", name="lease_window"
    ),
    CheckConstraint(
        "reported_outcome IS NULL OR reported_outcome IN "
        "('succeeded','failed','timed_out','interrupted','cancelled')",
        name="outcome",
    ),
    CheckConstraint("role IN ('DEV', 'REV', 'SUP')", name="role"),
    CheckConstraint("provider = 'codex'", name="provider"),
    CheckConstraint("deadline > claimed_at", name="deadline"),
    CheckConstraint("length(worker_id) > 0", name="worker_id"),
    schema="orchestration",
)
# All active states index to the same constant. Indexing state itself would
# incorrectly allow one leased AND one running/reconciling attempt concurrently.
Index(
    "uq_attempts_single_active",
    attempts.c.fencing_token * 0,
    unique=True,
    postgresql_where=text("state IN ('leased','running','reconciling')"),
)

execution_slot = Table(
    "execution_slot",
    metadata,
    Column("slot_id", Integer, primary_key=True),
    Column("active_attempt_id", Uuid, ForeignKey("orchestration.attempts.attempt_id")),
    Column("fencing_token", BigInteger, nullable=False, server_default="0"),
    CheckConstraint("slot_id = 1", name="singleton"),
    CheckConstraint("fencing_token >= 0", name="fence"),
    schema="orchestration",
)

checkpoints = Table(
    "attempt_checkpoints",
    metadata,
    Column("checkpoint_id", Uuid, primary_key=True),
    Column("attempt_id", Uuid, ForeignKey("orchestration.attempts.attempt_id"), nullable=False),
    Column("lease_id", Uuid, nullable=False),
    Column("fencing_token", BigInteger, nullable=False),
    Column("sequence", Integer, nullable=False),
    Column("artifact_ref", String(512), nullable=False),
    Column("content_hash", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint("attempt_id", "sequence"),
    CheckConstraint("sequence > 0 AND fencing_token > 0", name="sequence_fence"),
    CheckConstraint("content_hash ~ '^[0-9a-f]{64}$'", name="content_hash"),
    schema="orchestration",
)
