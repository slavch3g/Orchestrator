"""LLM-43 queue metadata; migrations remain explicit operator operations."""

from sqlalchemy import (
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
    CheckConstraint("state IN ('queued', 'leased', 'expired')", name="state"),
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
    UniqueConstraint("job_id", "attempt_number"),
    CheckConstraint("attempt_number > 0", name="attempt_number"),
    CheckConstraint("state = 'leased'", name="state"),
    CheckConstraint("role IN ('DEV', 'REV', 'SUP')", name="role"),
    CheckConstraint("provider = 'codex'", name="provider"),
    CheckConstraint("deadline > claimed_at", name="deadline"),
    CheckConstraint("length(worker_id) > 0", name="worker_id"),
    schema="orchestration",
)
# Defense in depth: no SQL writer can create a second leased attempt, even if it
# bypasses the repository's singleton row lock. Later states need a reviewed migration.
Index(
    "uq_attempts_single_active",
    attempts.c.state,
    unique=True,
    postgresql_where=text("state = 'leased'"),
)

execution_slot = Table(
    "execution_slot",
    metadata,
    Column("slot_id", Integer, primary_key=True),
    Column("active_attempt_id", Uuid, ForeignKey("orchestration.attempts.attempt_id")),
    CheckConstraint("slot_id = 1", name="singleton"),
    schema="orchestration",
)
