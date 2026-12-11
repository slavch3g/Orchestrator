"""Credit permission history and immutable integer-unit accounting journal."""

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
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
credit_accounts = Table(
    "credit_accounts",
    metadata,
    Column("account_ref", String(80), primary_key=True),
    Column("provider", String(16), nullable=False),
    Column("unit", String(32), nullable=False),
    Column("version", BigInteger, nullable=False, server_default="0"),
    Column("blocked", Boolean, nullable=False, server_default="false"),
    Column("latest_payload", JSONB),
    Column("refresh_after", DateTime(timezone=True)),
    CheckConstraint("provider = 'codex' AND version >= 0", name="provider_version"),
    schema="orchestration",
)
credit_batches = Table(
    "credit_batches",
    metadata,
    Column(
        "batch_id",
        Uuid,
        ForeignKey("orchestration.authorization_batches.batch_id"),
        primary_key=True,
    ),
    Column(
        "account_ref",
        String(80),
        ForeignKey("orchestration.credit_accounts.account_ref"),
        nullable=False,
    ),
    Column("current_revision", Integer, nullable=False),
    CheckConstraint("current_revision >= 0", name="revision"),
    schema="orchestration",
)
credit_permissions = Table(
    "credit_permissions",
    metadata,
    Column("batch_id", Uuid, ForeignKey("orchestration.credit_batches.batch_id"), nullable=False),
    Column("revision", Integer, nullable=False),
    Column("authorization_id", Uuid, nullable=False, unique=True),
    Column("payload", JSONB, nullable=False),
    Column("revoked_at", DateTime(timezone=True)),
    PrimaryKeyConstraint("batch_id", "revision"),
    CheckConstraint("revision > 0", name="revision"),
    schema="orchestration",
)
credit_observations = Table(
    "credit_observations",
    metadata,
    Column("observation_id", Uuid, primary_key=True),
    Column(
        "account_ref",
        String(80),
        ForeignKey("orchestration.credit_accounts.account_ref"),
        nullable=False,
    ),
    Column("observed_at", DateTime(timezone=True), nullable=False),
    Column("payload", JSONB, nullable=False),
    UniqueConstraint("account_ref", "observed_at"),
    schema="orchestration",
)
credit_reservations = Table(
    "credit_reservations",
    metadata,
    Column("reservation_id", Uuid, primary_key=True),
    Column("attempt_id", Uuid, nullable=False, unique=True),
    Column("batch_id", Uuid, nullable=False),
    Column("authorization_revision", Integer, nullable=False),
    Column(
        "account_ref",
        String(80),
        ForeignKey("orchestration.credit_accounts.account_ref"),
        nullable=False,
    ),
    Column("upper_bound_units", BigInteger, nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("recorded_at", DateTime(timezone=True), nullable=False),
    ForeignKeyConstraint(
        ["batch_id", "authorization_revision"],
        ["orchestration.credit_permissions.batch_id", "orchestration.credit_permissions.revision"],
    ),
    CheckConstraint("upper_bound_units > 0", name="positive_bound"),
    schema="orchestration",
)
credit_settlements = Table(
    "credit_settlements",
    metadata,
    Column("settlement_id", Uuid, primary_key=True),
    Column(
        "reservation_id",
        Uuid,
        ForeignKey("orchestration.credit_reservations.reservation_id"),
        nullable=False,
        unique=True,
    ),
    Column("actual_units", BigInteger, nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("recorded_at", DateTime(timezone=True), nullable=False),
    Column("state", String(12), nullable=False),
    CheckConstraint("actual_units >= 0", name="nonnegative_usage"),
    CheckConstraint("state IN ('settled','overrun')", name="state"),
    schema="orchestration",
)
