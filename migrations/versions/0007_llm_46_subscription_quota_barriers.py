"""LLM-46 correction: single subscription barriers and positive dispatch validity.

Revision ID: 0007
Revises: 0006
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None
VALID_DISPATCH = """decision IS NULL OR decision->>'action' <> 'dispatch' OR
    (decision->>'evaluated_at' IS NOT NULL AND decision->>'valid_until' IS NOT NULL AND
     (decision->>'valid_until')::timestamptz > (decision->>'evaluated_at')::timestamptz)"""


def upgrade() -> None:
    # Legacy zero-validity audit rows become denials, without releasing anything.
    op.execute("""
        UPDATE orchestration.quota_states SET version = version + 1,
            decision = decision || jsonb_build_object(
                'action', CASE WHEN decision->>'operation' = 'continue'
                               THEN 'stop' ELSE 'pause' END,
                'reason', 'telemetry_stale', 'valid_until', NULL,
                'reconciliation_required', decision->>'operation' = 'continue',
                'refresh_after', greatest(clock_timestamp(),
                                         (decision->>'refresh_after')::timestamptz))
        WHERE decision->>'action' = 'dispatch' AND
            (decision->>'valid_until' IS NULL OR (decision->>'valid_until')::timestamptz <=
             (decision->>'evaluated_at')::timestamptz)
    """)
    op.create_check_constraint(
        op.f("ck_quota_states_positive_dispatch"),
        "quota_states",
        VALID_DISPATCH,
        schema="orchestration",
    )
    op.create_table(
        "subscription_quota_state",
        sa.Column("subscription_id", sa.Integer(), primary_key=True),
        sa.Column("version", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("decision", JSONB),
        sa.Column("observation_hash", sa.String(64)),
        sa.CheckConstraint(
            "subscription_id = 1", name=op.f("ck_subscription_quota_state_single_subscription")
        ),
        sa.CheckConstraint("version >= 0", name=op.f("ck_subscription_quota_state_version")),
        sa.CheckConstraint(
            "observation_hash IS NULL OR observation_hash ~ '^[0-9a-f]{64}$'",
            name=op.f("ck_subscription_quota_state_observation_hash"),
        ),
        sa.CheckConstraint(
            VALID_DISPATCH, name=op.f("ck_subscription_quota_state_positive_dispatch")
        ),
        schema="orchestration",
    )
    op.execute(
        "INSERT INTO orchestration.subscription_quota_state(subscription_id,version) VALUES(1,0)"
    )
    # Existing per-job data cannot establish a trusted complete subscription
    # snapshot. Preserve its strongest barriers and require a new observation.
    op.execute("""
        WITH legacy AS (
            SELECT count(*) n, max((decision->>'observed_at')::timestamptz) observed,
                max((decision->>'resume_after')::timestamptz) resume,
                max((decision->>'refresh_after')::timestamptz) refresh,
                max((decision->>'evaluated_at')::timestamptz) checked
            FROM orchestration.quota_states
        ) UPDATE orchestration.subscription_quota_state SET version=1,
            decision=jsonb_build_object('action','pause','reason','refresh_required',
                'operation','dispatch','evaluated_at',greatest(clock_timestamp(),legacy.checked),
                'observed_at',legacy.observed,'resume_after',legacy.resume,
                'refresh_after',greatest(clock_timestamp(),legacy.refresh), 'valid_until',NULL,
                'reconciliation_required',false,'funding_mode','subscription','metered_fallback',false)
        FROM legacy WHERE legacy.n > 0
    """)
    op.execute("""
        CREATE FUNCTION orchestration.guard_subscription_quota() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            IF NEW.subscription_id != OLD.subscription_id OR NEW.version != OLD.version + 1 OR
               (OLD.decision IS NOT NULL AND NEW.decision IS NULL) OR
               ((NEW.decision->>'evaluated_at')::timestamptz <
                (OLD.decision->>'evaluated_at')::timestamptz) OR
               (OLD.decision->>'observed_at' IS NOT NULL AND
                (NEW.decision->>'observed_at' IS NULL OR
                 (NEW.decision->>'observed_at')::timestamptz <
                 (OLD.decision->>'observed_at')::timestamptz)) THEN
                RAISE EXCEPTION 'subscription quota state must advance monotonically';
            END IF;
            RETURN NEW;
        END $$
    """)
    op.execute("""CREATE TRIGGER subscription_quota_version BEFORE UPDATE
        ON orchestration.subscription_quota_state FOR EACH ROW
        EXECUTE FUNCTION orchestration.guard_subscription_quota()""")
    for event, trigger, level in (
        ("DELETE", "no_history_delete", "ROW"),
        ("TRUNCATE", "no_quota_truncate", "STATEMENT"),
    ):
        op.execute(f"""CREATE TRIGGER {trigger} BEFORE {event}
            ON orchestration.subscription_quota_state FOR EACH {level}
            EXECUTE FUNCTION orchestration.reject_quota_state_erasure()""")


def downgrade() -> None:
    op.execute("""DO $$ BEGIN
        IF EXISTS(SELECT 1 FROM orchestration.subscription_quota_state WHERE decision IS NOT NULL)
           OR EXISTS(SELECT 1 FROM orchestration.quota_states) THEN
            RAISE EXCEPTION 'quota downgrade requires empty pause history';
        END IF;
    END $$""")
    op.drop_table("subscription_quota_state", schema="orchestration")
    op.execute("DROP FUNCTION orchestration.guard_subscription_quota()")
    op.drop_constraint(
        op.f("ck_quota_states_positive_dispatch"),
        "quota_states",
        type_="check",
        schema="orchestration",
    )
