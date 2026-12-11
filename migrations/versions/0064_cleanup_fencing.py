"""LLM-64 durable cleanup execution identity and monotonic fencing guards."""

from alembic import op

revision = "0064_fence"
down_revision = "0064"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""CREATE FUNCTION orchestration.guard_cleanup_ownership()
    RETURNS trigger LANGUAGE plpgsql AS $$
    DECLARE old_fence bigint := COALESCE((OLD.payload->>'cleanup_fence')::bigint,0);
            new_fence bigint := COALESCE((NEW.payload->>'cleanup_fence')::bigint,0);
            old_owner text := OLD.payload->>'cleanup_owner';
            new_owner text := NEW.payload->>'cleanup_owner';
            old_state text := COALESCE(OLD.payload->>'cleanup_state','idle');
            new_state text := COALESCE(NEW.payload->>'cleanup_state','idle');
    BEGIN
      IF new_fence < old_fence OR new_fence > old_fence+1
        OR ((new_state='idle') <> (new_owner IS NULL))
        OR (new_state<>'idle' AND (new_fence<1 OR NEW.payload->'merge'='null'::jsonb))
      THEN RAISE EXCEPTION 'invalid cleanup execution identity'; END IF;
      IF new_fence=old_fence+1 THEN
        IF old_state<>'idle' OR old_owner IS NOT NULL OR new_owner IS NULL
          OR new_state<>'active' OR NEW.phase<>'cleanup'
        THEN RAISE EXCEPTION 'cleanup takeover requires reconciled stop'; END IF;
      ELSIF old_owner IS DISTINCT FROM new_owner THEN
        IF new_owner IS NOT NULL OR new_state<>'idle' OR NOT (
          (old_state='active' AND NEW.phase='done') OR
          (old_state='reconciling' AND
           NEW.payload->'cleanup_stop_proof'->>'owner_id'=old_owner AND
           (NEW.payload->'cleanup_stop_proof'->>'fencing_token')::bigint=old_fence AND
           (NEW.payload->'cleanup_stop_proof'->>'record_version')::bigint=OLD.version AND
           (NEW.payload->'cleanup_stop_proof'->>'remote_stopped')::boolean IS TRUE AND
           (NEW.payload->'cleanup_stop_proof'->>'local_stopped')::boolean IS TRUE))
        THEN RAISE EXCEPTION 'cleanup owner cannot be cleared without stop'; END IF;
      ELSIF old_state IS DISTINCT FROM new_state AND NOT (
        old_state='active' AND new_state='reconciling')
      THEN RAISE EXCEPTION 'invalid cleanup ownership progression'; END IF;
      RETURN NEW;
    END $$""")
    op.execute("""CREATE TRIGGER cleanup_ownership_guard
        BEFORE UPDATE ON orchestration.source_integrations FOR EACH ROW
        EXECUTE FUNCTION orchestration.guard_cleanup_ownership()""")


def downgrade() -> None:
    op.execute("""DO $$ BEGIN IF EXISTS (
      SELECT 1 FROM orchestration.source_integrations
      WHERE COALESCE((payload->>'cleanup_fence')::bigint,0)>0)
      THEN RAISE EXCEPTION 'cleanup fencing history must be preserved'; END IF; END $$""")
    op.execute("DROP TRIGGER cleanup_ownership_guard ON orchestration.source_integrations")
    op.execute("DROP FUNCTION orchestration.guard_cleanup_ownership()")
