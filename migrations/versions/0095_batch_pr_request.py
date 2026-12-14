"""Preserve ordered batch history and the one-way final PR journal."""

from alembic import op

revision = "0095_batch_pr_request"
down_revision = "0068_verified_quota_retry"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""CREATE FUNCTION orchestration.batch_array_prefix(previous jsonb, candidate jsonb)
    RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
      SELECT CASE
        WHEN jsonb_typeof(previous) = 'array' AND jsonb_typeof(candidate) = 'array'
        THEN jsonb_array_length(candidate) >= jsonb_array_length(previous)
          AND NOT EXISTS (
            SELECT 1 FROM jsonb_array_elements(previous) WITH ORDINALITY AS item(value, position)
            WHERE item.value IS DISTINCT FROM candidate -> (item.position::integer - 1)
          )
        ELSE false
      END
    $$""")
    op.execute("""CREATE FUNCTION orchestration.guard_batch_pr_projection()
    RETURNS trigger LANGUAGE plpgsql AS $$
    DECLARE
      before_payload jsonb;
      request jsonb := NEW.payload -> 'final_pr_request';
      confirmation jsonb := NEW.payload -> 'final_pr_confirmation';
      scope jsonb;
      binding jsonb;
      reference jsonb;
      receipt_operations jsonb;
    BEGIN
      IF (NEW.payload -> 'version') IS DISTINCT FROM to_jsonb(NEW.version) THEN
        RAISE EXCEPTION 'batch snapshot version must match journal version';
      END IF;
      IF TG_OP = 'INSERT' THEN
        IF request IS NOT NULL OR confirmation IS NOT NULL THEN
          RAISE EXCEPTION 'a batch must exist before a final PR request';
        END IF;
        RETURN NEW;
      END IF;

      before_payload := OLD.payload;
      IF NOT orchestration.batch_array_prefix(
           before_payload -> 'completed', NEW.payload -> 'completed')
        OR NOT orchestration.batch_array_prefix(
           before_payload -> 'operations', NEW.payload -> 'operations')
        OR NOT orchestration.batch_array_prefix(
           COALESCE(before_payload -> 'failures', '[]'::jsonb),
           COALESCE(NEW.payload -> 'failures', '[]'::jsonb))
        OR jsonb_array_length(NEW.payload -> 'completed')
           <> jsonb_array_length(NEW.payload -> 'operations')
      THEN RAISE EXCEPTION 'batch completion and failure histories must be ordered'; END IF;

      IF before_payload ? 'final_pr_request' THEN
        IF request IS DISTINCT FROM before_payload -> 'final_pr_request'
          OR before_payload ? 'final_pr_confirmation'
          OR (NEW.payload - 'version' - 'final_pr_confirmation')
             IS DISTINCT FROM (before_payload - 'version')
          OR jsonb_typeof(confirmation) IS DISTINCT FROM 'object'
          OR (confirmation -> 'operation_id') IS DISTINCT FROM (request -> 'operation_id')
          OR (confirmation -> 'request_digest') IS DISTINCT FROM (request -> 'evidence_digest')
          OR COALESCE(confirmation ->> 'proof_sha256', '') !~ '^[0-9a-f]{64}$'
          OR jsonb_typeof(confirmation -> 'proof_id') IS DISTINCT FROM 'string'
          OR jsonb_typeof(confirmation -> 'pr_number') IS DISTINCT FROM 'number'
          OR COALESCE(confirmation ->> 'pr_number', '') !~ '^[1-9][0-9]*$'
          OR jsonb_typeof(confirmation -> 'route_revision') IS DISTINCT FROM 'string'
          OR length(confirmation ->> 'route_revision') NOT BETWEEN 1 AND 200
          OR jsonb_typeof(confirmation -> 'observed_at') IS DISTINCT FROM 'string'
          OR NOT isfinite((confirmation ->> 'observed_at')::timestamptz)
          OR (confirmation ->> 'observed_at')::timestamptz
             < (request ->> 'reserved_at')::timestamptz
        THEN RAISE EXCEPTION 'final PR request is immutable and confirmation is one-way'; END IF;
        RETURN NEW;
      END IF;

      IF confirmation IS NOT NULL THEN
        RAISE EXCEPTION 'confirmation requires an earlier final PR reservation';
      END IF;
      IF request IS NULL THEN
        RETURN NEW;
      END IF;

      scope := request #> '{evidence,scope}';
      binding := scope -> 'binding';
      reference := NEW.payload -> 'reference';
      IF jsonb_typeof(request) IS DISTINCT FROM 'object'
        OR jsonb_typeof(request -> 'operation_id') IS DISTINCT FROM 'string'
        OR jsonb_typeof(request -> 'reserved_at') IS DISTINCT FROM 'string'
        OR NOT isfinite((request ->> 'reserved_at')::timestamptz)
        OR COALESCE(request ->> 'evidence_digest', '') !~ '^[0-9a-f]{64}$'
        OR (request -> 'journal_version') IS DISTINCT FROM to_jsonb(NEW.version)
        OR (NEW.payload - 'version' - 'final_pr_request')
           IS DISTINCT FROM (before_payload - 'version')
        OR (before_payload ->> 'state') IS DISTINCT FROM 'FINAL_CHECKS'
        OR (before_payload -> 'sync_pending') IS DISTINCT FROM 'null'::jsonb
        OR (before_payload -> 'active_issue') IS DISTINCT FROM 'null'::jsonb
        OR before_payload ? 'unbound_claim'
        OR COALESCE(before_payload -> 'failures', '[]'::jsonb) <> '[]'::jsonb
        OR jsonb_array_length(before_payload -> 'operations') = 0
        OR (before_payload -> 'anchor_sha') = (before_payload -> 'head_sha')
        OR (scope ->> 'repository') IS DISTINCT FROM 'slavch3g/Orchestrator'
        OR (scope ->> 'source_ref') IS DISTINCT FROM ('refs/heads/' || NEW.branch)
        OR (scope ->> 'base_ref') IS DISTINCT FROM 'refs/heads/develop'
        OR COALESCE(scope ->> 'develop_base_sha', '') !~ '^[0-9a-f]{40}$'
        OR COALESCE(scope ->> 'full_diff_sha256', '') !~ '^[0-9a-f]{64}$'
        OR jsonb_typeof(scope -> 'source_ownership_ref') IS DISTINCT FROM 'string'
        OR length(scope ->> 'source_ownership_ref') NOT BETWEEN 1 AND 200
        OR jsonb_typeof(request #> '{evidence,regression}') IS DISTINCT FROM 'object'
        OR jsonb_typeof(request #> '{evidence,review}') IS DISTINCT FROM 'object'
        OR jsonb_typeof(request #> '{evidence,permit}') IS DISTINCT FROM 'object'
        OR (binding #> '{policy,batch_id}') IS DISTINCT FROM (reference -> 'batch_id')
        OR (binding #> '{policy,manifest_revision}') IS DISTINCT FROM (reference -> 'revision')
        OR (binding #> '{policy,manifest_hash}') IS DISTINCT FROM (reference -> 'sha256')
        OR (binding -> 'task_ids') IS DISTINCT FROM (before_payload -> 'completed')
        OR (binding -> 'anchor_sha') IS DISTINCT FROM (before_payload -> 'anchor_sha')
        OR (binding -> 'head_sha') IS DISTINCT FROM (before_payload -> 'head_sha')
        OR jsonb_typeof(binding -> 'receipts') IS DISTINCT FROM 'array'
      THEN RAISE EXCEPTION 'final PR reservation must bind the unchanged settled batch'; END IF;

      SELECT jsonb_agg(receipt.value -> 'operation_id' ORDER BY receipt.position)
        INTO receipt_operations
        FROM jsonb_array_elements(binding -> 'receipts')
        WITH ORDINALITY AS receipt(value, position);
      IF receipt_operations IS DISTINCT FROM (before_payload -> 'operations') THEN
        RAISE EXCEPTION 'final PR reservation must preserve receipt order';
      END IF;
      RETURN NEW;
    END $$""")
    op.execute("""
      CREATE TRIGGER supervisor_batch_pr_projection_guard
        BEFORE INSERT OR UPDATE ON orchestration.supervisor_batches
        FOR EACH ROW EXECUTE FUNCTION orchestration.guard_batch_pr_projection()
    """)

    op.execute("""CREATE FUNCTION orchestration.batch_pr_event_id(payload jsonb)
    RETURNS uuid LANGUAGE sql IMMUTABLE AS $$
      SELECT COALESCE(payload #>> '{final_pr_confirmation,proof_id}',
                      payload #>> '{final_pr_request,operation_id}')::uuid
    $$""")
    op.execute("""CREATE FUNCTION orchestration.guard_batch_pr_event()
    RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF ((NEW.payload ? 'final_pr_request' OR NEW.payload ? 'final_pr_confirmation')
           AND NEW.event_id IS DISTINCT FROM orchestration.batch_pr_event_id(NEW.payload))
        OR NOT EXISTS (
          SELECT 1 FROM orchestration.supervisor_batches AS run
          WHERE run.batch_id = NEW.batch_id AND run.version = NEW.version
            AND run.payload = NEW.payload
        )
      THEN RAISE EXCEPTION 'batch event must match its journal transition'; END IF;
      RETURN NEW;
    END $$""")
    op.execute("""
      CREATE TRIGGER supervisor_batch_pr_event_guard
        BEFORE INSERT ON orchestration.supervisor_batch_events FOR EACH ROW
        EXECUTE FUNCTION orchestration.guard_batch_pr_event()
    """)
    op.execute("""CREATE FUNCTION orchestration.require_batch_pr_event()
    RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF NOT EXISTS (
        SELECT 1 FROM orchestration.supervisor_batch_events AS journal
        WHERE journal.batch_id = NEW.batch_id AND journal.version = NEW.version
          AND journal.event_id = orchestration.batch_pr_event_id(NEW.payload)
          AND journal.payload = NEW.payload
      ) THEN RAISE EXCEPTION 'final PR transition requires its exact journal event'; END IF;
      RETURN NULL;
    END $$""")
    op.execute("""
      CREATE CONSTRAINT TRIGGER supervisor_batch_pr_requires_event
        AFTER UPDATE ON orchestration.supervisor_batches DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW WHEN (NEW.payload ? 'final_pr_request')
        EXECUTE FUNCTION orchestration.require_batch_pr_event()
    """)


def downgrade() -> None:
    op.execute("""
      LOCK TABLE orchestration.supervisor_batches, orchestration.supervisor_batch_events
        IN ACCESS EXCLUSIVE MODE
    """)
    op.execute("""DO $$ BEGIN
      IF EXISTS (SELECT 1 FROM orchestration.supervisor_batches
                 WHERE payload ? 'final_pr_request' OR payload ? 'final_pr_confirmation')
        OR EXISTS (SELECT 1 FROM orchestration.supervisor_batch_events
                   WHERE payload ? 'final_pr_request' OR payload ? 'final_pr_confirmation')
      THEN RAISE EXCEPTION 'final batch PR history must be preserved'; END IF;
    END $$""")
    op.execute("""
      DROP TRIGGER supervisor_batch_pr_requires_event ON orchestration.supervisor_batches;
      DROP TRIGGER supervisor_batch_pr_event_guard ON orchestration.supervisor_batch_events;
      DROP TRIGGER supervisor_batch_pr_projection_guard ON orchestration.supervisor_batches;
      DROP FUNCTION orchestration.require_batch_pr_event();
      DROP FUNCTION orchestration.guard_batch_pr_event();
      DROP FUNCTION orchestration.batch_pr_event_id(jsonb);
      DROP FUNCTION orchestration.guard_batch_pr_projection();
      DROP FUNCTION orchestration.batch_array_prefix(jsonb, jsonb);
    """)
