"""Preserve ordered batch history and the one-way final PR journal."""

from alembic import op

revision = "0095_batch_pr_request"
down_revision = "0068_verified_quota_retry"
branch_labels = None
depends_on = None


def _install_operation_identity() -> None:
    # Preserve uuid5(batch_id, "orchestrator:final-batch-pr") without a database extension.
    # This fixed UUID namespace and name fit in one SHA-1 block. The digest only derives an ID.
    op.execute("""CREATE FUNCTION orchestration.batch_pr_operation_id(batch_id uuid)
    RETURNS uuid LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
    DECLARE
      message bytea := uuid_send(batch_id) || convert_to('orchestrator:final-batch-pr', 'UTF8');
      block bytea := message || set_byte(decode(repeat('00', 56 - octet_length(message)), 'hex'),
                                        0, 128)
                             || int8send(octet_length(message)::bigint * 8);
      word_mask constant bigint := 4294967295;
      h0 constant bigint := x'67452301'::bigint;
      h1 constant bigint := x'efcdab89'::bigint;
      h2 constant bigint := x'98badcfe'::bigint;
      h3 constant bigint := x'10325476'::bigint;
      a bigint := h0;
      b bigint := h1;
      c bigint := h2;
      d bigint := h3;
      e bigint := x'c3d2e1f0'::bigint;
      words bigint[] := array_fill(0::bigint, ARRAY[80], ARRAY[0]);
      word bigint;
      round_value bigint;
      round_constant bigint;
      next_a bigint;
      prefix bytea;
    BEGIN
      FOR i IN 0..15 LOOP
        words[i] := (get_byte(block, 4*i)::bigint << 24) | (get_byte(block, 4*i+1)::bigint << 16)
                   | (get_byte(block, 4*i+2)::bigint << 8) | get_byte(block, 4*i+3)::bigint;
      END LOOP;
      FOR i IN 16..79 LOOP
        word := words[i-3] # words[i-8] # words[i-14] # words[i-16];
        words[i] := ((word << 1) | (word >> 31)) & word_mask;
      END LOOP;
      FOR i IN 0..79 LOOP
        IF i < 20 THEN
          round_value := (b & c) | ((~b) & d);
          round_constant := x'5a827999'::bigint;
        ELSIF i < 40 THEN
          round_value := b # c # d;
          round_constant := x'6ed9eba1'::bigint;
        ELSIF i < 60 THEN
          round_value := (b & c) | (b & d) | (c & d);
          round_constant := x'8f1bbcdc'::bigint;
        ELSE
          round_value := b # c # d;
          round_constant := x'ca62c1d6'::bigint;
        END IF;
        next_a := ((((a << 5) | (a >> 27)) & word_mask)
                   + round_value + e + round_constant + words[i]) & word_mask;
        e := d;
        d := c;
        c := ((b << 30) | (b >> 2)) & word_mask;
        b := a;
        a := next_a;
      END LOOP;
      -- UUIDv5 takes the first 128 bits and sets the version and RFC variant.
      prefix := int4send(((a + h0) & word_mask)::bit(32)::integer)
             || int4send(((b + h1) & word_mask)::bit(32)::integer)
             || int4send(((c + h2) & word_mask)::bit(32)::integer)
             || int4send(((d + h3) & word_mask)::bit(32)::integer);
      prefix := set_byte(prefix, 6, (get_byte(prefix, 6) & 15) | 80);
      prefix := set_byte(prefix, 8, (get_byte(prefix, 8) & 63) | 128);
      RETURN encode(prefix, 'hex')::uuid;
    END $$""")


def _install_evidence_checks() -> None:
    op.execute("""CREATE FUNCTION orchestration.batch_pr_fields(record jsonb, required jsonb)
    RETURNS boolean LANGUAGE sql STABLE AS $$
      SELECT CASE WHEN jsonb_typeof(record) = 'object' THEN
        NOT EXISTS (
          SELECT 1 FROM jsonb_each_text(required) AS f(key, kind)
          WHERE (CASE kind
            WHEN 'uuid' THEN jsonb_typeof(record -> key) = 'string'
              AND (record ->> key) ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
            WHEN 'sha256' THEN jsonb_typeof(record -> key) = 'string'
              AND (record ->> key) ~ '^[0-9a-f]{64}$'
            WHEN 'sha' THEN jsonb_typeof(record -> key) = 'string'
              AND (record ->> key) ~ '^[0-9a-f]{40}$'
            WHEN 'positive_int' THEN jsonb_typeof(record -> key) = 'number'
              AND (record ->> key) ~ '^[1-9][0-9]*$'
            WHEN 'reference' THEN jsonb_typeof(record -> key) = 'string'
              AND length(record ->> key) BETWEEN 1 AND 200
            WHEN 'nullable_reference' THEN (record -> key) = 'null'::jsonb
              OR (jsonb_typeof(record -> key) = 'string'
                  AND length(record ->> key) BETWEEN 1 AND 200)
            WHEN 'time' THEN jsonb_typeof(record -> key) = 'string'
              AND (record ->> key) ~ ('^[0-9]{4}-[0-9]{2}-[0-9]{2}T' ||
                '([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{1,6})?' ||
                '(Z|[+-][0-9]{2}:[0-9]{2})$')
              AND pg_input_is_valid(record ->> key, 'timestamp with time zone')
            ELSE jsonb_typeof(record -> key) = kind
          END) IS NOT TRUE
        ) AND NOT EXISTS (
          SELECT 1 FROM jsonb_object_keys(record) AS actual(key)
          WHERE NOT required ? actual.key
        ) ELSE false END
    $$""")
    # Match domain.policy.content_hash: sorted keys, compact JSON and ASCII escaping.
    # JSONB's normal text encoding already escapes quotes and ASCII control characters.
    op.execute("""CREATE FUNCTION orchestration.batch_pr_canonical_json(value jsonb)
    RETURNS text LANGUAGE sql IMMUTABLE STRICT AS $$
      SELECT CASE jsonb_typeof(value)
        WHEN 'object' THEN (
          SELECT '{' || COALESCE(string_agg(
            orchestration.batch_pr_canonical_json(to_jsonb(key)) || ':' ||
            orchestration.batch_pr_canonical_json(item), ',' ORDER BY key COLLATE "C"), '') || '}'
          FROM jsonb_each(value) AS entry(key, item)
        )
        WHEN 'array' THEN (
          SELECT '[' || COALESCE(string_agg(
            orchestration.batch_pr_canonical_json(item), ',' ORDER BY position), '') || ']'
          FROM jsonb_array_elements(value) WITH ORDINALITY AS entry(item, position)
        )
        WHEN 'string' THEN (
          SELECT string_agg(CASE
            WHEN codepoint < 127 THEN ch
            WHEN codepoint < 65536 THEN chr(92) || 'u' || lpad(to_hex(codepoint), 4, '0')
            ELSE chr(92) || 'u' || to_hex(55296 + (codepoint - 65536) / 1024) ||
                 chr(92) || 'u' || to_hex(56320 + (codepoint - 65536) % 1024)
          END, '' ORDER BY position)
          FROM regexp_split_to_table(value::text, '') WITH ORDINALITY AS chars(ch, position)
          CROSS JOIN LATERAL (SELECT ascii(ch) AS codepoint) AS code
        )
        ELSE value::text
      END
    $$""")
    op.execute("""CREATE FUNCTION orchestration.batch_pr_digest(value jsonb)
    RETURNS text LANGUAGE sql IMMUTABLE STRICT AS $$
      SELECT encode(sha256(convert_to(orchestration.batch_pr_canonical_json(value), 'UTF8')), 'hex')
    $$""")
    op.execute("""CREATE FUNCTION orchestration.batch_pr_check_matches(
        evidence jsonb, expected_kind text, scope_hash text, contributors jsonb,
        reserved timestamptz)
    RETURNS boolean LANGUAGE plpgsql STABLE AS $$ BEGIN
      IF NOT orchestration.batch_pr_fields(evidence,
         '{"kind":"string","evidence_id":"uuid","artifact_sha256":"sha256","scope_sha256":"sha256",
           "identity":"object","verdict":"string","completed_at":"time","observed_at":"time",
           "expires_at":"time"}')
        OR NOT orchestration.batch_pr_fields(evidence -> 'identity',
          '{"principal_id":"uuid","session_id":"uuid"}')
      THEN RETURN false; END IF;
      RETURN (evidence ->> 'kind') = expected_kind AND (evidence ->> 'verdict') = 'PASS'
        AND (evidence ->> 'scope_sha256') = scope_hash
        AND (evidence ->> 'completed_at')::timestamptz <= (evidence ->> 'observed_at')::timestamptz
        AND (evidence ->> 'observed_at')::timestamptz <= reserved
        AND reserved < (evidence ->> 'expires_at')::timestamptz
        AND NOT EXISTS (
          SELECT 1 FROM jsonb_array_elements(contributors) AS contributor(identity)
          WHERE contributor.identity->'principal_id' = evidence#>'{identity,principal_id}'
             OR contributor.identity->'session_id' = evidence#>'{identity,session_id}'
        );
    END $$""")
    op.execute("""CREATE FUNCTION orchestration.batch_pr_request_matches(request jsonb)
    RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
    DECLARE
      evidence jsonb := request -> 'evidence';
      scope jsonb := evidence -> 'scope';
      binding jsonb := scope -> 'binding';
      permit jsonb := evidence -> 'permit';
      contributors jsonb := scope -> 'contributors';
      reserved timestamptz;
      scope_hash text;
    BEGIN
      IF NOT orchestration.batch_pr_fields(request, '{"operation_id":"uuid",
          "journal_version":"positive_int","reserved_at":"time","evidence":"object",
          "evidence_digest":"sha256"}')
        OR NOT orchestration.batch_pr_fields(evidence, '{"scope":"object","refs_observed_at":"time",
            "refs_expires_at":"time","regression":"object","review":"object","permit":"object"}')
        OR NOT orchestration.batch_pr_fields(scope, '{"binding":"object","repository":"reference",
            "source_ref":"reference","base_ref":"reference","source_ownership_ref":"reference",
            "source_generation":"nullable_reference","develop_base_sha":"sha",
            "full_diff_sha256":"sha256","contributors":"array"}')
        OR NOT orchestration.batch_pr_fields(binding, '{"approval_id":"uuid","policy":"object",
            "task_ids":"array","receipts":"array","anchor_sha":"sha","head_sha":"sha"}')
        OR NOT orchestration.batch_pr_fields(binding -> 'policy', '{"batch_id":"uuid",
            "manifest_revision":"positive_int","manifest_hash":"sha256","policy_revision":"reference",
            "policy_hash":"sha256","routing_configuration_hash":"sha256"}')
        OR NOT orchestration.batch_pr_fields(permit,
          '{"permission_id":"uuid","scope_sha256":"sha256","credential_subject":"reference",
            "action":"string","valid_from":"time","expires_at":"time"}')
      THEN RETURN false; END IF;
      IF jsonb_array_length(contributors) = 0
        OR EXISTS (
          SELECT 1 FROM jsonb_array_elements(contributors) AS item(identity)
          WHERE NOT orchestration.batch_pr_fields(identity,
            '{"principal_id":"uuid","session_id":"uuid"}')
        )
        OR EXISTS (
          SELECT 1 FROM jsonb_array_elements(binding -> 'receipts') AS item(receipt)
          WHERE NOT orchestration.batch_pr_fields(receipt,
            '{"operation_id":"uuid","receipt_sha256":"sha256"}')
        )
      THEN RETURN false; END IF;
      reserved := (request ->> 'reserved_at')::timestamptz;
      scope_hash := orchestration.batch_pr_digest(scope);
      RETURN reserved <= clock_timestamp()
        AND (evidence ->> 'refs_observed_at')::timestamptz <= reserved
        AND reserved < (evidence ->> 'refs_expires_at')::timestamptz
        AND (scope -> 'develop_base_sha') <> (binding -> 'head_sha')
        AND (permit ->> 'action') = 'open_pr'
        AND (permit ->> 'scope_sha256') = scope_hash
        AND (permit ->> 'valid_from')::timestamptz <= reserved
        AND reserved < (permit ->> 'expires_at')::timestamptz
        AND orchestration.batch_pr_check_matches(
          evidence -> 'regression', 'full_regression', scope_hash, contributors, reserved)
        AND orchestration.batch_pr_check_matches(
          evidence -> 'review', 'independent_review', scope_hash, contributors, reserved)
        AND (evidence #>> '{regression,evidence_id}') <> (evidence #>> '{review,evidence_id}')
        AND (permit ->> 'permission_id') NOT IN (
          evidence #>> '{regression,evidence_id}', evidence #>> '{review,evidence_id}')
        AND (request ->> 'evidence_digest') = orchestration.batch_pr_digest(
          request - 'evidence_digest');
    END $$""")


def upgrade() -> None:
    _install_operation_identity()
    _install_evidence_checks()
    op.execute("""CREATE FUNCTION orchestration.batch_array_prefix(previous jsonb, candidate jsonb)
    RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
      SELECT CASE
        WHEN jsonb_typeof(previous) = 'array' AND jsonb_typeof(candidate) = 'array'
        THEN jsonb_array_length(candidate) >= jsonb_array_length(previous)
          AND NOT EXISTS (
            SELECT 1 FROM jsonb_array_elements(previous) WITH ORDINALITY AS item(value, position)
            WHERE item.value::text IS DISTINCT FROM
              (candidate -> (item.position::integer - 1))::text
          )
        ELSE false
      END
    $$""")
    # Match the existing control lock key exactly, including UUIDs with the low bitfield signed.
    op.execute("""CREATE FUNCTION orchestration.batch_control_key(batch_id uuid)
    RETURNS bigint LANGUAGE sql IMMUTABLE STRICT AS $$
      SELECT (('x' || right(replace(batch_id::text, '-', ''), 16))::bit(64)::bigint
              & 9223372036854775807::bigint)
    $$""")
    op.execute("""CREATE FUNCTION orchestration.interlock_batch_work()
    RETURNS trigger LANGUAGE plpgsql AS $$
    DECLARE
      reserved boolean;
    BEGIN
      PERFORM pg_advisory_xact_lock(orchestration.batch_control_key(NEW.batch_id));
      -- A locking read also fences callers using an older repeatable-read snapshot.
      SELECT run.payload ? 'final_pr_request' INTO reserved
        FROM orchestration.supervisor_batches AS run
        WHERE run.batch_id = NEW.batch_id FOR NO KEY UPDATE;
      IF reserved AND NOT (
        TG_OP = 'INSERT' AND EXISTS (
          SELECT 1 FROM orchestration.jobs AS existing
          WHERE existing.idempotency_key = NEW.idempotency_key AND existing.batch_id = NEW.batch_id
        )
      ) THEN RAISE EXCEPTION 'batch PR reservation precludes outstanding work'; END IF;
      RETURN NEW;
    END $$""")
    op.execute("""
      CREATE TRIGGER supervisor_batch_work_interlock
        BEFORE INSERT OR UPDATE OF batch_id, state ON orchestration.jobs FOR EACH ROW
        WHEN (NEW.state IN ('queued', 'leased', 'running', 'reconciling'))
        EXECUTE FUNCTION orchestration.interlock_batch_work()
    """)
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
      latest_completion timestamptz;
    BEGIN
      IF (NEW.payload ->> 'version') IS DISTINCT FROM NEW.version::text
        OR jsonb_typeof(NEW.payload -> 'version') IS DISTINCT FROM 'number' THEN
        RAISE EXCEPTION 'batch snapshot version must match journal version';
      END IF;
      IF TG_OP = 'INSERT' THEN
        IF request IS NOT NULL OR confirmation IS NOT NULL THEN
          RAISE EXCEPTION 'a batch must exist before a final PR request';
        END IF;
        RETURN NEW;
      END IF;

      before_payload := OLD.payload;
      IF (before_payload -> 'reference')::text IS DISTINCT FROM (NEW.payload -> 'reference')::text
        OR NOT orchestration.batch_array_prefix(
           before_payload -> 'completed', NEW.payload -> 'completed')
        OR NOT orchestration.batch_array_prefix(
           before_payload -> 'operations', NEW.payload -> 'operations')
        OR NOT orchestration.batch_array_prefix(
           COALESCE(before_payload -> 'failures', '[]'::jsonb),
           COALESCE(NEW.payload -> 'failures', '[]'::jsonb))
        OR jsonb_array_length(NEW.payload -> 'completed')
           <> jsonb_array_length(NEW.payload -> 'operations')
      THEN RAISE EXCEPTION 'batch completion and failure histories must be ordered'; END IF;

      IF (before_payload -> 'sync_pending') <> 'null'::jsonb
        AND (NEW.payload -> 'sync_pending') IS DISTINCT FROM (before_payload -> 'sync_pending')
        AND (
          (NEW.payload -> 'sync_pending') IS DISTINCT FROM 'null'::jsonb
          OR (NEW.payload - 'version' - 'sync_pending')::text
             IS DISTINCT FROM (before_payload - 'version' - 'sync_pending')::text
        )
      THEN RAISE EXCEPTION 'batch acknowledgment must settle the exact pending synchronization';
      END IF;

      IF before_payload ? 'final_pr_request' THEN
        IF request::text IS DISTINCT FROM (before_payload -> 'final_pr_request')::text
          OR before_payload ? 'final_pr_confirmation'
          OR (NEW.payload - 'version' - 'final_pr_confirmation')::text
             IS DISTINCT FROM (before_payload - 'version')::text
          OR NOT orchestration.batch_pr_fields(confirmation, '{"proof_id":"uuid",
                 "proof_sha256":"sha256","operation_id":"uuid","request_digest":"sha256",
                 "pr_number":"positive_int","route_revision":"reference","observed_at":"time"}')
          OR (confirmation -> 'operation_id') IS DISTINCT FROM (request -> 'operation_id')
          OR (confirmation -> 'request_digest') IS DISTINCT FROM (request -> 'evidence_digest')
          OR (confirmation ->> 'observed_at')::timestamptz NOT BETWEEN
             (request ->> 'reserved_at')::timestamptz AND clock_timestamp()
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
      IF NOT pg_try_advisory_xact_lock(orchestration.batch_control_key(NEW.batch_id)) THEN
        RAISE EXCEPTION 'batch work is settling under the control lock';
      END IF;
      IF EXISTS (
        SELECT 1 FROM orchestration.jobs AS job WHERE job.batch_id = NEW.batch_id
          AND job.state IN ('queued','leased','running','reconciling')
      ) THEN RAISE EXCEPTION 'batch has outstanding work'; END IF;
      IF (request ->> 'operation_id') IS DISTINCT FROM
        orchestration.batch_pr_operation_id(NEW.batch_id)::text
      THEN RAISE EXCEPTION 'final PR operation ID must match its batch'; END IF;
      IF NOT orchestration.batch_pr_request_matches(request)
        OR (request ->> 'journal_version') IS DISTINCT FROM NEW.version::text
        OR (NEW.payload - 'version' - 'final_pr_request')::text
           IS DISTINCT FROM (before_payload - 'version')::text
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
        OR (binding #> '{policy,batch_id}') IS DISTINCT FROM (reference -> 'batch_id')
        OR (binding #> '{policy,manifest_revision}') IS DISTINCT FROM (reference -> 'revision')
        OR (binding #> '{policy,manifest_hash}') IS DISTINCT FROM (reference -> 'sha256')
        OR (binding -> 'task_ids') IS DISTINCT FROM (before_payload -> 'completed')
        OR (binding -> 'anchor_sha') IS DISTINCT FROM (before_payload -> 'anchor_sha')
        OR (binding -> 'head_sha') IS DISTINCT FROM (before_payload -> 'head_sha')
        OR NOT EXISTS (
          SELECT 1 FROM orchestration.approved_manifests AS manifest
          JOIN orchestration.authorization_batches AS authority USING (batch_id)
          WHERE manifest.batch_id = NEW.batch_id AND manifest.revision = authority.current_revision
            AND manifest.revision::text = binding #>> '{policy,manifest_revision}'
            AND manifest.manifest_hash = binding #>> '{policy,manifest_hash}'
            AND manifest.approval_id::text = binding ->> 'approval_id'
            AND manifest.revoked_at IS NULL
            AND manifest.payload ->> 'policy_revision' =
              ((binding #>> '{policy,policy_revision}') || '@' ||
               (binding #>> '{policy,policy_hash}'))
            AND manifest.payload ->> 'routing_configuration_hash' =
              binding #>> '{policy,routing_configuration_hash}'
        )
        OR (SELECT count(*) FROM orchestration.supervisor_batch_events AS history
            WHERE history.batch_id = NEW.batch_id AND history.version BETWEEN 1 AND OLD.version)
           <> OLD.version
        OR NOT EXISTS (
          SELECT 1 FROM orchestration.supervisor_batch_events AS history
          WHERE history.batch_id = NEW.batch_id AND history.version = OLD.version
            AND history.payload::text = before_payload::text
        )
      THEN RAISE EXCEPTION 'final PR reservation must bind the unchanged settled batch'; END IF;

      SELECT jsonb_agg(receipt.value -> 'operation_id' ORDER BY receipt.position)
        INTO receipt_operations
        FROM jsonb_array_elements(binding -> 'receipts')
        WITH ORDINALITY AS receipt(value, position);
      IF receipt_operations IS DISTINCT FROM (before_payload -> 'operations') THEN
        RAISE EXCEPTION 'final PR reservation must preserve receipt order';
      END IF;
      IF EXISTS (
        SELECT 1 FROM jsonb_array_elements(binding -> 'receipts') AS item(receipt)
        WHERE NOT EXISTS (
          SELECT 1 FROM orchestration.source_integrations AS stored
          WHERE stored.operation_id = (receipt ->> 'operation_id')::uuid
            AND stored.phase = 'done'
            AND orchestration.batch_pr_digest(stored.payload) = (receipt ->> 'receipt_sha256')
        )
      ) THEN RAISE EXCEPTION 'final PR reservation must preserve exact receipt digests'; END IF;
      SELECT greatest(
        (before_payload #>> '{head_ci,observed_at}')::timestamptz,
        max((stored.payload #>> '{merge,observed_at}')::timestamptz),
        max((stored.payload #>> '{cleanup,observed_at}')::timestamptz)
      ) INTO latest_completion
      FROM orchestration.source_integrations AS stored
      JOIN jsonb_array_elements(receipt_operations) AS operations(id)
        ON stored.operation_id = (id #>> '{}')::uuid;
      IF (request #>> '{evidence,refs_observed_at}')::timestamptz < latest_completion
        OR (request #>> '{evidence,regression,completed_at}')::timestamptz < latest_completion
        OR (request #>> '{evidence,review,completed_at}')::timestamptz < latest_completion
      THEN RAISE EXCEPTION 'final PR evidence must follow the completed receipt chain'; END IF;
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
            AND run.payload::text = NEW.payload::text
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
    DECLARE
      evidence jsonb := NEW.payload #> '{final_pr_request,evidence}';
      checked_at timestamptz;
    BEGIN
      IF NOT EXISTS (
        SELECT 1 FROM orchestration.supervisor_batch_events AS journal
        WHERE journal.batch_id = NEW.batch_id AND journal.version = NEW.version
          AND journal.payload::text = NEW.payload::text
          AND (
            NOT (NEW.payload ? 'final_pr_request')
            OR journal.event_id = orchestration.batch_pr_event_id(NEW.payload)
          )
      ) THEN RAISE EXCEPTION 'batch transition requires its exact journal event'; END IF;
      IF evidence IS NULL THEN RETURN NULL; END IF;
      checked_at := clock_timestamp();
      IF NOT EXISTS (
        SELECT 1 FROM orchestration.approved_manifests AS manifest
        JOIN orchestration.authorization_batches AS authority USING (batch_id)
        WHERE manifest.batch_id = NEW.batch_id AND manifest.revision = authority.current_revision
          AND manifest.approval_id = (evidence #>> '{scope,binding,approval_id}')::uuid
          AND manifest.revoked_at IS NULL
          AND greatest((manifest.payload ->> 'approved_at')::timestamptz,
                       (manifest.payload ->> 'not_before')::timestamptz) <= checked_at
          AND checked_at < (manifest.payload ->> 'expires_at')::timestamptz
      ) THEN RAISE EXCEPTION 'batch PR transition requires current approval'; END IF;
      IF NOT (NEW.payload ? 'final_pr_confirmation') AND checked_at >= least(
        (evidence ->> 'refs_expires_at')::timestamptz,
        (evidence #>> '{regression,expires_at}')::timestamptz,
        (evidence #>> '{review,expires_at}')::timestamptz,
        (evidence #>> '{permit,expires_at}')::timestamptz
      ) THEN RAISE EXCEPTION 'batch PR evidence expired before commit'; END IF;
      RETURN NULL;
    END $$""")
    op.execute("""
      CREATE CONSTRAINT TRIGGER supervisor_batch_pr_requires_event
        AFTER INSERT OR UPDATE ON orchestration.supervisor_batches DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION orchestration.require_batch_pr_event()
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
      DROP TRIGGER supervisor_batch_work_interlock ON orchestration.jobs;
      DROP FUNCTION orchestration.require_batch_pr_event();
      DROP FUNCTION orchestration.guard_batch_pr_event();
      DROP FUNCTION orchestration.batch_pr_event_id(jsonb);
      DROP FUNCTION orchestration.guard_batch_pr_projection();
      DROP FUNCTION orchestration.interlock_batch_work();
      DROP FUNCTION orchestration.batch_control_key(uuid);
      DROP FUNCTION orchestration.batch_pr_request_matches(jsonb);
      DROP FUNCTION orchestration.batch_pr_check_matches(jsonb, text, text, jsonb, timestamptz);
      DROP FUNCTION orchestration.batch_pr_digest(jsonb);
      DROP FUNCTION orchestration.batch_pr_canonical_json(jsonb);
      DROP FUNCTION orchestration.batch_pr_fields(jsonb, jsonb);
      DROP FUNCTION orchestration.batch_pr_operation_id(uuid);
      DROP FUNCTION orchestration.batch_array_prefix(jsonb, jsonb);
    """)
