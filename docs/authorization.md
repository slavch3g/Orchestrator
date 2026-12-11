# Batch and exceptional-model authorization — LLM-45

This internal library implements deterministic permission checks without activating
provider dispatch or changing queue/lease release rules. V1 supports only the
configured Orchestrator project and slavch3g/Orchestrator repository.

## Approved manifests

ApprovedManifest names a batch UUID, strictly increasing revision, project/repo,
base SHA, policy revision, execution window, founder approval UUID/timestamp and
explicit task entries. Each task names an issue and DEV/REV/SUP role, descriptive
scope and acceptance/scope hash, model/effort envelope, final deadline, maximum
attempts (1–4) and per-attempt budget (at most 1,800 seconds). Every job must bind
the exact manifest SHA256 digest, revision, base/policy and scope hash. The digest
uses sorted compact JSON over the validated complete approval snapshot.

PostgresAuthorizationStore.approve_manifest is a **trusted internal write**.
Only authenticated founder commands may call it in future control integration.
approved_by="Georgi" is validated provenance data, not authentication or a digital
signature. No HTTP/MCP approval endpoint or agent-callable tool is added here.
Agents/SUP proposals, labels, parent issues and backlog creation cannot call this
boundary or grant permission. Database administrators remain trusted.

An explicit revision must advance the serialized batch pointer by exactly one;
existing rows remain history. New children need their own named entry in that new
founder-approved snapshot. Generic parent/batch goals never imply inclusion.
Previous jobs cannot silently adopt a new revision. Approval payloads are frozen
and revalidated at runtime, even after Pydantic model_construct/model_copy. SQL
triggers reject content changes, revision rollback/skips and undoing revocation.
Migration 0005 also blocks DELETE and TRUNCATE (including CASCADE) of batch
pointers, manifests, exceptional grants and the authorized-attempt ledger, and
blocks every ledger UPDATE. Delete/reinsert cannot restore revoked grants or
reset revision/attempt history. Only permitted monotonic revocation and revision
advancement remain mutable. Downgrade refuses populated history.
revoke(approval_id) is monotonic/idempotent; restoration requires a fresh approval.
Migration downgrade refuses populated approval history. A durable authorized-attempt
ledger consumes each attempt allowance once across all jobs for the named task/role
and revision; re-enqueueing a fresh job cannot reset retry limits. Continuation
checks still revalidate current authority and do not consume another allowance.

## Model and exceptional attempt rules

The initial reviewed model catalog deliberately accepts only **gpt-6.1-sol**.
Unknown models, aliases and unclassified tiers fail closed; adding supported model
identifiers requires an explicit reviewed catalog change. This catalog classifies
policy eligibility, not provider availability. No live capability or quota probe
is performed here. Known effort values are minimal/low/medium/high/xhigh/max/ultra.
The model and effort must first be in the task's approved envelope.

Extra High (xhigh) or lower needs no additional model-specific approval. Max/Ultra
also requires a separate ExceptionalApproval recorded by the trusted founder
boundary, naming the exact batch revision/hash, issue, role, scope, model, effort,
attempt UUID **and ordinal**, time window, final deadline and bounded time budget.
The grant cannot exceed the batch/task/job allowance. Each retry has a new attempt
UUID and requires a new exact grant. Generic approval, an old attempt's grant or
SUP recommendation cannot satisfy this check. Exceptional grants can be revoked
independently. These regression fixtures never execute Max/Ultra or consume credits.

## Checking persisted attempts

check_attempt(LeaseIdentity) reads authoritative PostgreSQL state in a bounded
transaction. It checks the singleton slot, current lease UUID/owner/fence, actual
job and attempt records, current manifest revision/content, revocation and DB
clock. It uses no process-local approval cache. The attempt must be leased/running,
within lease/deadline/window and retry bounds. Reconciling or expired ownership
cannot be authorized. Unknown/corrupt input raises AuthorizationDenied; connection,
lock/statement timeout or ambiguous commit acknowledgement raises
AuthorizationUnavailable. Neither exception releases the reservation or proves
that an execution stopped. Existing exact-attempt reconciliation remains required.

The returned AuthorizationDecision binds the attempt and manifest, evaluation
UTC timestamp and earliest applicable expiry. It is an audit snapshot, **not a
bearer capability**. Revocation or revision changes can invalidate it immediately.
Later dispatch/continuation integration must recheck current authority and safely
stop/checkpoint on lost authority, then reconcile using existing verified-stop
rules. Queue claims remain reservations and never call providers. Do not treat
this library as an enabled worker, approval authentication or dispatch service.
Quota policy, funding and later scheduler/control integrations are outside LLM-45.

## Verification

Run make check and make test with the documented guarded loopback PostgreSQL test
database. Tests cover explicit inclusion/revision, no parent/sub-issue inheritance,
role/scope/base/policy/model changes, routine and exceptional effort, expiry,
revocation and supersession, actual reconciled retries, deadline/lease boundaries,
invalid runtime data, concurrent revisions, immutable history, separate-process
restart, connection loss/ambiguous commit and retained reservations. Full tests
also run migration parity/round-trip and all existing queue/lease/runner cases.
The PR targets llm-11-scheduler; CI keeps every existing check and permission.


Disposable PostgreSQL test cleanup uses owner-only ALTER TABLE to disable only the
history DELETE triggers inside the cleanup transaction, checks both the URL and
actual orchestrator_test database identity, then restores the triggers before
commit. Failed cleanup rolls back transactional DDL. This test-only administrative
path is absent from runtime code and exposes no GUC/approval bypass. Runtime DML
cannot remove history; trusted schema owners/admins can still alter/drop triggers
and must never be treated as untrusted runtime SQL writers.


## Composed pins and time domain — LLM-13 correction A

`policy_revision` pins the reviewed Engineering Playbook revision and hash.
`routing_configuration_hash` independently pins all reviewed routing content.
Both bind the canonical approved manifest digest used by jobs, decisions, packets,
routing and persisted evidence. `require_manifest_policy` rejects missing or
incompatible composition at approval and every evaluation. Legacy records retain
their original digest for inspection and cannot execute without a newly approved
revision; the append-only database history is unchanged.

`PostgresAuthorizationStore.current_time()` reads `clock_timestamp()` through a
bounded database transaction and never falls back to the host clock. Consumers
use that same domain for persisted eligibility, packet age and expiry. Local
monotonic execution cutoffs remain independent and never renew. External evidence
with future timestamps still denies; test CI/permit fixtures must deliberately
use database time rather than assume host/database clock equality.
