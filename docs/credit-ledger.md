# Manual credit permission and bounded ledger — LLM-47

This internal accounting library records founder permission, conservative resource
holds and final usage. It has no provider purchase, top-up, debit, API-key fallback,
live probe or dispatch method. Existing worker/control dispatch stays disabled.
CreditPermit always reports live_dispatch_enabled=False. Synthetic capability
fixtures are not evidence of live metered support. LLM-48's supported-interface
assessment establishes no enforceable credit path; [funding capabilities and
remaining blockers](provider-funding-capabilities.md). Later integration cannot
use credit permission as a substitute for provider controls.

## Trusted approval and default OFF

No credit program/permission means OFF. CreditPermission.enabled defaults False;
only an explicit enabled founder snapshot can pass. approve/revoke are trusted
internal founder-control operations, not agent tools or HTTP/MCP endpoints.
approved_by="Georgi" is required provenance data, not authentication. Later control
integration must bind these methods to the authenticated founder. SUP, DEV/REV
output, labels and supervised developer manual credits cannot grant runtime rights.

Permissions bind an exact current approved batch manifest revision/hash, named
task/role/scope entries, codex provider, opaque approved account reference, explicit
integer accounting unit, allowed model/effort envelope, finite cap, execution
window/expiry, unique authorization ID and monotonic credit revision. Financial
scope must be a subset of the approved manifest. Credit permission never creates
exceptional reasoning authority: current LLM-45 authorization, its durable attempt
allowance and any exact Max/Ultra approval must independently pass at reserve and
validation time. A finance grant cannot override those checks.

Provider/account/unit stay pinned for a batch; changing them requires a separately
approved batch rather than relabeling outstanding liabilities. A new credit revision
can change enabled state, cap, window and permitted scope without resetting history.
Enabling a cap below already-spent plus outstanding units is denied. Revocation or
expiry blocks new reservations/continuation validation and never releases holds.

## Integer units, telemetry and conservative balance

All quantities are finite non-negative integers in one explicitly bound provider
unit; positive caps/bounds are limited to signed 64-bit range. No currency conversion,
price estimate or rounding default is invented. The requested upper bound must be
supplied by trusted control/provider evidence and cover the entire attempt through
bounded safe stop/checkpoint and final usage granularity. It must not be a model's
optimistic estimate. Missing capability/balance/coverage/external-in-flight or
precision information denies new credit authority, even with founder permission.

record_telemetry is a trusted provider-port input. Capability flags default
unsupported; balance coverage, conservative bounds and final usage must be verified
for the purchased-credit funding path separately from subscription usage. Opaque
account_ref must map to the actual verified provider account in future integration.
No code here proves that mapping or observes a real provider. Fixtures only model
these contracts. Every reserve/validate reads the latest persisted account evidence;
old caller observations cannot replace newer account-wide evidence across batches.
Same-timestamp contradictions/future samples establish a refresh barrier; old
telemetry cannot restore an exhausted balance. Age >=30 seconds denies.

Under account/batch locks, require both:

    batch settled actual + all batch outstanding upper bounds + new hold <= current cap
    all account holds + settlements not covered by the balance watermark
      + unobserved external bound + balance granularity + new hold <= observed balance

Coverage must explicitly state which historical charges are reflected. Newly
settled charges after that watermark remain subtracted, so settlement followed by
reusing old balance data cannot replenish provider funds. Double-counting reported
usage is conservative. Revisions never reset these sums; account holds span batches.

## Reservations, settlement and recovery

Reservations bind a unique operation UUID and actual attempt UUID, full lease
identity/fence, job, batch, authorization ID/revision, account/unit and upper bound.
The existing singleton execution slot is locked first, then current authorization,
account and batch state. Current manifest/revocation/model/task/lease/deadline and
funding checks run inside the transaction. An attempt can have only one hold.
Exact retries are idempotent; changed operation/attempt data conflicts. The
authorization decision valid_until (including exceptional-model approval bounds) is carried into both
the final database-time reservation recheck and permit validity. Equality with any
expiry denies. Late writes roll back without releasing existing liabilities.
A reservation is an accounting record, never a dispatch capability; validate_reservation must recheck current
permission and returns a bounded audit snapshot, still with live dispatch disabled.
Current quota/reserve and verified funding/stop capability remain separate gates.

Settlement requires final trusted usage bound to the exact reservation/account/unit
and lease identity plus the persisted LLM-44 terminal stop verification. Running,
ambiguous, disconnected or reconciling attempts cannot release funds. No automatic
hold timeout/cancellation exists. Zero final usage is allowed only with the same
proof. Revoked/expired permission does not prevent truthful final accounting.
One immutable settlement per hold prevents double charge; exact operation replay
returns history, conflicting/new settlement identities deny. History reads after
restart are audit/recovery, not new permission to spend.

If verified actual usage exceeds its reserved upper bound, record the real cost as
an overrun and permanently block the account through this interface. Fresh telemetry
or revised permission cannot silently clear it; explicit operator/founder
reconciliation is required outside this library. This is a conservative safety
stop, not permission to exceed a cap. Unknown commit acknowledgement raises
CreditUnavailable: stop/reconcile and recover exact IDs, never issue a new debit.

## Persistence and validation

Migration 0008 adds credit accounts, batch revision roots, immutable permission and
telemetry history, reservations and final settlements. Normal DML cannot delete or
truncate history, rewrite holds/settlements, undo revocation, swap account/unit,
reset revisions or clear an overrun block. Schema administrators remain trusted
DDL operators. Downgrade refuses populated financial history. The existing guarded
loopback orchestrator_test owner-only cleanup covers these tables transactionally;
there is no runtime bypass flag. No development/hosted DB is migrated by tests.

make check and make test cover default OFF, explicit scope, cap/balance boundaries,
concurrent reservations, revisions retaining liabilities, account-wide holds,
unsupported/missing/stale telemetry, replay, expiry/revocation, final-stop evidence,
idempotency, restart, overrun and immutable history with real PostgreSQL and full
migration parity/round-trip. No real model, credit or metered provider call is used.
