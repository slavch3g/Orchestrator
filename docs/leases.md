# Fenced leases and restart reconciliation — LLM-44

`PostgresLeaseStore` implements the internal `application.leases.LeaseStore`
contract on the persistent queue. No provider dispatch, worker activation or
execution endpoint is introduced.

Migration 0003 adds lease UUID, owner, monotonic global fence, state version,
heartbeat/expiry, opaque execution reference and final verification metadata.
Durable attempt_checkpoints hold immutable UUID, owning attempt/lease/fence,
sequence, relative artifact reference, content hash and database timestamp.

- Claims increment the persistent singleton fence and allocate a new lease.
  Existing attempt IDs return history, never new execution authority.
- Mutations lock singleton then attempt and compare exact attempt/lease/owner/
  fence/version. Owner writes additionally require leased/running state and
  unexpired ownership/deadline, including in the final SQL write predicate.
- `start` moves leased → running and binds one execution reference. `heartbeat`
  renews a finite positive TTL up to 300s, bounded by the original deadline.
  Initial lease TTL is 30s; deadline is min(job expiry, claim + budget).
- `checkpoint` is fenced and idempotent for identical UUID/content; metadata
  conflicts fail. Never store prompts, raw transcripts or credentials.
- Worker `report_outcome` moves to reconciling and retains the slot. Expiry,
  `expire_active`, restart and `require_reconciliation` never release it.
  Reconciliation freezes owner writes even before expiry.
- A constant-expression partial unique index covers all leased/running/
  reconciling states together, preventing duplicate active attempts across states.

Both reconciliation and worker outcome reporting reject invalid/non-terminal
outcomes at runtime before opening a transaction, replay lookup or verifier call.
The runtime allowlist derives from the terminal-outcome contract. Thus invalid
inputs cannot alter state, verification evidence, checkpoint or slot/fence.
`reconcile` also requires a trusted control-plane StopVerifier; the default is
absent, so release/retry is disabled. The verifier must independently check the owned
process/turn, worktree and artifact. Its result binds exact lease identity,
execution reference, state version, latest checkpoint UUID/hash, verifier and
operation UUID, explicit stop/worktree confirmation and a fresh observation
(≤60s old, after heartbeat/checkpoint, never future). Missing, stale, unavailable
or mismatched evidence retains the reservation. Worker booleans are not proof.

Verified terminal history, job outcome/retry eligibility and slot release commit
atomically. Success needs matching reported success; it cannot be invented for
an ambiguous attempt. Retry is explicit, before job expiry, for failed/timed_out/
interrupted outcomes, within max_attempts (default 1, maximum 4). Started execution
also requires the latest verified checkpoint. Retry creates a new attempt/lease
and higher fence. Exact reconciliation replay returns history without affecting
a newer active slot; different old-attempt reconciliation is rejected.

Connection/commit acknowledgement failure raises QueueUnavailable. The commit
may have succeeded: stop locally, reconnect, inspect/freeze exact ownership and
reconcile before replacement. No automatic retry/release. Transactions bound lock
waits to 2s and SQL statements to 5s; these do not enforce worker process deadlines.

This library is not an authentication boundary or physical stop verifier. No live
verifier is wired. Later control/worker integration must supply protected bounded
verification, auth, lease transport and local stop-on-disconnect enforcement;
never expose verifier injection to agents. Unattended execution remains disabled.
Authorization/quota/funding/dispatch policies remain later children.

Migration 0003 quarantines legacy leases as reconciling, preserving their slot,
without assuming a process stopped. Explicit downgrade refuses any attempt
history. Empty disposable round-trips are supported; no startup/hosted migration.
PostgreSQL regressions cover restarts, expiry-at-write, stale owners, competing
execution identities, retry bounds, durable checkpoints, mismatched verification,
old-attempt replay, cross-state active-index protection, rollback/lost commit ACK,
legacy upgrade quarantine and history-preserving downgrade refusal.
