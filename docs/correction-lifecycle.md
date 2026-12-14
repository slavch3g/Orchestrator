# Persistent DEV–CI–REV correction lifecycle — LLM-61

`CorrectionLifecycle` is internal trusted control composition. PostgreSQL owns the
issue projection and append-only transition journal. It reuses LLM-56 policy pins,
LLM-58 actual runner/worktree/handoff provenance and LLM-49 scheduler/lease recovery.
No agent-facing write API, polling worker, provider activation, merge or deployment
is added. Both production funding paths stay disabled; LLM-22 remains blocked.

## Progression and evidence

The flow is DEV → RECONCILING → CI → READY_REV → REV → RECONCILING → VALIDATED.
Failed DEV, deterministic CI, rejected/incomplete REV and interruption use one
CORRECTION counter. Initial round0 plus at most rounds1–3 are permitted across all
roles/jobs. A subsequent failure ends FAILED. The unique batch/issue identity,
monotonic projection counter and immutable journal prevent restart/new-job resets.
Queue/manifest per-role attempt allowances remain additional independent limits.

Trusted control calls `prepare_attempt` before worktree/request/provider preparation.
Only initial DEV, the current correction DEV, or independent REV after successful
deterministic CI is eligible. The compiler accepts an explicit trusted
`lifecycle_round` from this persisted aggregate; it does not derive this shared
round from a role-specific job attempt number. Legacy callers retain the original
attempt-number check. Packet context, handoff and registration bind the same round;
registration compares it with durable state again. Policy content/hash is unchanged.
Unsupported autonomous nested/elevated/exceptional tasks still reject; supervised
nested work retains its configured parent route.

Preparation now persists an immutable exact-attempt intent before dispatch, including
lifecycle/version/round, role, lease/fence, packet/policy, candidate/integration base,
request hash and original absolute/monotonic allowance. One preparation is allowed
per issue/version, with one unresolved preparation per issue. A separate immutable
phase journal records prepared → dispatching → registered → reconciling → resolved.
Only a single compare-and-swap can consume prepared → dispatching. Duplicate calls
and restarted controllers cannot obtain a second dispatch or reconstruct an allowance.

Trusted control uses `dispatch_prepared`, which consumes the intent, rechecks current
eligibility and CI, and invokes the existing guarded scheduler with a mandatory
registration callback. The scheduler checks the lifecycle guard before its funding
boundary and again immediately before provider start. Registration matches the
exact consumed intent and commits the projection, lifecycle event and registered
intent atomically. Rejection, ambiguous start or callback failure keeps the intent
and reservation in reconciliation; an owned runner receives bounded stop handling.
The final dispatch guard rechecks durable lifecycle version, phase, shared round,
exact consumed intent and current attempt eligibility for both DEV and REV. It
serializes on the same singleton lock as lifecycle invalidation. Invalidation
quarantines prepared/dispatching permissions atomically with the lifecycle change,
retaining exact attempt tracking and the unresolved reservation. If invalidation
commits before the final gate, no runner starts. If it follows that gate, the intent
and registration/stop path retain ownership for exact-attempt reconciliation; no
database lock is held across provider I/O.
Autonomous batch dispatch also requires the live startup ownership described in the
[batch contract](batch-lifecycle.md). The scheduler verifies the same guard that
protected the newly committed reservation and uses the lifecycle's registration
port. After the registration transaction returns successfully, the scheduler
releases the guard before entering worker monitoring.
The persistence gates recheck that owner after the SQL work for consumption and
registration. Cancellation invalidates the guard for pending writes. If a
transaction may have committed, the preparation and singleton lease require exact
reconciliation before the slot can be released, including when a registration
event arrived after the caller lost its acknowledgment.
Even an initial attempt that never registered is durably discoverable by attempt ID
and lifecycle identity, independently of local Python/controller memory.

Runner attachment requires the actual adapter-owned handle for the original exact
request and a live fenced/authorized started scheduler reservation. Model execution
remains through the existing guarded runner/scheduler; this coordinator never calls
provider start/resume. Provider activation or changing the funding contracts needs
separate authorization/review. Trusted control must use the lifecycle preparation
gate; arbitrary direct library/DB calls by the trusted control owner are outside
the agent trust boundary, just as with approval writes.

DEV/REV submission takes a private control-store receipt ID, loads its actual
immutable accepted record and matches the current session/candidate/base. Agent
reports or UUIDs alone do not authenticate a receipt. LLM-58 acceptance proves full
structured-output equality with collected runner output. DEV self-review, old or
substituted sessions, targets and records reject. REV's actual checkout/request SHA
is the candidate; the packet's authorized integration base remains distinct.
Scheduler candidate/base mismatch is allowed only for REV through an explicitly
injected trusted current worktree/DEV-target binding; default remains deny.

`CIVerifier` is an authenticated deterministic integration port supplied by trusted
control, never an agent argument. Each observation must re-read the current remote
head/base and authenticated run/check identities for the configured required check
set and trusted workflow policy. Schema-valid caller data is not authentication.
Missing/wrong checks, future/stale observations or unknown results deny; pending CI
does not advance; failed CI consumes one shared correction. A green check leaves
the candidate preserved in FAILED if the approved allowance cannot admit the
required independent REV. CI is checked before
REV preparation, registration, verdict acceptance and final validation. Head/base
changes or withdrawn CI invalidate stored CI/review evidence; active REV enters
reconciliation and retains its reservation. Validated state can be invalidated by
a fresh observation. It is not merge approval: integration must re-read the exact
head/base and fresh CI, including target edits, immediately before merge.

## Reservation, deadline and recovery

Successful runner output records RECONCILING first. Only the existing scheduler's
`recover` / lease transaction, with exact trusted `StopVerifier` identity, state
version, execution reference, checkpoint/hash and stop/worktree evidence, can release
the singleton reservation. Payload/process-stopped claims, journal state and timeout
do not prove stop. `stop_owned` uses the existing bounded scheduler interrupt/result
path and preserves reconciliation state even when current authority is lost.
`interrupt` preserves local dirty work/checkpoint/evidence, saves an applicable lease
checkpoint and freezes the exact reservation. It does not claim process termination.

Per-attempt request identity, original absolute deadline and original monotonic
cutoff never renew during preparation, registration or stop. Scheduler now also
clamps its own cutoff to the original prepared request cutoff. Every continuation
still rechecks authority/quota/funding; current literal-false funding contracts
prevent start/resume. There is no implicit provider substitution or paid fallback.

External runner/local receipt collection, lease reconciliation and lifecycle writes
are separate bounded operations. Ambiguous acknowledgments retain state/evidence;
never blindly re-dispatch. A crash before projection advancement leaves RECONCILING.
If the exact lease stop transaction already committed, recovery uses its persisted
trusted verification ID/proof rather than inventing a new stop observation. A
fresh coordinator can inspect/reconcile persisted receipts; it cannot rebuild an
owned runner handle or monotonic allowance from metadata. A correction uses a new
explicitly authorized bounded attempt, never a renewed original allowance.

`recover_preparation` handles prepared, dispatching and rejected-registration crashes.
It never starts/resumes a provider and never reconstructs local request/clock state.
Only exact-attempt trusted stop reconciliation resolves the preparation. An aborted
unregistered preparation is terminal for that issue/version unless the trusted audit
records a quota-only denial and the approved envelope still has allowance for the
role. A retry uses fresh quota evidence and the original shared correction counter.
Registered state is reduced to FAILED on the conservative recovery path. Normal
registered failure recovery still uses the existing bounded correction workflow.

Preparation quarantine fences registration before recovery reads the
lifecycle. When registration committed, a versioned lifecycle transition
records the exact session's pending interruption before the lease stop is
settled. A matching receipt awaiting reconciliation rejects stale startup
recovery before it can change the pending outcome. A frozen lease can settle
the recorded failure, timeout, cancellation or failed REV using the accepted
receipt and exact stop. Success still requires the existing lease report and
receipt validation. Loss of current authority still allows exact stop and
terminal failure recording, preserving the accepted receipt without advancing
to CI or independent review.

If a positive receipt is durable but the matching live success report is
absent after freeze or expiry, the existing stop verifier can settle an
interruption. The terminal lifecycle records the exact verification ID and
retains the original candidate and immutable receipt event. A restart can use
the same committed interruption without issuing another stop or turning the
receipt into success. Conflicting reports retain the lease until exact stop
verification. A verified conflicting terminal stop remains available for
explicit batch deferral.

Permission reduction is separate from success authorization: FAILED invalidation
and terminal recording can proceed after expiry, revocation or supersession. They
must preserve exact session, candidate, policy, provenance, attempt history and
counter, clear positive CI/review evidence, and retain applicable exact stop proof.
An unresolved active attempt remains RECONCILING. Successful preparation, dispatch,
registration and progression continue to require current authority; historical
approval data is used only to authenticate identity during permission reduction.

## PostgreSQL and isolation

Migration0061 follows LEFT0009, adds `issue_lifecycles` and `lifecycle_events`, and
never runs at startup. Projection and event insert share one transaction with an
expected version and event replay digest. Lock order is execution slot → issue →
authorization batch/manifest; no provider/Git/verifier or nested DB call occurs
under these locks. Current authority, policy/acceptance/base and exact fenced attempt
are rechecked transactionally, including expiry before commit. Revocation/uncertainty
blocks successful progression while retention/reconciliation remains possible.
No live lease is released by lifecycle persistence. DELETE/TRUNCATE are guarded,
journal UPDATE is forbidden, projection identity/version/correction invariants are
guarded and downgrade refuses existing history. Retry/event replay returns current
inspection state, never execution permission.

Migration0062 follows0061 and adds `lifecycle_preparations` and
`lifecycle_preparation_events`, immutable preparation payload/identity/allowance,
guarded phase transitions, unique issue/version and active-preparation constraints,
and protected history. Downgrade refuses existing preparation history. Preparation
and registration use the same singleton-first transaction order as the lifecycle;
no database lock is held across Git, CI or provider operations.

The independent RIGHT lane has its own schema history and test database55459;
LEFT uses55433. No RIGHT worktree, branch, migration, database or evidence is changed.
Future integration must explicitly reconcile migration heads and shared CI/docs
with fresh parity/regression/review; no unreviewed route union is copied here.
This child adds only `llm-61-correction-lifecycle` → `llm-13-orchestration`.

Tests cover real PostgreSQL and disposable Git, full DEV/CI/REV progression,
shared mixed-role exhaustion and restart, CI failure/staleness/target invalidation,
fabricated PASS and receipt substitution, duplicate/concurrent transitions,
transaction rollback, stop-commit crash recovery, revoked/expired authority,
checkpoint preservation, unresolved reservation retention, no self-approval,
schema parity and immutable history. Tests inject deterministic CI/runner/stop
ports; they do not activate or probe a live provider.
