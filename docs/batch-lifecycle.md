# Persistent flat batch coordination — LLM-66

This explicitly invoked internal library composes existing LLM-63 approval,
LLM-13 issue preparation/dispatch/corrections and LLM-15 intake/evidence ports.
It exposes no mounted API, worker activation, provider probe or live funding path.
No agent can approve a manifest, supply trusted receipts or directly write SQL.

`BatchCoordinator.open` persists PREPARING before creating the sole deterministic
`batch/<batch UUID>` branch at the immutable manifest anchor. A repeated open
inspects the same intent/branch; it never creates another branch or moves a ref.
Checkpoints during PREPARING are rejected and leave the intent and journal intact.
After interruption, call `open` again with current authority. It creates a missing
branch or acknowledges the existing branch at the exact anchor before marking the
batch READY. An existing branch at a different commit blocks acknowledgment.
The scoped local Git adapter checks repository identity and preserves checkout,
unrelated branches and edits. Remote write/dispatch transports remain unactivated.

The projection transitions PREPARING → READY → ACTIVE → READY/FINAL_CHECKS.
DEFERRED retains the active issue, original budget holds and checkpoint; resume
requires current authority and exact branch head. There is one row and one active
issue pointer per batch. Selection locks current authorization and the batch row,
compares versions, filters only the immutable ordered flat issue set and uses
existing fresh Linear intake/dependency checks. Unknown or blocked tasks cannot
inject new work. Independent eligible work can be selected. Backlog discovery
remains the existing scoped proposal API and never adds tasks to the run.

Enqueue rechecks current approval, the selected batch version and the exact Git
head through the queue insert. PostgreSQL samples availability for the first
immediate enqueue. Replaying the same operation returns the persisted job and
its original schedule. A changed immutable request still conflicts.

Every dispatch first commits a unique attempt reservation and its complete existing
LLM-13 PreparationIntent. In the same trusted transaction, before the first write,
reservation binds the receiving batch to its exact current manifest revision/hash,
selected issue and authorized role, approved task snapshot/scope, current integration
head and complete policy pin (including the verified integration-base proof).
Comparing optional integration proofs alone is insufficient: unrelated first-task
batches can both have a `None` proof. Existing lifecycle validation then binds the
packet, durable preparation, attempt, active lease and fencing token; the saved
preparation must match exactly. These checks reuse current authorization and
preparation authority, without adding an approval path. A rejected reservation
changes neither batch projection, budget, journal, preparation nor queue and cannot
reach external dispatch. The coordinator acquires the verify-only Git writer lock
for the exact direct batch ref and validated commit after reading the preparation
and before reserving time. An absent, moved, symbolic or unverifiable target aborts
before the reservation. The same lock covers the reservation commit, the scheduler's
startup decision and registration of the confirmed runner handle. The scheduler
releases it after registration returns successfully and before `continue_owned`.
Rejection, exception, timeout and cancellation unwind the guard. Batch operations
that already hold database locks fail promptly on Git contention. No database
transaction spans provider startup or worker monitoring.

Replays are denied even after restart or lost external acknowledgment. The call
uses `CorrectionLifecycle.dispatch_prepared`, retaining
the existing singleton lease, preparation fencing, shared correction counter,
current authorization, quota, quality, funding and original monotonic deadline.
LLM-88 binds that startup lock to the canonical local repository, the exact
`batch/<approved UUID>` ref, its integration commit and the prepared attempt.
Worktree preparation checks the exact batch target and direct ref before creating
a worktree. This applies to REV even though it checks out the DEV candidate.
The existing Git adapter issues single-use ownership through the prepared Git
transaction. The batch store confirms the fresh reservation on that same ownership
object after commit. A released, terminated or reacquired lock cannot use a prior
time hold to consume a preparation.

Reservation, preparation consumption and lifecycle registration recheck ownership
inside their PostgreSQL transactions after the blocking writes and before commit.
Loss observed there rolls back that operation. Earlier committed holds remain
charged. If PostgreSQL may have committed, or a reservation committed but lost its
Git owner before attestation, control quarantines the exact preparation and lease
for verified recovery. A cancellation or deadline violation invalidates registration
even if its database thread is still running. A registration that already committed
can be recovered using trusted stop evidence and cannot start monitoring on an
unconfirmed result.

Lifecycle and scheduler startup verify the active transaction and bound scope.
The scheduler also checks the prepared worktree's Git repository and uses the
registration port installed by the lifecycle. It releases the lock on the event
loop after that port returns from durable registration. Unknown outcomes retain
the selected issue and full time hold for existing stop/recovery. The guard covers
the local authoritative ref and standard Git writers.

Aggregate time is read from the exact current trusted approved manifest. Missing,
expired, revoked, changed or unverifiable authority defers execution. Reservation
charges the attempt's full authorized duration once, including DEV, REV and
corrections, before the external call. Holds are conservative and nonrefundable in
this implementation; they are not reported as measured usage or spend. A failed
or ambiguous call cannot reset them. A smaller requested attempt budget may be used
within the task envelope. Actual usage settlement/refunds are not implemented.

## Explicitly approved integration-base extension

On 12 December Georgi authorized extending existing gates for proven batch-head
advances. The immutable ApprovedManifest.base_sha remains the anchor and its hash
is unchanged. DispatchBaseProof binds the exact batch/revision/hash, selected issue,
sole branch, anchor, current head and ordered existing integration operation IDs.
Only trusted database reads establish the proof. A typed object or UUID supplied
by an agent cannot establish authority.

The entire chain must consist of existing completed issue IntegrationRecords,
with matching policy pins, exact prior head/merge parent, identical reviewed/merge
trees, confirmed target containment and verified source cleanup. Current parent CI
must name the exact new head/base and all required jobs. Subsequent routing, packet
compilation, persisted lifecycle binding, authorization and handoff checks compose
the same proof; the Git worktree gate still requires the exact validated head.
Without a verified chain the original exact-base denial remains. Original calls
without the optional proof preserve historical pin/packet serialization.

Completion requires the existing trusted integration receipt, fresh exact parent
CI and the current Git target at the receipt's merge SHA. The local adapter uses
a verify-only Git reference transaction to hold Git's writer lock through the
PostgreSQL commit. Missing, changed or unverifiable refs reject before the head,
completed tasks or journal can advance. The guard applies to the actual local
integration ref and standard Git writers. A transport for a remote authoritative
ref would need equivalent serialization at that ref.

The batch commit leaves durable `sync_pending`. Synchronization takes a fresh
guard at the committed head and uses the existing LinearSyncAdapter for evidence
reconciliation and readback. A failed or interrupted sync retains the marker,
blocks next selection and can be retried against the exact ref. A later ref change
does not undo a previously verified commit. It blocks publication until the
trusted target is restored and verified. A crash with an ambiguous database
commit requires rereading the durable state and actual ref before retrying.

Approved revisions cannot silently reinterpret an existing run. A changed revision
defers that run without resetting budget/history; explicit control reconciliation
is required. LLM-70 owns final PR delivery and recovery. LLM-94 owns final
integration and reporting. Actual activation, funding and pilot execution
remain separately authorized.

Migration0066_supervisor_batches follows0065_parent_integration, adding the batch
projection, append-only transition journal and append-only attempt reservations.
History cannot be deleted/truncated; identity, versions and time holds cannot
regress. Downgrade refuses persisted batch history. Startup never migrates.

Adversarial regressions exercise concurrent selection, unapproved task injection,
dependency order, duplicate intent after restart, revoked authority, exhausted
aggregate holds, durable deferred checkpoints, malformed/stale CI, wrong merge
parents and the positive anchor→verified-head→next-task path. Historical manifest,
packet, lifecycle, singleton/quota/funding and route regressions remain required.
Real PostgreSQL correction regressions separately authorize two batches with the
same issue and anchor, reject a foreign preparation through both direct reservation
and coordinator dispatch, compare all affected durable rows before/after rejection,
and then accept the unchanged preparation for its own batch. Stale revision/hash,
policy pins and a genuinely superseded current approval are also rejected.

## Advancing past verified execution logs

Batch completion compares the current Linear grant with the exact approved
manifest reference, issue identity, content rule and digest, both before
reconciliation and before acknowledgment. A historical approval still requires
its exact full-content digest. A grant-only change cannot satisfy refresh.
With `requirements-v1`, the synchronizer can verify the exact registered log
and hash the original requirements. Both paths check the Done projection against
the durable integration receipt's exact head, base and merge.

The coordinator checks the completed issue's identity, project, topology and
approved dependencies before the Linear write, again before acknowledgment,
and before relying on its completion for later work. Dependencies must still
be ready. It acknowledges the update once with the exact local Git ref held.
A restart can retry readback while preserving existing writes and time holds.

Before enqueue, attempt preparation and fenced reservation, the coordinator
checks the selected issue's approved scope, requirements and live dependency
readiness. Existing work can be In Progress or In Review with the configured
state type. Any managed log must have a verified persisted checkpoint and
current grant. Fresh intake still accepts only Backlog or Todo.

An explicitly composed worker reconnect verifier checks the same current
batch and approved requirements. It accepts completed issues only with the
durable integration, acknowledgment and current exact Linear readback.
Fresh planning remains strict. The control response remains metadata-only,
and the existing worker, transport and funding gates still apply.

## Monitoring and failed-task isolation

Consumers can read bounded, ordered batch events after a persisted version.
The event read does not trigger work. An exact stop event is handled through
the lifecycle and the existing lease
verifier. The batch records a terminal failure only after the stopped attempt
and its current approved lifecycle agree. The batch event atomically records
the failed task and clears its selection while retaining the pending sync,
the verified stop, and all prior time holds. A pending stop retains the execution
slot. A pending or inconsistent Linear readback blocks further selection.

A failure settlement reads the selected task's authorized claims in fence
order. It binds the exact job, lease, preparation and any existing reservation.
A verified stopped preparation can settle before time is reserved. A stopped
claim without a durable preparation defers the selection with the exact claim
and stop IDs for explicit control reconciliation. Neither recovery creates a
reservation or grants another attempt.

Registered attempts also require the lifecycle reconciliation and trusted
receipt when applicable. Frozen or expired leases can lack a report even
when the lifecycle already accepted a terminal failure receipt. A registered
startup interruption has its own durable transition. Record preparations and
runner starts separately in evidence.

A failed task stays out of the verified merge history and cannot satisfy an
approved dependency. Once the scoped execution log is verified and acknowledged,
the existing selection rules can admit eligible independent work. Replaying
the stop or recovering after an ambiguous acknowledgment reads existing evidence
and avoids a duplicate log, hold or task start. Fresh Git, CI, user requirements,
authority, quota, funding and deadline checks still govern each new start.

New restricted SUP approvals bind a shared two-attempt ceiling across DEV and
REV, including requeued jobs. An explicitly tighter correction or role limit
still applies. Previously approved hashes keep their original interpretation.
New jobs must match the selected lifecycle's next eligible role. Authorization
checks the role again before charging a new claim, including prequeued jobs.
An exact enqueue replay and rechecks of an already authorized attempt retain
their existing semantics.

The admission checks also inspect authorized claims for the selected issue and
approval revision under the execution and authority locks. A stopped unbound
claim or unresolved preparation blocks new authorization before the batch
recovery event arrives. A prequeued job carries no authorization. Normal
registered completion or a verified quota-only preparation stop can leave an
eligible successor under the original limits.

A positive receipt that lost live reporting can be isolated after an exact
interrupted stop. The batch binds that disposition to the same receipt event,
lease and stop ID. A contradictory committed stop defers the selected task
with its stop identity and retains all holds.
A denied start retains its preparation and reservation until exact stop
reconciliation. A verified quota-only pause can retain eligible lifecycle
progress. A new start still requires fresh post-reset telemetry through the
existing scheduler gate and uses the original allowance.

`BatchCoordinator.recover_preparation` handles a verified startup stop and
isolates a nonretryable task. `recover_failure` can finish settlement and sync
after a restart. When the allowance is exhausted, a quota reset cannot reopen
the task. `check_task_ci` also settles the task when green candidate CI leaves
no authorized independent review attempt. The DEV receipt and unreviewed
candidate remain available for inspection. Only a genuinely reviewed candidate
can enter integration.

Migration 0068 retains the unique active preparation guard and permits
multiple historical preparations at a lifecycle version only after trusted
control verifies an unstarted, resolved quota pause. Older preparation
history stays immutable.

An active selection with stale intake or a moved target can be explicitly
deferred without modifying any Git history or releasing a reservation.
Revocation between branch intent and creation keeps the scoped branch and the
original pending preparation. This work preserves existing partial READY and
final integration behavior.

## Final batch PR request

LLM-95 adds a pre-PR operation to the existing batch journal. In this schema
the approved batch ID identifies exactly one run. The same journal row owns
the request and confirmation. The creation receipt supplies the first PR number
and route revision.

`PostgresBatchStore.reserve_final_pr(batch_id, expected_version)` takes the
execution-slot lock, the batch's control advisory lock, the current approval
locks and the batch row lock in that order. It reads the pinned policy and plan
under current authority. The final gate requires the exact approved order even
when independent work was eligible earlier. The whole receipt chain must
advance from the anchor with matching operation identities and verified cleanup
and CI. The journal must be continuous from the initial snapshot and contain
an exact synchronization acknowledgment after each completion. An incomplete
legacy journal blocks reservation. Outstanding jobs, preparations, unresolved
claims and failed tasks also block reservation. Intermediate selection and
recovery continue while the run is in progress.

The PostgreSQL job guard takes the same per-batch control lock before allowing
new outstanding work, including direct queue inserts and requeues. A writer
that commits first is visible to final verification. A final request that
commits first prevents later outstanding work while exact enqueue replay and
unrelated batches remain available. Preparation and execution already share
the execution-slot lock used by final verification.

The internal `BatchPRRecords` port supplies current, authenticated local records
inside the same transaction. The port must serialize changes to those records
through reservation commit. Evidence binds the current approval, policy, ordered
task and receipt digests, exact batch head and develop base, full diff, owned ref
and its generation when available. It includes a whole-diff regression and
review scoped to that evidence, authenticated principals and sessions, artifact
identities and hashes, validity windows and a scoped permission to open. Control
must authenticate the contributor identities and the execution that produced
each result. The store checks independence against every contributor and rejects
expired, mismatched and pre-completion results. PostgreSQL time is sampled again
after both journal writes and before commit. Expiry rolls back both records.
A missing, revoked or superseded record must yield no evidence. LLM-95 supplies
the local read interface.
LLM-70 supplies proof validation and conditional transport.

The version-checked write commits the immutable request and its exact journal
event together. It binds the fixed repository, full refs, ownership reference,
stable operation ID and journal version in a canonical SHA-256 digest. The
request represents unknown source generation with an explicit JSON null.
PostgreSQL and the typed reader require the same representation and derive the
operation ID using UUIDv5 with the batch ID as the namespace and
`orchestrator:final-batch-pr` as the name.
Only the caller that receives acknowledgment of the first write gets a
process-local `BatchPRSendDecision`. Calling `take()` consumes it. PostgreSQL
locks have been released by that point. A stale call, replay, restart or
uncertain acknowledgment is inspection-only. Use `lookup_final_pr(batch_id)`
to read the committed request and confirmation. After uncertainty, use lookup
exclusively, including when it returns empty.

LLM-70 can call `confirm_final_pr(batch_id, proof_id)` after its trusted verifier
has bound authenticated creation proof and the numbered PR to the operation,
request digest and actual route revision, and rechecked current eligibility.
The port supplies the verified record. The journal stores it separately from
the request digest. Confirmation rechecks current approval after its writes.
An identical proof is idempotent and a contradiction fails. Delivery, remote
recovery and merging require their separate authorized boundaries.

Migration `0095_batch_pr_request` follows `0068_verified_quota_retry`. It keeps
existing approvals, projections and events byte-for-byte, and guards new
writes with ordered history, type-preserving projection and event agreement,
validated nested evidence and digests, immutable PR requests and one-way
confirmation. Every new projection version requires its exact event in the
same transaction. The downgrade is safe while the journal contains no final
PR history and refuses while that evidence exists.
