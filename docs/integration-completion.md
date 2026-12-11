# Flat integration and verified cleanup

LLM-64 adds an internal coordinator, not a live GitHub client or autonomous pilot.
`IntegrationPlan` binds a policy/manifest pin, settled lifecycle version, issue,
source, target, reviewed head/base, PR and route generation. A fresh trusted
`IntegrationAuthority` action permit is mandatory; the plan and an agent-supplied
provenance string never authorize a mutation. DEV cannot approve integration.

Supported routes are flat issue → approved batch/develop, batch → develop after
all manifest issue operations are Done, and explicitly authorized supervised
child → parent. Existing packet compilation rejects autonomous nested/elevated
and Max/Ultra tasks before runner preparation; integration repeats the gate.
No task is flattened. Main is excluded; permanent branches cannot be sources.

PostgreSQL reserves active sources and targets with unique indexes. The journal
uses version CAS and immutable event history, locking the execution slot before
authorization and operation records. Merge intent commits before an external
write. Settled, exact DEV/REV attempts and private handoff digests are rechecked;
fresh successful push and PR checks must match both commits and the current
route generation. A retarget after review requires another independent review.

The typed GitHub transport belongs to LLM-15. Correction B supplies the
[orchestration binding](orchestration-github.md) without another cleanup owner.
It must authenticate observations and
serialize exact head, base, route, authority, branch generation and dependency
preconditions at conditional merge/delete boundaries. A native head-only merge
or unconditional branch deletion is insufficient. Unsupported transports must
report no atomic capability and execution fails closed. Deterministic fixtures
exercise these boundaries without network mutations. LLM-15 must also publish
and read back status/Agent phase while preserving Phase 2 and unrelated labels.

A lost merge response never causes blind resubmission. Recovery reconciles the
actual PR, squash parent, identical reviewed/merged trees and target containment.
Merge and cleanup are separate durable facts. Cleanup uses a separately current
trusted permission and historical immutable receipts, so authority loss cannot
prevent recording facts or preserving/reconciling completed work. Historical
receipts grant no execution or new merge permission.

Local cleanup uses the existing private worktree registry and exclusive control
lock. Only exact stopped owned DEV worktrees can be removed; primary, foreign,
dirty, ignored-file, changed-head and changed-tracking work are preserved. An
unowned batch source may be deleted only when it has no checked-out worktree.
Branch/tracking deletion compares exact expected SHAs. The target must already
contain the verified merge object locally: fetching and safely preparing an
active primary target belong to its owner/LLM-15. No reset, stash or clean occurs.
All cooperating worktree owners must use the private control lock; external
manual Git mutation must be quiesced by the trusted local owner before cleanup.

Cleanup failure leaves In Progress + Idle with the merge retained; only a
specific trusted founder-decision blocker uses For approval. Active cleanup uses
Clean-up. Done and no Agent phase require freshly verified remote, local and
tracking absence plus target preservation. Replaying a completed operation is
historical inspection and cannot delete a recreated branch. An unresolved merge
intent blocks its source/target until trusted reconciliation, not a second merge.

Migration 0064 follows 0062, with explicit operator upgrade, schema parity and
immutable history checks. No application startup migration is introduced. Future
LLM-15 integration must bridge DTOs and reconcile independent migration heads;
the concurrent development worktree remains untouched. Correction B joins both
accepted heads through new no-op revision0065_parent_integration; no accepted
migration is rewritten.

REV1 correction adds durable cleanup execution ownership: a unique owner and
monotonically increasing fence, without expiry-based takeover. Concurrent `run`
returns active ownership as history; it cannot advance cleanup. Every remote
source deletion and each local worktree, branch and tracking-ref deletion must
enter the supplied context guard. It locks the execution slot and exact operation,
checks owner/fence/version and historical stopped attempts, then holds those
locks through the destructive call. The typed GitHub adapter must enter this
context at its conditional mutation boundary; calling it without entering is
insufficient. Existing atomic route/authority/generation requirements still apply.

Interrupted or ambiguous cleanup retains its owner and confirmed merge. Explicit
recovery first quarantines that exact owner, fencing further callbacks, then uses
a trusted StopVerifier-style port to authenticate exact operation/owner/fence/
quarantine-version and termination of old remote/local destructive execution,
including outstanding requests. A disconnected database session or an idle snapshot
is insufficient stop evidence. After verified reconciliation a fresh owner receives
a strictly higher fence; original merge and generation facts remain immutable.
A stale coordinator's exception handler can only CAS its own record and cannot
write or publish over a newer owner. Migration0064_fence follows0064 and protects
ownership progression/history; legacy active cleanup without identity fails closed.


Correction B binds the existing GitHub facade to the coordinator via
`orchestration_port(identity, plan, transport)`. The transport must be the same
scoped object and implement the additional serialized generation/guard methods;
legacy DTOs or native head-only writes cannot substitute for them. The coordinator
continues to own all durable merge intent, cleanup owner/fence and stop recovery.
The real `GitSourceCleanup` remains the local port, including each separate
worktree/ref mutation guard. Existing Linear/status synchronization remains a
mandatory trusted port; the binding retains LLM-15 workflow preflight and never
creates grants or marks missing cleanup as Done.
