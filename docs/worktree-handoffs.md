# Isolated worktrees and trusted handoff provenance — LLM-58

The internal `WorktreeHandoffs` coordinator composes LLM-56 pinned packet checks,
current authorization, `GitWorktrees`, private local control records and the existing
runner ownership/result port. It has no provider start/resume, merge, dispatch or
deployment method. Both live funding paths and the LLM-22 pilot remain disabled.

## Worktree ownership and paths

Trusted control configures one exact Orchestrator repository, validated integration
branch/SHA, canonical worktree root and private record root. Roots must be absolute,
without symlinks/traversal, outside the repository and outside each other. Control
records require owner-only permissions and must be excluded from agent sandboxes.
They are internal control writes, not agent tools or authenticated by a provenance
string. A schema owner/local administrator remains trusted; this is not protection
against a compromised control process or the OS owner.

DEV paths/branches derive from exact issue, role and attempt UUID. Preparation
checks the repository origin, actual root, exact integration ref/base, clean source,
path occupancy and branch/registered-worktree collisions. It persists ownership
intent before creating a worktree at the exact base. REV checks out the trusted
candidate detached in its own worktree. Every inspection compares the persisted
ownership, canonical path, common Git directory, branch and head ancestry; completed
outputs require clean tracked/untracked source. Git calls clear ambient Git
overrides, disable hooks/fsmonitor/submodule recursion, reject external checkout
filters and disable external diff/textconv. No shell command from a report executes.

An interrupted/crashed preparation retains intent and partial work for inspection;
there is no blind retry, overwrite, reset, clean or deletion. `recover` inspects
ownership only. `discard_unused` is limited to empty, unbound, clean prepared work
at the original base, refuses ignored/dirty/candidate work and retains ownership
history. It is not merged-candidate cleanup. Integration/verified candidate source
cleanup remains LLM-64; no LLM-58 implementation branch cleanup is performed here.

Supervised nested work must use its named parent's configured branch; standalone
supervised work uses develop. Autonomous preparation must target its authorized
batch branch and obey LLM-56 flat/low-risk/non-exceptional checks. Nothing is
flattened, downgraded or routed to another project.

## Trusted sessions and report binding

`PacketContext` carries the original trusted policy, manifest, claim, attempt,
acceptance and packet. Preparation uses LLM-56 verification and current persisted
authorization. Later operations verify the original preparation artifact for
integrity and independently recheck fresh authority; the original short-lived
authorization observation is never reused as live permission. All operations retain
the original deadline/budget and local monotonic cutoff.

Preparation subtracts elapsed time since the original claim and pins a monotonic
cutoff before Git work starts. Request construction uses only the remaining
allowance and caches that exact request. Binding retains its identity and cutoff;
the runner also enforces that cutoff when delayed start consumes more time. Request
reconstruction, UTC rollback and restart cannot renew the allowance. A restarted
coordinator without the original clock anchor requires control reconciliation.

The caller obtains `execution_request` and separately invokes the existing runner
through authorized control. `bind_runner` accepts only an object that the trusted
adapter currently owns for that exact generated request and unchanged initial
checkout. Agent-supplied UUIDs or lookalike handles cannot register provenance.
Session records are immutable and append-only. Restart loads inspection metadata,
not an executable handle: automatic rebinding/reuse of an already bound attempt
rejects. New continuation needs the separately authorized control/lease workflow;
this component never starts it or renews its budget.

For REV the generated request is read-only and its `base_sha` identifies the actual
candidate checkout required by LLM-10. The packet/handoff retain the distinct
authorized integration base. Actual runner sandbox enforcement must use this exact
request; a different write-enabled request cannot bind. Git status/head checks
detect source changes but are not an OS sandbox. This internal adapter is not wired
into live Scheduler dispatch; LLM-61 must preserve candidate and integration-base
identities when composing the workflow, without weakening policy pins.

DEV reports contain exact issue/attempt/session, packet/policy/acceptance binding,
base/candidate, changed files, validation reports/evidence, checkpoint, outcome,
blockers/limitations and explicit unknown runtime measurements. Reports are
revalidated even when constructed/copied. The coordinator collects results from
the actual owned adapter, verifies attempt/request/model/deadline and current
authority, checks actual Git HEAD/changed files and records trusted provenance.
The runner's parsed `AgentPayload.handoff` must contain the full structured report.
Acceptance validates that collected object against the role schema and compares
every field with the submitted report. Missing/malformed output, digest-only claims,
substituted reports and fabricated PASS verdicts reject. A completed DEV or PASS
also requires the collected payload's completed status. Submissions are preserved
before collection, including rejected output and interruption/checkpoint evidence,
without a successful DEV/REV receipt.
Agent measurements cannot replace runner metadata. Reported command results remain
untrusted evidence claims, not independently verified CI or merge authority.

REV preparation/acceptance requires the stored completed DEV record, matching real
session/attempt/candidate/base/acceptance/policy and a different reviewer session.
The latest registered DEV session and current DEV candidate are checked before
review and again after result collection. Stale/substituted targets or a new DEV
candidate/session invalidate the handoff. Typed verdicts are PASS, CHANGES_REQUIRED
or INCOMPLETE with severity/location/requirement/reproduction/evidence/correction.
Missing validation, blockers, findings or an incomplete/overrun runner cannot pass.
Trusted record origin does not authenticate every claim inside a model's report.

Typed submissions are durably saved before waiting for result collection, so
cancellation retains report/checkpoint/evidence references. Submissions are not
successful DEV/REV records. Interruption observations can be saved on authority
loss without granting continuation, releasing a lease or claiming verified stop.
Actual checkpoint/evidence files remain in the owned worktree; unsafe references
are rejected. No raw provider transcripts or credentials are recorded.

## Boundaries and validation

These are worktree/report/provenance primitives, not the LLM-61 DEV–CI–REV state
machine. The immutable correction-round field (0..3, checked against the pinned
attempt) supports its future single combined correction limit; no separate role
loop or automatic correction counter/reset is introduced here. Current fencing,
trusted verified stop, account quota, funding, quality, deterministic CI and
exact-head/base integration gates remain mandatory external control boundaries.

Local records intentionally introduce no PostgreSQL migration, avoiding the active
right-hand LLM-15/59 schema lane. The concurrent lane is inspected read-only and
left untouched; eventual integration must reconcile the separately reviewed CI
route union with fresh checks/review. Only the LLM-58 -> LLM-13 child route is added;
previous LLM-56 and LLM-11 routes, main guards and CI events/checks remain intact.

Tests use actual disposable Git repositories/worktrees and synthetic owned-runner
ports with no start/resume/network calls. They cover ownership/path collisions,
dirty/foreign work, hooks/filters, provenance/candidate/session substitution,
read-only REV and incomplete findings, revocation/deadline races, cancellation,
checkpoint preservation, restart denial and restricted routing. Full regression
still runs real guarded PostgreSQL migration/parity tests.
