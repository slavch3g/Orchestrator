# Linear phase, evidence and effort synchronization — LLM-55

Current LLM-15 integration note: `0015_scheduler_integrations` now joins the unchanged
scheduler 0009 and audit 0059/0055 histories. Earlier child-scope notes below describe
the pre-integration boundary. Integrated regression and independent parent review
remain required; live execution and deployment stay disabled.

`LinearSyncAdapter.reconcile(identity, manifest_reference)` projects current
trusted-control records into a single scoped Linear issue. It does not dispatch,
approve, merge, delete branches, create issues, or run a worker. It imports no
unmerged scheduler/authorization implementation. A dedicated PostgreSQL audit
table persists trusted synchronization intents and confirmations.
Only Orchestrator project `3d39f6ee-a82d-45c8-bbab-541b3bbc93b6`, repository
`slavch3g/Orchestrator`, and General team are supported.

## Authority and mutation boundary

`CurrentSyncRecords` must read through to the authoritative control store on each
call and supply complete current records plus a separate explicit, unexpired
issue-specific synchronization write grant. Missing/revoked permission, wrong
issue identity/project/repository, stale manifest reference or time window denies
before writes. A provenance string, issue label, agent result or rendered table
cannot supply authority. Runtime runner metadata is authoritative for timing;
agent-reported durations must not be relabeled as runner observations.

`LinearSyncClient` supplies the live issue and current complete General
single-select Agent phase catalog. The adapter rereads source/catalog before
mutation, applies one status/label/description patch, and reads back persistence.
Only current phase IDs and explicitly identified retired phase IDs are removed;
roadmap/unrelated IDs and all unowned issue fields remain untouched. Malformed or
incomplete catalogs fail closed, without name-based fallback or creating labels.

The injected `apply_if_unchanged` implementation MUST be a trusted authenticated
serialized/conditional control boundary. At mutation it revalidates the grant,
exact issue/version/title/content/status/labels, persisted checkpoint generation,
and current projection revision/digest. It must reject concurrent changes. Its operation ID is
deterministic over expected state, current grant, projection and desired patch.
This is not a claim that native Linear offers atomic compare-and-swap. A plain
read followed by an unconditional GraphQL write does not satisfy this interface.
If the boundary cannot enforce these checks, leave synchronization disabled.
Hosted authentication, durable control/outbox wiring and GitHub verification are
separate implementation scopes (LLM-59/57 and authoritative runner integration).
No live synchronization transport is activated by this library; tests use mocks.

## Status and single-select phase

| Authoritative stage | Linear status | Agent phase |
| --- | --- | --- |
| Untouched backlog | Backlog | None |
| Active DEV | In Progress | Investigating / Implementing / Debugging / Verifying |
| Paused/incomplete | In Progress | Idle |
| Passed DEV + applicable exact-head checks | In Review | Succeeded |
| Independent REV active | In Review | Reviewing |
| REV changes required / failed / interrupted | In Progress | Idle |
| Passed independent exact-head REV | In Review | Succeeded |
| Specific unresolved founder decision | In Review | For approval |
| Verified merge; cleanup pending/blocked | In Progress | Idle |
| Verified merge; active cleanup | In Progress | Clean-up |
| Verified merge; specific cleanup decision | In Progress | For approval |
| Verified reviewed authorized merge AND local/remote cleanup logged | Done | None |

Every transition replaces all prior phase labels in the same patch. Historical
success remains in attempt records, never simultaneous phase labels. DEV handoff
cannot self-approve REV or Done. Current role/attempt and exact candidate/base are
required for passed handoffs; missing/incomplete work cannot pass. Integration
proof is supplied only by trusted verification, not agent booleans. Its acceptance
flag must include all applicable child/parent acceptance (including full parent
regression/review where applicable); this adapter does not perform those gates.

Done requires acceptance, exact-head CI, independent REV, authorized verified
merge, both verified cleanup outcomes, and a distinct successful cleanup record
named by the proof. Named successful DEV and independent REV attempts must match
the exact integrated candidate/base; any recorded merge SHA must agree as well.
Cleanup must match that head/base AND exact merge SHA, with a DEV/REV cleanup
role. Missing, unsuccessful, unrelated or stale records cannot be replaced by
proof flags. These role checks precede every merged stage, including cleanup.
A successful child does not complete its parent. Premature
Done is corrected to In Progress while cleanup remains. Unknown cleanup timing
may remain unknown; cleanup success is still an explicit recorded outcome.
For approval requires a named decision ID and explanation. Leaving a recorded
pending decision requires that exact ID in append-only explicit resolution
history; a later status, silence or missing field cannot resolve it.

## History, estimates and measurement

The bounded `IssueProjection` is a full current snapshot, not an event fragment:
up to 100 attempt records and 20 estimate revisions for this restricted pilot.
Stable attempt IDs/revisions deduplicate identical replay. Out-of-order records
are canonicalized by ID/revision; conflicting duplicates deny. Terminal outcomes,
known provider/model/reasoning/UTC/scope, completed duration and prior evidence
cannot be overwritten or erased. Partial elapsed measurements may grow into a
complete measurement; unknown or partial totals never become inferred zero.
Crashes/timeouts need explicit authoritative updates, not invented completion.

Failed-task settlement checks every reserved stopped attempt in the approved
batch before writing the log or acknowledging it after readback. The matching
rows must have the recorded role, round, base and outcome. A preparation
that did not register a lifecycle session uses the `preparation` operation.
An authenticated REV changes-required verdict remains `changes_required`
when the stopped lease is recorded as `failed`. Relevant rows cannot claim
a merge. A supplied candidate SHA must match that attempt's accepted DEV
receipt or pinned REV target. Unrelated authoritative history is preserved.

Immutable estimate revision 1 is the original baseline. Revisions append with
date, assumptions, per-role initial/correction estimates and planned
model/reasoning; edits or removal of any prior revision deny. Unknown original
estimates stay unknown even when a later forecast is known. Actual runtime model
is separate from planned model. Role totals sum measured seconds before display
rounding; failed/correction attempts stay included. A separate cleanup operation
is included once and shown separately. The source must exclude shared batch
SUP/REV effort from issue-specific records.

Complete totals require explicit `history_complete=True` AND complete measured
records. Legacy/missing history keeps the total unknown and displays only a
known lower-bound subtotal. DEV, REV and issue rollups retain unknown values;
signed variance compares actual with the original initial plan, original plan
including correction allowance, and latest per-role initial forecast. Percentage
is calculated only for a positive plan. CI, idle/queue and issue-calendar elapsed
remain separate authoritative fields, never added to effort or inferred from
Linear status, Git dates or chat timestamps. CI fields must already account for
overlap; this adapter does not sum overlapping runs.

## Reconciliation and content preservation

One versioned managed section contains the rendered log, rollups, immutable
estimates and canonical serialized projection. Everything outside its delimiters
is preserved byte-for-byte, including legacy/manual execution tables and other
agents' content. Missing old authoritative attempts/estimates or stale source
versions fail rather than deleting history. An externally edited, ambiguous,
malformed or oversized managed section is preserved and reported as a conflict.
The serialized section is an untrusted mirror, never the trusted history anchor.
The source must include historical unknown attempts or leave completeness false;
manual history is not parsed into invented measurements.

A crash after the remote write is recovered by rereading the issue: an identical
projection is a no-op, without duplicate rows, duration or write operations.
Concurrent edits, authority/projection/catalog drift and failed readback return a
conflict; callers reread/reconcile instead of blindly retrying stale patches.
Markdown cells/managed markers are escaped, and no credentials/transcripts belong
in evidence. All evidence inputs are bounded; rendered descriptions cap at 100k.

## Trusted persisted synchronization checkpoints

`PostgresSyncCheckpointStore` is an internal control operation, never an agent
tool, approval store or source of write authority. It uses
`audit.linear_sync_checkpoints` via explicit migration `0055_sync_checkpoints`
after `0001`; there is no startup migration or live synchronization activation.
Issue UUID/identifier/project bind each row. Row locks and generation/state
comparison serialize preparation/confirmation; SQL RETURNING verifies mutations.
DELETE/TRUNCATE are rejected, and downgrade refuses nonempty checkpoint history.

Before a remote write, the adapter durably records the canonical projection and
previously confirmed projection. Every reconciliation validates immutable history
against that trusted high-water record BEFORE inspecting remote markers. Only
absence of a trusted record AND all managed markers permits first initialization.
Existing/unregistered managed text or orphan STATE cannot be silently adopted.
Once confirmed, deletion, stripped delimiters or modified mirror content fail
closed; they cannot create a fresh baseline. Storage failures have no volatile
or remote-content fallback. Existing mirrors without trusted checkpoints require
explicitly verified operator adoption, never automatic import/reset.

An unconfirmed first intent may retry only against its exact original unmanaged
description; an update intent may retry against its last confirmed mirror. If a
remote write committed before a crash, its exact pending mirror confirms that
intent on restart and becomes an idempotent no-op. Readback precedes confirmation.
Source advancement before an unwritten pending intent is recovered fails closed
rather than replacing it. Outside edits remain preserved; pending initialization
content conflicts require trusted operator reconciliation. The mutation boundary
must also validate the current persisted checkpoint generation.

## LLM-54 acceptance digest contract

Synchronization never rewrites an approved manifest, hash, digest or scope.
For legacy approvals, it reports the observed full-content digest and
`manifest_refresh_required` until the founder explicitly approves a refreshed
manifest and matching digest. A grant permits only scoped metadata and cannot
permit intake or continuation. A grant refresh alone leaves the managed
projection intact. See the versioned requirements rule below for new SUP
approvals.

## Validation and integration

LLM-55 branches from validated parent `llm-15-integrations` at
`f4cf9a36ce680a016211064f0773ec79f415753f`, after LLM-54 squash/content/CI and
remote/local cleanup verification. Its PR targets that parent exclusively; no
parent PR or later child is authorized. The route guard adds only this child and
retains all existing tests/gates. Later integration may overlap the scheduler
parent's `.github/scripts/validate-pr-route.sh` and `tests/unit/test_pr_routes.py`;
preserve both route allowlists and negative tests.

Full validation uses this worktree's own `.venv` and Compose project
`orchestrator-llm55`, loopback port 55455, tmpfs `orchestrator_test`, with no shared
volumes. The left worktree's branches/environment/database and Fiezy are untouched.
Real PostgreSQL checks include checkpoint restart/CAS/history-deletion guards,
nonempty downgrade refusal and empty migration round-trip/parity. This independent
successor of `0001` must be reconciled with the scheduler parent's separate
migration chain during later authorized integration; preserve both schemas and
Alembic parity. Overlapping files also include `migrations/env.py` and
`tests/integration/test_migrations.py`. Diagnostics: `.local/llm-55/`.

## Versioned requirements for SUP approvals

New SUP proposals select `requirements-v1` explicitly. The approval binds
the exact title and description, including spacing and line breaks. The
approved draft and scheduler manifest also bind the task identities,
dependencies and their ordered requirements digests. The existing policy,
scope, acceptance criteria, budget, revision and expiry pins still apply.

Synchronization may append a managed execution log to the approved description.
The synchronizer recognizes the suffix only when its bytes match the
authoritative persisted projection. The checkpoint must belong to the issue,
and its generation is checked at the conditional write. The original separator
is removed with the exact suffix, so every outside byte still contributes to
the requirements digest. Forged, moved, removed, duplicated, stale and
unregistered logs fail closed. Fresh planning and fresh intake reject managed
markers. A write requires a current scoped grant, matching requirements,
and exact remote readback before confirmation. A lost write response is
recovered from the persisted intent and exact readback. A retry may send the
write again only if the remote issue is still at the original version. If the
version advanced and the intended log is absent, synchronization stops.

GitHub preflight still requires current synchronized history and the exact
independent review and candidate evidence. Publishing Done still requires
verified merge, remote and local cleanup, and a distinct cleanup record.
The result continues to report the full observed title and description digest.
Legacy approvals retain their original canonical hashes and require explicit
refresh when full content changes. Unknown rule versions are rejected.
