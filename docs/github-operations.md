# GitHub PR operations and cleanup evidence — LLM-57

Current LLM-15 integration note: `0015_scheduler_integrations` now joins the unchanged
scheduler 0009 and audit 0059/0055 histories. Earlier child-scope notes below describe
the pre-integration boundary. Integrated regression and independent parent review
remain required; live execution and deployment stay disabled.

`GitHubOperationsAdapter` is an explicitly invoked library, with no live write
transport, worker, deployment, paid provider or credential acquisition. It supports
only Linear Orchestrator project `3d39f6ee-a82d-45c8-bbab-541b3bbc93b6` and GitHub
`slavch3g/Orchestrator`. It does not expose a generic push/update-ref/release API.

## Authority, credentials and evidence

`CurrentGitHubAuthority` reads current authenticated issue/operation-specific
permission, exact manifest reference, head/base/route, actor role, allowed actions,
bounded cleanup attempt and a window no longer than 1800 seconds. Missing/revoked,
expired, wrong-project/repository/identity or stale-content authority denies.
`content_authorization_current` must be verified by trusted control against the
explicitly approved content snapshot; a model/label/provenance string cannot set
it. DEV cannot invoke squash integration; REV/control still needs all gates.

Credential values stay inside the injected transport. `CredentialScope` reports
the verified subject, repository-only scope, action permissions, freshness and
expiry. It must come from trusted credential verification, not an agent claim;
unknown/unscoped credentials fail. No token is stored in the models or reports.
Observations must be timezone aware, nonfuture and at most 60 seconds old.

PR observations bind repository AND head repository, PR number, source/target,
candidate/base, and an opaque verified route revision. The provider must derive
that revision from routing history/control audit, not infer it from unchanged
commit SHAs. A base edit invalidates all prior review/CI even if SHAs match.
Independent REV comes from authenticated current control records, never free-text
PR comments. Its passed DEV/REV attempt IDs must differ, bind exact head/base and
match authoritative issue history. Pending founder decisions block integration.

Both push and PR CI must bind the current route/head/base and complete after the
latest route change. Every required `quality`, `tests (3.12.16)` and `tests (3.15)`
job must complete successfully; duplicates, missing jobs, additional failed jobs,
skipped/pending/neutral results or a missing PR route guard deny. The CI provider
must verify actual run/event/base context; assigning a current route token to an
old run is not valid evidence. Observations are fresh reads, not permission caches.

## Routes and operations

Flat autonomous intake accepts only ordinary low-risk work targeting an explicitly
approved develop/batch route. Nested/exceptional/higher-risk autonomous routes
fail; a nested task cannot be flattened. Supervised child routes require explicit
parent identity/branch/upstream, while final parent/batch routes additionally
require all children, full regression and independent final review. These facts
must refer to the current exact candidate/base, not inherited parent authority.
Main writes and release routes are unsupported in this restricted adapter;
permanent main/develop can never be cleanup sources. Manual founder release
workflow remains separate. Only explicitly named source branches can be changed.

`open_pr` first checks approved source/validated-parent refs, reconciles existing
scoped PRs, and verifies creation readback. A retry finds the existing PR instead
of opening a duplicate; ambiguous, closed or merged sources require reconciliation.
The upstream worktree/control service must supply validated branch provenance.

`squash` rechecks current permission and target base, then uses
`squash_if_current`. That trusted serialized mutation boundary MUST revalidate
authority, refs/base, route revision, CI and independent REV at mutation. Native
GitHub's head-SHA merge parameter alone does not provide an atomic base/route
guard. Without the required coordination/fencing, leave writes disabled; a plain
read then unconditional merge is not a conforming implementation. No direct
integration push or auto-merge is used. Hosted control wiring remains LLM-59 scope.

After merge, independent readback and `SquashEvidence` must verify original
reviewed head/tree, exact pre-merge base as the squash parent, equal source/merge
trees, merge SHA, PR/source/target and target containment. For merged PRs the
read provider must normalize base SHA from actual merge-parent provenance, not
the mutable live target ref in PR metadata. Ancestry alone is insufficient.
A crash after merge is recovered by reading the already-merged PR and verifying
its receipt; the adapter never blindly submits a second merge.

## Separate remote and local cleanup

Cleanup is a separate explicitly authorized call. It verifies the merged receipt,
live source dependencies and exact source SHA, and preflights local work before
any deletion. Dirty work, local-only commits, another active worktree, unknown
repository/path, live dependencies, changed source content or an unsafe target
preserve the branches. Local origin/repository identity must be verified by the
workflow port; it cannot redirect a scoped request into another project.

Remote deletion targets only the exact merged source and is followed by an
independent absence read. Only after verified remote absence may the local port
switch the clean approved worktree to its safe target, delete the exact merged
source and prune only its tracking ref. It must recheck scope/content/dirty state,
dependencies and its exclusive worktree fence at mutation, preserving all other
branches/worktrees/edits. Readback separately verifies source/tracking absence and
target preservation. Lost acknowledgements are reconciled by reads. No force
delete is justified without exact PR/head/squash content proof.

A remote success plus local failure remains incomplete; the local source stays
intact and an explicit checkpoint is returned. Failed terminal cleanup attempts
are immutable; another attempt needs a fresh authorized ID/correction allowance.
Repeated completed cleanup verifies absence without duplicate deletions/records.
Reappeared or advanced source work is preserved and requires a fresh decision.

## Persisted workflow and manifest refresh

`SyncGitHubWorkflow` bridges verified facts to a trusted durable
`WorkflowRecordsWriter` CAS, then the existing `LinearSyncAdapter`. Preflight
requires confirmed PostgreSQL synchronization, current complete source history,
exact registered DEV/REV evidence and the approved full title/description digest.
The mirror cannot replace the persisted checkpoint, and a pending/missing/stale
checkpoint or unapproved body prevents new GitHub actions.

Observed merge records name the exact passed DEV/REV IDs and merge/head/base.
Cleanup starts In Progress + Clean-up, failures become Idle with separate remote
and local evidence, and Done clears phase only after both absences and a named
successful cleanup record. Failed attempts, immutable estimates, unrelated labels
and content remain preserved. Cleanup timing/model remains unknown when workflow
ports provide no authoritative runner measurement; no duration is invented.

Publishing evidence can change the full acceptance digest. Results expose
`manifest_refresh_required`; cleanup pauses before deletion when merge/start
publication requires an explicit approved refresh. A fresh approved revision/hash
and matching digest are needed before continuation; no automatic refresh, new
scope, paid fallback or queue entry follows. The workflow never issues grants.
The writer must persist facts idempotently and authenticate scope; event strings
or the rendered log are not authentication. Crash-after-GitHub/before-workflow
publication is reconciled from the exact existing PR receipt, not re-merged.

## Integration and validation

Branch `llm-57-github-operations` starts from validated parent
`265ceb280b1899cec47ae8e9ae3ed2bc4a484261` after verified LLM-55 squash content,
REV 2, parent CI and local/remote cleanup. PR target is exclusively
`llm-15-integrations`; later issues and parent PR remain unauthorized.
Route changes add only this child and retain all quality/base-edit gates.

Tests mock GitHub/credential/local workflow ports; no live write integration is
activated. Full validation uses this worktree's `.venv` and Compose project
`orchestrator-llm57`, loopback port 55457, tmpfs `orchestrator_test`, with no shared
volumes. Existing real PostgreSQL checkpoint/migration/guard tests remain required.
No new migration is introduced here. The mandatory future reconciliation of
`0055_sync_checkpoints` with the scheduler chain remains; preserve both schemas,
full round-trip/parity and independent integrated parent review before develop.
Shared overlaps: route script/tests, AGENTS, README and architecture, plus existing
migration reconciliation files. The left worktree and Fiezy remain untouched.


### Explicit workflow recovery and final cleanup verification

A workflow CAS is authoritative even when Linear projection publication fails.
A separate, current `recover` GitHub grant and `allow_recovery` synchronization
permission authorize `recover_workflow` to replay only already-recorded exact
head/base/merge facts. Recovery performs read-only GitHub/local inspection and
never merges or deletes branches, creates an execution grant, or refreshes an
acceptance digest. Existing pending checkpoint generations remain fenced;
advancing a pending intent requires immutable-history validation and retains its
last confirmed mirror anchor. Deleted/corrupted managed history still fails.
The resulting full description digest must be explicitly approved in a new
manifest before further execution or cleanup operations.

Cleanup success requires fresh final PR/squash, remote/local absence, target
safety, dependency and exact-operation authority readback. A rejected or failed
readback clears current verification, while partial observed absence remains
separate audit evidence. The workflow bridge independently checks final evidence
scope/freshness and current operation authority before recording success. Its
trusted records writer must serialize authority validation with the CAS for new
operations/success; closing an already-authorized failed attempt records audit
facts without granting a new action. Historical passed attempts remain immutable
when current cleanup verification is invalidated. Recovery of a pending Done
projection requires fresh final verification; unsafe state publishes a blocked
projection while preserving historical outcomes.

The mandatory `0055_sync_checkpoints` reconciliation with the scheduler migration
chain remains a future parent integration gate. No scheduler integration or live
synchronization activation is included.
