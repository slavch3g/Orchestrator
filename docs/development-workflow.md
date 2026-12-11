# Branch and review workflow

LLM-56's [pinned Playbook6 snapshot and task packets](policy-packets.md) reconcile
these procedures, including revision5 cleanup completion and revision6 file-first
diagnostics. Manifest and attempt pins include the reviewed content hash; mutable
issue text never changes mandatory safeguards or authority. Autonomous first-pilot
scope is flat low-risk Orchestrator-only; unsupported nested/exceptional work must
reject before dispatch. Supervised nested parent/child branching remains required.

Current LLM-13 route: `llm-58-worktrees` -> `llm-13-orchestration`, from validated
develop. CI adds only that authorized child route and preserves existing routes.
Later children are not authorized by this parent setup or CI allowance. LLM-11's
parent is now integrated at ea2754eb0296a6d8510f5616fc6342f3952e6f8c and cleaned up;
the LLM-43..49 route descriptions below are retained historical provenance.

LLM-56 is merged/cleaned up at parentdcf544ae. LLM-58's
[owned worktree and handoff primitives](worktree-handoffs.md) bind actual adapter
handles and trusted DEV records to exact review targets, preserving checkpoint
evidence on interruption. They do not authorize execution or implement the LLM-61
correction state machine. Control records stay outside agent worktrees; REV uses
the exact generated read-only runner request. Live funding/pilot remain disabled.

Repository: private `slavch3g/Orchestrator`, owner `slavch3g`, GitHub Free personal
plan verified through the authenticated account API on 9 December 2026.

The approved LLM-8 bootstrap was squash-merged into main at
`205af74bfdaca810c643bab5f7d03d27437ff2c5`. The founder created permanent `develop`
from that commit. Standalone supervised issue PRs target develop; authorized
agents may integrate them only after passing
CI on the exact candidate SHA, independent REV and scope/authorization checks.
No routine founder approval is required for each in-scope issue integration.

Engineering Playbook revision 6 (11 Dec 2026) supersedes direct-to-develop wording
for decomposed children: create a dedicated parent from validated authorized
upstream, branch each child from its latest validated head and target only that
parent. LLM-54 targets `llm-15-integrations`, based on validated develop. Do not
open the final parent PR until all children integrate and full parent regression
plus independent exact-head/base review pass. Child success authorizes no later
issue. Preserve the active parent after child integration/cleanup.

CI runs for all PRs, including opened/synchronize/reopened/edited activities, and
rejects mismatched routes. A PR base edit invalidates all prior review/CI even
with identical commit SHAs; require fresh checks and independent review. Routing
checks do not prove scope/merge authorization.

For authorized batches, create an isolated integration branch from develop and
review/check the complete batch PR before integrating into develop. A separate
develop-to-main release PR requires explicit founder approval of exact head/base.
Main stays stable/default; no direct/force pushes or autonomous release merges.
Deployment/activation always requires separate authorization. The running trusted
runtime must stay isolated from its candidate replacement.

## Nested integration — Engineering Playbook revision 2, 10 December 2026

The [founder-approved playbook](https://linear.app/ai-reference-library/document/orchestrator-engineering-playbook-living-policy-register-53c2ff74eded)
supersedes direct-to-develop instructions for decomposed children. Create and push
a dedicated parent branch at the latest validated authorized upstream head:
develop for supervised work, or the batch integration branch for autonomous work.
Each child branches from the latest validated parent head and opens its PR only
against that parent. Existing work must be preserved while correcting a PR target.

LLM-43 is merged into parent `llm-11-scheduler` at validated
`9407a54ca57dd706804f068a5ef89e344c896405`; LLM-44 is merged at
`dd37a97bf33a4b88fc3d7f2a19d3c6fe7956ef6d`. Current authorized route:
`llm-49-scheduler-integration` → `llm-11-scheduler`; LLM-43/44/45/46/47/48 are merged and cleaned up;
Further issues remain separate approvals. Child merge needs exact head/base CI,
independent REV and authorization checks. Record child head/base/merge provenance.
After merge clean only the child source; keep the active parent and permanent
main/develop. Child Done requires validated parent integration and verified source cleanup.

Only after all seven children, full integrated parent regression and independent
review of the complete parent diff may LLM-11 open its final PR to develop. Parent
Done requires that merge and verified cleanup of its exact source. In an autonomous batch the
parent targets its authorized batch branch; the final fully checked/reviewed batch
PR still targets develop. Main releases keep explicit founder head/base approval.

CI runs on every PR, including parent targets. The quality job rejects unexpected
targets and enforces the exact authorized LLM-43/44-to-parent routes. A new approved
parent/child route needs an explicit reviewed policy update. Locked installation,
Ruff, formatting, strict mypy, migration parity and both Python test jobs remain
mandatory. CI route checks do not substitute for independent REV or authorization.

CI explicitly handles PR activities opened, synchronize, reopened and edited.
The edited trigger reruns the route guard and every existing quality/test job
after a base edit; PR title/body edits also trigger the same checks. A PR base
change invalidates prior review and CI evidence even if head/base SHAs happen to
be identical. Verify the new authorized target and exact head/base, then obtain
fresh passing CI and independent REV before integration. Keep the existing source
work intact. Test mismatched routes with synthetic event fixtures; do not retarget
an active PR to an unauthorized branch for testing.

Playbook revision 6 (11 December 2026) keeps all nine procedure phases in General's
single-select group: Investigating, Implementing, Debugging, Verifying, Idle,
Succeeded, Reviewing, For approval, Clean-up. Use scoped IDs and replace the old phase;
never combine Succeeded with Reviewing or For approval. Completed DEV handoff uses
In Review + Succeeded; actual independent REV replaces it with Reviewing. Required
founder attention replaces any phase with For approval. After merge use In Progress
and Clean-up while actively cleaning, Idle while pending/blocked; set Done and
clear phase only after verified remote/local cleanup is recorded. Clear after cleanup;
preserve prior success in execution logs. Legacy shared labels are retired.

Write diagnostic output expected to exceed three lines to a named file; report
its location and concise status. Never include credentials/private transcripts.

Git identity is configured locally, never globally: Georgi Slavchev
<141998846+slavch3g@users.noreply.github.com>. The GitHub connector identity and the
Mac's osxkeychain-backed Git identity were independently verified as slavch3g.
The connector could not access the new repository (404), so bootstrap creation,
administration and transport use the verified local credential helper. Credentials
are neither stored in this repository nor embedded in its remote URL.

## Optional protection — founder decision 9 December 2026

Attempted main protection with required checks (`quality`, `tests (3.12.16)`,
`tests (3.15)`), strict/up-to-date checks, one approving review, stale-review
dismissal, admin enforcement, linear history, resolved conversations, and no
force-push/deletion. GitHub returned HTTP 403:

> Upgrade to GitHub Pro or make this repository public to enable this feature.

Listing repository rulesets also returned the same 403. No protection/ruleset was
created. GitHub documents private branch protection and rulesets as paid-plan
features: [protected branches](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-protected-branches/about-protected-branches),
[rulesets](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets).
Do not make the repository public or upgrade the plan without authorization.

Squash is the sole enabled merge method and auto-merge is disabled. Automatic source
deletion is disabled so a release PR cannot delete permanent develop. The merging
agent performs the verified cleanup below. These settings do **not** prevent an
administrator/direct push or replace protection. The founder is the sole authority
for release merges into main. Authorized REV agents may integrate issue PRs into
develop after mandatory CI, independent review and scope/authorization checks.
The founder explicitly accepted the absence of server-side protection on Free/private.
Do not treat protection as a prerequisite or upgrade/make public automatically.
Keep scoped execution credentials, trusted application/control-service authorization,
CI, independent REV, exact-SHA approval/audit and human-only main releases. Those
are procedural/application safeguards, not GitHub enforcement. Other runtime,
cost, scope and credential validations remain required before unattended operation;
this decision does not authorize any overnight run.

## PR evidence and approval

Each PR names its Linear issue, scope, candidate SHA, changes, exact checks,
limitations, docs impact and rollback. Review independently against the acceptance
criteria. Authorized child/parent/batch integration needs independent REV and
exact-SHA checks. Main releases need Georgi's approval of specific head/base SHA;
changed SHAs need renewed approval. Merge by squash, using exact issue ID/title and
empty commit body unless directed otherwise. Deployment/activation is a separate
gate. Preserve the stable main and avoid force-pushing published history.

The CI negative control uses a disposable `llm-8-ci-negative-*` branch and a single
intentionally failing assertion. Observe the actual test step's failure, retain
the run/commit link, then delete only that disposable branch. Never merge its test
or relax checks. A fresh independent checkout must also pass the normal checks.

## Mandatory post-merge branch cleanup — 10 December 2026

The merging ChatGPT/REV agent is responsible for both remote and local cleanup of
the exact confirmed merged source branch. This applies to disposable issue, batch
and release branches; permanent main/develop are always preserved.
Keep an active parent after child cleanup. Delete the parent only after its own
verified authorized upstream merge and preserve any remaining dependencies.

1. Read the merged PR: exact source/head, authorized target and merge commit. Verify
   the merge commit is on the target. For a squash merge, compare the local source
   with the reviewed PR head and merged content; a failed ancestry check alone
   does not establish unmerged changes.
2. Inspect local commits, worktree/status, open PRs and dependencies. Preserve any
   additional unmerged work, dirty/active worktree, live PR/dependency and unrelated
   changes. If a clean source is checked out, switch to its target first. Never
   reset, clean or stash active work to make deletion possible.
3. Delete the exact merged remote source and verify it is absent (if already
   deleted, record that). Delete its verified local branch and prune stale remote
   tracking. A squash source may need `git branch -D`, but only with the explicit
   head/content evidence above. Do not delete main/develop or other active branches.
4. Verify branch/ref absence and preservation of active work, then record remote
   and local outcomes in Linear and the merge handoff. Report any pending step or
   restriction accurately.

If local access is unavailable, the merging agent must immediately provide a
precise Codex cleanup prompt with repository, PR/source/head, target/merge commit,
verification and preservation requirements. Local cleanup remains pending until
Codex confirms it. Never claim both sides cleaned from a remote deletion alone.

After merge, keep In Progress + Clean-up during active cleanup, or Idle while
pending/blocked. Done requires recorded verification of both local and remote
cleanup; then clear Agent phase. General's Agent phase is single-select across
Investigating, Implementing, Debugging, Verifying, Idle, Succeeded, Reviewing,
For approval and Clean-up. Replace the previous phase, preserve roadmap labels,
and never use retired standalone workflow labels. Diagnostic handoffs longer
than three lines go to named files, with concise status/path in the handoff.
