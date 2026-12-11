# Branch and review workflow

Repository: private `slavch3g/Orchestrator`, owner `slavch3g`, GitHub Free personal
plan verified through the authenticated account API on 9 December 2026.

The approved LLM-8 bootstrap was squash-merged into main at
`205af74bfdaca810c643bab5f7d03d27437ff2c5`. The founder created permanent `develop`
from that commit. Fetch origin/develop before creating an issue branch. Validated
issue PRs target develop; authorized agents may integrate them only after passing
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
criteria. Authorized issue integration into develop needs independent REV and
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
