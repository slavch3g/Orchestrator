# Branch and review workflow

Repository: private `slavch3g/Orchestrator`, owner `slavch3g`, GitHub Free personal
plan verified through the authenticated account API on 9 December 2026.

The initial main commit contains ignore rules only. Implementation uses
`llm-8-bootstrap` and a PR to main. Subsequent authorized issues use issue branches;
future batches use an approved integration branch and one final batch PR. No agent
pushes implementation directly to main. Keep checks green on the exact candidate
SHA. Human review/merge approval is required; do not infer it from status or CI.

Git identity is configured locally, never globally: Georgi Slavchev
<141998846+slavch3g@users.noreply.github.com>. The GitHub connector identity and the
Mac's osxkeychain-backed Git identity were independently verified as slavch3g.
The connector could not access the new repository (404), so bootstrap creation,
administration and transport use the verified local credential helper. Credentials
are neither stored in this repository nor embedded in its remote URL.

## Protection capability verification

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

Squash is the sole enabled merge method, auto-merge is disabled and merged branches
are deleted. Those settings do **not** prevent an administrator/direct push or
replace protection. The founder remains the sole merge authority by policy.
The setup session has administrative credentials; therefore it is **not** an
isolated execution credential for future DEV/REV. Before unattended operation,
validate separate restricted execution credentials and human-only merge capability,
or obtain authorization for plan protection. Until then unattended execution is
blocked; no protection enforcement is claimed by this foundation.

## PR evidence and approval

Each PR names its Linear issue, scope, candidate SHA, changes, exact checks,
limitations, docs impact and rollback. Review independently against the acceptance
criteria. After checks/review, Georgi approves the specific head/base SHA; changed
SHAs need renewed approval. Merge by squash, using the exact issue ID/title and
empty commit body unless directed otherwise. Deployment/activation is a separate
gate. Preserve the stable main and avoid force-pushing published history.

The CI negative control uses a disposable `llm-8-ci-negative-*` branch and a single
intentionally failing assertion. Observe the actual test step's failure, retain
the run/commit link, then delete only that disposable branch. Never merge its test
or relax checks. A fresh independent checkout must also pass the normal checks.
