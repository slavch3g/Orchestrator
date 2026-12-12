# Restricted SUP planning — LLM-63

`application.supervisor.plan_evening` prepares a `ManifestDraft` for the existing
authenticated control service. It never schedules a task, calls a provider, writes
an approval ledger, creates a branch or activates a worker. Phase 2 accepts only
explicit flat, ordinary, low-risk Orchestrator tasks. Nested/elevated/exceptional
work, unsupported models and Max/Ultra recommendations reject without flattening
or downgrade. LLM-66/68/70 remain separate work.

The caller supplies explicit `TaskSnapshot` acceptance criteria and dated original
DEV/REV estimates, including separate correction estimates and assumptions, exact
repository/base, finite window, task count, attempt/correction limits, total time
allowance and additional exclusions. Trusted current issue reads and the existing
reviewed `RoutingConfiguration` accompany the proposal. Each routing task uses its
`TaskSnapshot.digest`, as required by the packet compiler/router. The control draft
separately pins the current Linear title/description digest. Neither issue text nor
model output supplies policy.

Dependencies require exact project/issue identities. Included dependencies use a
stable topological sort with identifier tie breaking. External dependencies need
current Done/completed evidence. Cycles, missing identities, unresolved external
dependencies and parent/child relationships reject. Proposal ordering does not
prove runtime dependency readiness: LLM-66 must wait for validated integration.

Recommendations reuse LLM-17's capability, quality floor and preference logic.
The complete reviewed routing configuration hash and Playbook6 reference are
frozen with the proposal. Original estimates remain distinct from configured
duration scenarios and quota guesses. Initial estimates must fit the attempt cap;
aggregate effort must fit the time allowance/window. Runtime cumulative budget
enforcement remains a deterministic scheduler/batch concern.

Correction estimates are **aggregate correction effort per role**, across all
authorized correction rounds, not the duration of one attempt. For each task,
DEV correction minutes and REV re-review minutes must each satisfy
`minutes * 60 <= max_corrections * max_attempt_seconds`. Zero rounds requires zero
correction effort. An aggregate may exceed one attempt cap when multiple rounds
are authorized. A round may contain DEV correction and its independent REV;
these estimates never grant additional rounds or reset the existing shared
lifecycle counter. Every actual attempt retains its own duration cap, and all
initial/correction estimates together must fit the approved aggregate budget.

Recommendation feature sets and role capabilities serialize in canonical order,
matching routing semantics, so proposal references survive JSONB reloads and
different Python hash seeds. Canonical references compare the complete proposal;
transport ordering cannot silently change or invalidate its approved meaning.

## Basic evening interaction

1. Prepare `plan_evening(request, current_issues, configuration, load_policy(),
   trusted_now)`. Display/save `evening_brief(draft)` and the complete
   `draft.model_dump_json(indent=2)` for founder review. The brief includes the
   exact reference, acceptance, dependencies, models, estimates, quality gates,
   limits and exclusions. Unknown quota/credit estimates remain unknown.
2. Submit the draft with the existing authenticated `plan` command. The service
   requires current base, policy, supported models, quiescence and issue checks,
   plus a trusted `RoutingConfigurationSource`. Missing configuration denies SUP
   proposals. Rebuilding the proposal rejects changed or weakened data.
3. Georgi explicitly approves its exact `ManifestReference` with the existing
   owner-authenticated `authorize` command and current control version. Operators,
   workers, stale/revoked credentials, altered references, expired windows and
   stale versions cannot approve. Silence and a proposal never authorize work.
4. An internal authenticated caller may obtain `ControlService.approved_manifest`.
   It rereads current control state and rechecks issue/configuration/policy and
   credentials. Its `ApprovedManifest`/`TaskPermission` preparation binds the
   approval request ID/time, exact snapshot/model/effort limits and the proposal's
   `planning_hash`. No agent tool, authorization-store write or dispatch is added.
   A serialized snapshot or provenance string is not authentication.
5. To revise, pause and verify quiescence, submit revision N+1, then approve its
   new reference explicitly. New issues, changed criteria/models/time/budgets,
   routing or policy cannot inherit prior approval. Pause/cancel blocks a new
   handoff; old handoffs never replace current authorization/revocation checks.

Events persist through the existing append-only PostgreSQL control store. The
existing `PostgresAuthorizationStore` remains the trusted internal approval and
revocation boundary for attempts: authenticated control integration must install
exact revisions and propagate revocation transactionally before future dispatch.
This ticket does not wire control metadata to running batches or add an approval
endpoint, scheduler, selector, lifecycle or monitoring loop. Current authority and
authoritative database UTC remain mandatory for attempts/continuations; process
allowances retain monotonic time.

`ApprovedManifest.planning_hash` is optional for historical compatibility. Absent
pins are excluded from canonical hashing; legacy manifests retain their original
digest, including older absent routing pins. Absent `supervisor_plan` is similarly
excluded from historical control draft hashing. New SUP handoffs carry both pins
and bind the entire proposal hash. No migration or dependency changes: existing
JSONB contracts hold the data; `0065_parent_integration` remains the sole head.

## Approved aggregate budget retrieval — correction A

New SUP handoffs also copy the exact approved request budget into
`ApprovedManifest.total_time_budget_seconds`. It is part of the canonical manifest
digest, alongside the planning hash which pins the complete source proposal.
The immutable authorization JSONB payload persists this value without a migration.
The existing trusted `PostgresRoutingAuthority.current_manifest(batch_id)` returns
the exact approved aggregate after restart and validates the stored digest,
current revision, approval ID, authoritative database UTC and revocation. A budget
increase changes the manifest digest and requires an explicitly approved revision;
the prior approval cannot authorize the new budget.

LLM-66 can read this field directly from that current trusted manifest. A missing
manifest **or a missing aggregate budget must defer batch execution**, never infer
an aggregate by summing per-attempt permissions, estimates, or a cached control
snapshot. The planning hash/control snapshot remain provenance, not a substitute
for current authorization. Legacy payloads omit this optional field; its absence
is excluded from canonical hashing to preserve all historical digest shapes,
including earlier SUP manifests. They need a separately approved revision before
the future batch consumer can use an aggregate budget. Existing task-level
authorization/revocation behavior is unchanged.

Real PostgreSQL regression reads the exact4000-second allowance through a fresh
trusted reader, rejects the revoked approval, requires fresh founder approval for
revision2's5000-second allowance, returns only that current budget and rejects the
old attempt/revoked revision. LLM-63 adds no scheduling, consumption tracking or
automatic ledger wiring; LLM-66 must enforce the retrieved aggregate independently.

Both live funding paths, purchased credits, paid fallback and unattended execution
remain disabled. Approval cannot bypass quota, funding, lease, retry, CI,
independent REV or cleanup gates. Main release, deployment/self-activation and
LLM-22 pilot execution remain separately blocked.


## Requirements content rule

New SUP plans and approvals explicitly select `requirements-v1`. The current
control draft and scheduler manifest bind the ordered requirements snapshots and
dependencies alongside their existing approval pins. Legacy approved manifests
remain readable with their historical hashes and full-content refresh behavior.
[Linear synchronization and readback](linear-sync.md#versioned-requirements-for-sup-approvals)
documents how verified execution evidence can change under the new rule.
