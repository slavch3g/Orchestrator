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

Both live funding paths, purchased credits, paid fallback and unattended execution
remain disabled. Approval cannot bypass quota, funding, lease, retry, CI,
independent REV or cleanup gates. Main release, deployment/self-activation and
LLM-22 pilot execution remain separately blocked.
