# LLM-53 bounded routing

`BoundedModelRouter` composes current approval, LLM-52 recommendations, current
runtime evidence, the existing subscription quota policy and credit validation.
It does not enqueue, claim, reserve quota/credits, write approvals, launch a model
or change scheduler state. The independent deterministic scheduler remains the
only execution authority and must repeat its own current checks.

## Explicit configuration approval

`RoutingConfiguration` contains the complete reviewed catalog, role quality
policy, founder preferences, classification facts for the batch, and optimization
priority. Its canonical digest is bound by the existing
`ApprovedManifest.routing_configuration_hash`. The request must name that digest and exact
manifest revision/hash, issue UUID/identifier, acceptance scope hash, role and
repository base. An old free-form policy revision does not satisfy this contract.
Changing configuration contents, including preferences with unchanged revision
labels, requires a new explicitly approved manifest. Computing or submitting a
new digest never approves it. No parallel authorization ledger is introduced.

`PostgresRoutingAuthority` reads the existing current-revision pointer and
immutable manifest payload under locks, checking revocation, identity, integrity
and approval window with database time. The router re-reads both this authority
and the trusted current configuration after other observations. Missing data,
read failures, stale approval or mismatched scope fail closed. Configuration and
runtime ports are trusted internal control inputs, not agent-facing commands.

Hosted control's independent policy/base/model checks and LLM-54's explicit
acceptance-refresh contract remain mandatory. No hosted approval is converted to
a scheduler approval by this module, and no policy digest is silently replaced.
The trusted composition must preserve both contracts when explicitly authorizing
the corresponding snapshots.

## Selection constraints

The router recomputes recommendations from current configuration; a supplied
recommendation cannot authorize execution. Only known support, role quality at
or above both floors, adequate complexity/reasoning and required features qualify.
The runtime allowlist remains the reviewed `codex` / `gpt-6.1-sol` envelope.
The runtime report must confirm the complete V1 runner contract: validated
version, subscription authentication, model/reasoning selection, permission
profiles, headless operation, structured events/results, session resume,
cancellation, deadlines, monotonic timing and quota telemetry. Recovery support
is part of this baseline even for an initial attempt; missing flags defer the
candidate and never relax funding/dispatch checks.
Reasoning must exactly match its reviewed tier; relabeling Ultra as Extra High is
rejected. Max/Ultra, exceptional technical needs, nested and non-low-risk tasks
cannot become autonomous candidates even if a manifest lists them. Requirements
go to manual planning without silent downgrades or new issue creation.

Request budgets are bounded by 1,800 seconds, the approved task allowance and
remaining deadline. Configured duration scenarios can exclude likely over-budget
choices; missing duration stays unknown and defers the candidate. A scenario's
upper endpoint is not a completion guarantee or provider consumption bound.
Worker/scheduler monotonic hard deadlines remain independent.

Quota evaluation reuses `assess_subscription` and `decide_quota`: all applicable
rolling/weekly windows, freshness, resets, unobserved usage, granularity, the 3%
reserve, persisted pause/reset barriers and slot state remain relevant. Missing
trusted prospective bounds stay missing. LLM-52 quota ranges, elapsed time,
historical averages and reasoning tiers never supply those bounds. Routing
calculations do not clear persisted barriers or reserve capacity; the existing
transactional quota store must recheck before execution.

Sustainable optimization retains the adequate founder best fit when it meets
the current constraints; alternatives are ordered by comparable configured
resource units, with unknown comparisons kept explicit. Faster optimization
uses the configured duration upper scenario among adequate available candidates.
Both priorities are approval-bound. Credit validation is attempted only for an
explicit credits request and exact reservation; subscription quota denial never
initiates a credit fallback, purchase or provider switch.

## Current funding capability and evidence

LLM-48 still has no supported prospective funding/bounds verifier. Its funding
assessment and credit permits contain literal-false dispatch flags. LLM-53
preserves these contracts, including rejection of copied/constructed optimistic
objects. A valid model envelope can admit Extra High and lower without another
model-specific approval while funding still defers execution.

`RoutingDecision.constrained_candidate` is diagnostic model choice within the
non-funding constraints. `selected_profile` remains `None`, action is `defer`, and
both `live_dispatch_enabled` and `authorizes_execution` remain false. No current
result is an executable permit. The existing provider funding gap is not claimed
resolved by fixture success. Capability enablement requires separately reviewed,
authorized work; this ticket activates nothing.

The typed decision records exact request bindings, planned technical profile,
candidate assessments, quota decisions and rationale. Serialize it as evidence;
do not treat a replayed record as permission. `execution_evidence` joins it to the
existing durable scheduler event, job and exact hashed execution request. It
rejects unrelated scope, manifest, attempt, model, base and request changes, and
separates planned, job-selected and runner-reported metadata. Existing scheduler
journal evidence explicitly names `job_selected_model`/`job_selected_reasoning`.
It labels blocked events `blocked` and other events `unverified`; a completed
status or reported model string is not proof of actual model execution.
`executed_model`/`executed_reasoning` remain unknown under the current disabled
funding contract, including when a job selected a model or the runner reported one.
The existing scheduler journal and credit settlement records remain authoritative; no second ledger is
created. Current final consumption/funding attribution remain unknown rather
than inferred from duration or activity. Evidence comparison is read-only and
cannot settle credits or activate dispatch.

No migration is added. Unified `0015_scheduler_integrations` remains the single
head; full PostgreSQL upgrade/downgrade/re-upgrade and parity regression remains
required. The shared CI-route file overlap with LEFT's lifecycle work remains
an integration note; this child authorizes only its exact parent route. LLM-79
remains deferred, and existing GitHub-hosted CI is unchanged.


LLM-13 correction A composes this immutable routing hash with the separate
`policy_revision = playbook-6@<engineering hash>` pin. Both participate in the
canonical manifest digest. Routing requests name both references, and decisions
and execution evidence carry the same `BatchPolicyPin` as DEV/REV packets.
Missing, replaced or incompatible references deny; old approvals are inspection
only and require an explicitly approved new revision. The PostgreSQL authority's
`current_time()` supplies persisted approval/expiry time, independent of host UTC.
