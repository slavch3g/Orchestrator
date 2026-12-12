# Approved architecture baseline — LLM-8 / LLM-10

LLM-66 adds [batch-level persistence and coordination](batch-lifecycle.md) above
the existing issue lifecycle, with no second approval authority. The manifest base
remains an immutable anchor; explicitly approved trusted integration proofs permit
later validated batch heads through existing authorization/packet/lifecycle gates.

LLM-63 adds domain SUP planning contracts and an application planner that composes
the existing routing recommendations, task snapshots and immutable manifest pins.
The existing authenticated control service owns exact proposal approval; existing
PostgreSQL JSONB control events persist evidence. Internal approved-manifest
preparation does not activate scheduling, ledger writes or funding. See
[SUP planning and approval boundary](supervisor-planning.md).

Approved 9 December 2026 in Linear General / Orchestrator:

- [Project handoff](https://linear.app/ai-reference-library/document/orchestrator-project-handoff-and-architecture-f2ec2ee6cfcb)
- [LLM-7 approved technical design and ADRs](https://linear.app/ai-reference-library/document/orchestrator-v1-technical-design-and-adrs-review-draft-2f69e7d3bab6)
- [LLM-8 implementation scope](https://linear.app/ai-reference-library/issue/LLM-8/020-create-separate-repository-and-establish-ciagent-instructions)

The linked approved documents remain authoritative. This file records the narrow
implemented foundation and module boundaries, not a replacement specification.

One Python package eventually provides two processes: authenticated MCP/control
service and private PostgreSQL on Railway; outbound execution worker and local
subscription-backed SUP/DEV/REV runners on the MacBook. No always-open chat session
is required by the design. Local development uses Docker PostgreSQL. There are no
hosted resources in LLM-8.

V1 identity is only Linear project `3d39f6ee-a82d-45c8-bbab-541b3bbc93b6` and GitHub
`slavch3g/Orchestrator`. There is no project registry or multi-project framework.
Identity authorization enforcement belongs to the scheduler/integration issues;
this scaffold exposes no work intake or execution surface.

Domain owns contracts/states without infrastructure imports. Application will own
guards, scheduling and reconciliation. Persistence owns SQLAlchemy metadata,
psycopg connections and Alembic migrations; logical PostgreSQL schemas are
orchestration, memory, telemetry and audit. Control owns HTTP/MCP authorization
and scoped commands; worker owns outbound protocol and local process isolation.
Provider and integration adapters keep Codex, Linear and GitHub details out of
domain/application. Role instructions live in AGENTS.md and agent_templates/.

LLM-8 implements only a Pydantic liveness contract, FastAPI loopback app, an
unmounted empty official MCP server factory, explicit SQLAlchemy engine settings,
four-schema migration, disabled worker CLI, locked toolchain, CI and documentation.
No batch state machine, job/lease table, provider adapter, scheduler, OAuth, approval
command, or live agent is implemented. No credentials are needed for app/unit tests.

The approved ADRs select Python/two entry points/single project; propose Codex App
Server subject to LLM-10 live validation; put immutable manifests and SUP memory
in PostgreSQL; and require owner OAuth plus scoped worker credentials subject to
LLM-15 validation. Current official MCP SDK 2.3.0 is pinned and tested, without
mounting an unauthenticated control interface. These choices do not validate
subscription telemetry, custom MCP availability or hosted authentication.

Future deterministic controls: one active agent, zero incremental AI API budget,
3% quota reserve target with fail-closed missing telemetry, maximum three correction
rounds after the initial attempt, 30-minute deadline-aware attempts, fenced leases,
immutable authorization manifests and human approval bound to final head/base SHA.
Agent instructions describe these obligations without claiming runtime enforcement.
SUP can propose backlog issues; new items remain outside the approved manifest.

LLM-10/11/13/15/17/30/22 implement and validate the later runtime. Multi-project
support belongs to a separately approved post-pilot V1.1 self-development batch.
LLM-8 completed the bootstrap. LLM-10 separately authorizes the subscription-backed
Codex adapter and a disposable capability experiment; no scheduler/orchestration,
hosted resource or later issue implementation is implied. uv and PostgreSQL 17
are concrete tooling choices within the approved stack.

## Founder-approved integration policy — 9 December 2026

Validated standalone issue PRs target permanent develop and require deterministic
CI, independent REV, authorization and exact-SHA checks. No routine per-ticket
founder approval is required for integration into develop. Authorized batches use
an isolated integration branch from develop, then a reviewed/checked batch PR into
develop. A separate develop-to-main release PR requires explicit founder approval
of exact head/base; deployment/activation is separate. Main remains stable/default.
GitHub protection is optional under the founder's Free/private decision; its
absence is accepted, not claimed as enforcement. Preserve scoped credentials,
trusted control-service authorization, audit and isolation of executing runtime.

Engineering Playbook revision 2 (10 December 2026) supersedes direct-to-develop
wording for decomposed children: dedicated parent from authorized upstream,
children branch/PR to validated parent head, then one final parent PR after all
children, integrated regression and independent parent review. Current route is
LLM-43 → llm-11-scheduler; parent eventually → develop. Child acceptance/cleanup
preserves the active parent and does not authorize any additional child.

Record original planned DEV/REV effort and actual timed attempts independently;
retain estimate revisions and compare signed variance. See AGENTS.md. LLM-10
provider timing uses monotonic elapsed and UTC audit timestamps; agent-reported
outcomes never supply trusted duration. Live adapter capability evidence does not
authorize unattended batches or replace the remaining M2/pilot gates.

## LLM-43 queue foundation

Migration 0002 introduces jobs, attempts and a durable singleton execution slot
under orchestration. Internal typed queue contracts and a PostgreSQL repository
provide idempotent enqueue, expiry eligibility and atomic single-attempt claims.
No model dispatch or endpoint is activated. Manifest/scope references are persisted
without claiming approval enforcement. See [schema/invariants](job-queue.md). This child's PR targets
llm-11-scheduler; develop remains the validated baseline until parent acceptance.

LLM-44 adds persistent lease identity/fences, heartbeats, bounded retries,
checkpoints and exact-attempt reconciliation in migration 0003. Expiry and
reported outcomes retain the singleton reservation; only trusted verified stop
and applicable checkpoint/worktree evidence permit atomic release or retry.
No live verifier is wired, and provider/worker dispatch stays disabled. Later
children retain authorization/quota/funding/dispatch scope. See [lease boundary](leases.md).


## LLM-45 authorization gates

Migration 0004 persists immutable approved manifest revisions and exact-attempt
exceptional grants with monotonic revocation. A PostgreSQL authorization check
binds the persisted queue job and fenced active attempt to the current approved
revision, explicit task/role/scope/model/effort and bounded retry/time allowance.
No child inheritance or stale-revision fallback. Missing authority/connection
fails closed without releasing a reservation. The decision is a current snapshot;
LLM-49 must integrate checks at dispatch/continuation, not cache it as permission.
Authenticated founder approval commands remain a control-service boundary; no
agent-facing approval endpoint or live dispatch is exposed. See [authorization](authorization.md).


LLM-46 adds deterministic subscription quota decisions and durable pause/reset
barriers in migration 0006. All five-hour/weekly windows, the fixed 3% reserve,
freshness and explicit conservative in-flight/request/granularity bounds must pass.
Missing data or bounds deny; stop latches retain exact unresolved reservations
across restart. Funding stays subscription-only. This internal policy never calls
a provider, dispatches, releases leases or enables paid credits. Future LLM-49 must
compose the current authorization/lease/quota gates. See [quota policy](quota-policy.md).


LLM-47 adds inert manual-credit permission/accounting contracts and migration 0008.
Default OFF founder snapshots bind current manifest/account/unit/model scope and
finite cumulative caps. Immutable holds/final settlements and account-wide funding
evidence prevent revision/replay/double-charge resets; exact verified stop precedes
release. Existing authorization, quota and fencing remain separate mandatory gates.
No live funding capability, purchase, debit or dispatch is enabled. LLM-48 records
the separately authorized capability verification below. See [credit ledger](credit-ledger.md).

LLM-48 inspects supported interfaces without new provider calls. Independent typed
subscription/credit capability reports identify unsupported funding selection,
prospective consumption bounds, latency and granularity. Both production start
and resume fail closed before provider startup; no application funding path is
enabled. [Evidence and unattended pilot blocker](provider-funding-capabilities.md).

LLM-49 composes the queue, leases, current authorization, quality evidence,
account-wide quota, credit accounting and LLM-10 boundary in an internal bounded
scheduler. Migration0009 adds immutable boundary audit/replay protection. Current
typed funding denial still prevents every start/resume and stops continuation;
no worker activation or live provider path is enabled. Exact verified recovery
retains the singleton on uncertainty. [Integration, tests and remaining pilot
blockers](scheduler-integration.md). Parent final acceptance remains separate.

## LLM-56 pinned policy preparation

The source-controlled Playbook6 snapshot and its reviewed content hash live in
`orchestrator.policies`; domain owns immutable packet/pin contracts and application
owns deterministic compilation. [Policy packet binding](policy-packets.md) covers
the existing immutable manifest policy reference, exact acceptance hash, claim,
deadline and independent role/session context. No schema change, provider call,
current-authority cache, dispatch or workflow lifecycle is introduced. Restricted
autonomous preparation rejects nested/elevated-risk/exceptional tasks while
preserving supervised nested work. Both live funding paths and the unattended
pilot remain blocked. LLM-11 is integrated; LLM-13 parent acceptance remains later.

LLM-58 adds [owned worktree and typed handoff contracts](worktree-handoffs.md): domain
records, application composition, local Git adapter and private file-backed control
provenance outside agent worktrees. It reuses current authorization/LLM-56 pins and
the actual runner ownership/result interface, with no start/resume or database
migration. Loaded metadata is inspection-only; UUIDs alone do not authenticate a
session, and the original budget cannot renew. Existing worker/funding stays off;
LLM-61 lifecycle and LLM-64 integration/merged-source cleanup remain separate.

LLM-61 now implements the internal [persistent DEV–CI–REV lifecycle](correction-lifecycle.md).
Domain owns bounded records, application composes trusted CI/worktree/runner ports,
and PostgreSQL migration0061 owns the issue projection and immutable journal.
Exact-attempt stop verification remains the lease service's sole release authority.
Both live funding paths and worker activation remain disabled; LLM-64 integration
and source cleanup are separately authorized later work.

LLM-64 adds [integration completion](integration-completion.md). Domain plans and
proofs describe exact routes; the application verifies settled independent
handoffs and coordinates typed GitHub/local/status ports. PostgreSQL reserves
sources/targets and persists merge and cleanup separately. Local Git cleanup
reuses private ownership records and compares exact refs. LLM-15 owns GitHub and
status transports; no live merge/deletion is enabled by this implementation.


LLM-13 correction A separates the Engineering Playbook and routing configuration
pins within the existing immutable manifest. Relevant reviewed LLM-17 routing
contracts are imported from develop `d04ca34a1c6d566a1901aaabf4f4ce7a540affe1`
so the correction child can validate packet/router/evidence composition against
its LLM-13 parent without importing the GitHub cleanup adapter or its migrations.
The authorization port supplies database UTC for persisted decisions; local
monotonic allowances remain separate. Historical manifests remain inspectable
with their original hash and fail closed for execution until explicitly refreshed.


## Scoped integrations — LLM-15

LLM-54 adds an unmounted, explicitly invoked read-only intake library with scoped
manifest projections and SUP discovery proposals. It has no execution/queue write
capability and imports no unmerged scheduler/authorization implementation.
See [Linear intake boundaries](linear-intake.md).
LLM-55 projects current authoritative issue history into phases, logs and effort
rollups, preserving immutable estimates and cleanup completion gates. Its scoped
write interface requires authenticated serialization/current-authority checks;
no live transport or dispatch is wired. See [synchronization contract](linear-sync.md).
Its correction adds a narrow PostgreSQL audit checkpoint store independent of
scheduler records: durable pre-write intent and post-readback confirmation anchor
immutable history even when remote managed markers are removed. Merge completion
also binds named passed DEV/REV/cleanup evidence to exact head/base and merge.
LLM-57 adds typed exact-route/head/base/CI/REV checks and separate remote/local
cleanup through scoped ports, with a bridge into persisted LLM-55 synchronization.
Write transports and control/worker activation remain disabled; no scheduler code
is imported. See [GitHub operation boundaries](github-operations.md).

## Minimum control boundary — LLM-59

The explicit authenticated API factory supports plan, exact-manifest authorization,
pause, cancel, status and bounded evidence reads. Current trusted credential records
separate owner approval, operator and reader scopes from worker identity. PostgreSQL
append-only control events atomically preserve accepted state/evidence and globally
consume request IDs; expected versions fence concurrent consequential commands.
These are control metadata, not scheduler jobs, leases or the unmerged authorization
ledger. Existing Linear/GitHub approval, refresh and recovery contracts are unchanged.
The worker connects outbound over verified HTTPS; no database/shell/merge interface
or execution dispatch is exposed. Private hosted configuration rejects public DB
URLs. Local scaffold and worker CLI remain inactive. [Contract and readiness](hosted-control.md).
At the child handoff, migration 0059 followed 0055 independently of the scheduler.
The final parent now reconciles these histories through the merge revision below;
no live worker or external integration is activated.

The reconciliation revision 0015_scheduler_integrations has both 0009 and
0059_control_events as parents. Neither migration history is rewritten. Metadata
registers scheduler/authorization/quota/credit and control/sync audit tables together.
The integrated schema does not activate workers, scheduling, external writes or hosting.


LLM-13 Correction B preserves both imported lanes at exact develop d04ca34 and
parent9ae84127. The existing GitHub facade now exposes an explicit orchestration
binding for the same scoped transport/grants and independent receipt source.
Serialized generation checks and the coordinator's durable owner/fence context
cover deletion; no new cleanup owner or authorization store is created. Local Git
cleanup and status synchronization remain the existing mandatory ports. New no-op
migration0065_parent_integration joins0064_fence and0015_scheduler_integrations
without editing accepted migrations. This composition does not activate a worker,
funding, provider probes or the LLM-22 pilot.
