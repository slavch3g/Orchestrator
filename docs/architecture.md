# Approved architecture baseline — LLM-8 / LLM-10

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
this scaffold exposes no served intake or execution surface.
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

Validated authorized issue PRs target permanent develop and require deterministic
CI, independent REV, authorization and exact-SHA checks. No routine per-ticket
founder approval is required for integration into develop. Authorized batches use
an isolated integration branch from develop, then a reviewed/checked batch PR into
develop. A separate develop-to-main release PR requires explicit founder approval
of exact head/base; deployment/activation is separate. Main remains stable/default.
GitHub protection is optional under the founder's Free/private decision; its
absence is accepted, not claimed as enforcement. Preserve scoped credentials,
trusted control-service authorization, audit and isolation of executing runtime.

Record original planned DEV/REV effort and actual timed attempts independently;
retain estimate revisions and compare signed variance. See AGENTS.md. LLM-10
provider timing uses monotonic elapsed and UTC audit timestamps; agent-reported
outcomes never supply trusted duration. Live adapter capability evidence does not
authorize unattended batches or replace the remaining M2/pilot gates.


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
Migration 0059 follows 0055 here; both must be reconciled with the scheduler chain
before the final parent integrates into develop. No scheduler branch is integrated.
