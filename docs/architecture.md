# Approved architecture baseline — LLM-8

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
LLM-8 stops before any of these issues. No design deviation is intended; uv and
PostgreSQL 17 are concrete tooling choices within the approved stack.
