# Orchestrator

LLM-66 adds [persistent flat batch coordination](docs/batch-lifecycle.md): atomic
selection, conservative aggregate-time reservations, durable intents/checkpoints
and verified integration-base advancement through existing control gates. Live
funding and worker execution remain disabled.

LLM-63 adds [restricted SUP manifest planning and founder approval handoffs](docs/supervisor-planning.md)
through the existing authenticated control boundary. Proposals bind exact task
snapshots, dependency order, estimates, models, limits and policy/routing pins;
funding and execution remain disabled.

LLM-52 adds [configured DEV/REV model recommendations](docs/model-recommendations.md).
Recommendations explain technical fit, quality floors and uncertainty; they do
not authorize execution. Live worker execution remains disabled.
LLM-53 adds [bounded routing and exact execution evidence](docs/model-routing.md),
preserving current authorization, quota and disabled funding gates.

Private, single-project foundation for budget-aware DEV/REV software development.
V1 supports **Orchestrator itself only**. Linear owns authorized work; GitHub owns
code, reviews and CI. This is the LLM-8 bootstrap, based on the approved LLM-7 design.
Authorized LLM-10 adds an explicitly invoked subscription-backed Codex adapter.
There is no automatic job dispatch, approval, PR merge or deployment service.

## Reproducible local setup

Prerequisites: Git, Python 3.12+, uv **0.13.13**, Docker with Compose, and `make`.
The reference interpreter is pinned to **3.12.16** in `.python-version`; CI also
checks Python 3.15. To install pinned uv without modifying system Python, use a
separate tooling virtual environment, or the version-specific official
[uv installer](https://docs.astral.sh/uv/getting-started/installation/)
at `https://astral.sh/uv/0.13.13/install.sh`. Do not bypass Homebrew's
externally-managed Python guard.

On this MacBook, Colima, Docker CLI, standalone Docker Compose and uv were installed
with Homebrew. For a new Mac, `brew install colima docker docker-compose uv`, then
ensure `uv --version` matches the required version. Start the isolated local runtime:

```sh
colima start --profile orchestrator --cpu 2 --memory 2 --disk 10 \
  --runtime docker --vm-type vz --mount-type virtiofs --activate=false
export DOCKER_HOST="unix://$HOME/.colima/orchestrator/docker.sock"
```

This leaves the default Docker context unchanged. Docker Desktop or another Docker
runtime also works; omit the Colima commands and use `make COMPOSE='docker compose'
db-up` if standalone `docker-compose` is unavailable. The same COMPOSE override
applies to `db-down`.

```sh
cd ~/Documents
git clone https://github.com/slavch3g/Orchestrator.git Orchestrator
cd Orchestrator
git switch develop
cp .env.example .env
uv sync --locked
make db-up
make migrate
make check
make test
uv run --locked orchestrator-control
```

For the already-created checkout, start at `cd ~/Documents/Orchestrator`; do not
clone over it. uv can install the pinned interpreter if it is absent. Commit
`uv.lock` with dependency changes and use `--locked` to reject lockfile drift.
The lock includes exact transitive versions and artifact hashes; the build backend
is pinned separately in pyproject.toml.

Visit `http://127.0.0.1:8000/healthz`; expect
`{"schema_version":1,"service":"orchestrator","status":"ok"}`. This is liveness,
not database readiness or authorization. The HTTP server binds loopback only.
`uv run --locked orchestrator-worker` exits **2** with an unavailable message:
agent execution awaits later authorized issues. MCP is not mounted or served.

## Database and migrations

Compose pins the official PostgreSQL 17 image by multi-platform digest. Development
uses `127.0.0.1:55432/orchestrator_dev` and a named volume. Tests use an independent
container at `127.0.0.1:55433/orchestrator_test`, with ephemeral tmpfs storage.
Sample passwords are public local-only placeholders; never reuse them remotely.
Both published ports bind loopback. `make db-down` stops only this Compose project
and preserves the development volume. `colima stop --profile orchestrator` stops
the isolated VM when finished; starting it later preserves its Docker data.

Settings load `.env` locally, with process environment taking precedence.
`ORCHESTRATOR_DATABASE_URL` is required for explicit migrations; imports and HTTP
startup do not connect or migrate. URLs must use `postgresql+psycopg`.
`ORCHESTRATOR_TEST_DATABASE_URL` is required for full tests. The test harness rejects
non-loopback hosts, URL query overrides, and database names other than
`orchestrator_test` before doing migration work. Missing database configuration
fails instead of silently skipping integration checks.

```sh
uv run --locked alembic current
uv run --locked alembic upgrade head
uv run --locked alembic check
# Future approved model changes:
uv run --locked alembic revision --autogenerate -m 'LLM-XX description'
```

Review generated migrations. Revision `0001` creates the `orchestration`, `memory`,
`telemetry` and `audit` schemas, with no business tables. Its downgrade refuses
CASCADE. Revision `0002` adds the internal persistent jobs/attempts/singleton slot
and seeds its free row; [queue invariants and boundaries](docs/job-queue.md).
Revision `0003` adds fenced leases, heartbeat/checkpoint/verification metadata and
safe reconciliation. Legacy reservations are quarantined; downgrade refuses any
attempt history. [Lease lifecycle and integration boundaries](docs/leases.md).
Revision `0004` adds versioned batch manifests, revocation and exact-attempt
exceptional approvals; [authorization gates and trusted boundaries](docs/authorization.md).
Revision `0005` closes DELETE/TRUNCATE/reinsertion and ledger mutation paths while
preserving approval/attempt history. The integration test exercises downgrade/re-upgrade only on the guarded
test database; never run it against development or hosted data. Provider/worker
dispatch integration remains disabled and belongs to later tickets.
Revision `0006` adds persistent subscription quota pause/stop decisions;
[quota bounds, reset and restart rules](docs/quota-policy.md). Revision `0007` adds
subscription-wide barriers and rejects zero-validity dispatch snapshots. No dispatch is enabled.
Revision `0008` adds default-off manual credit permission and bounded accounting;
[credit ledger and unsupported live-funding boundary](docs/credit-ledger.md).
Revision `0009` adds immutable scheduler boundary audit and exact-attempt replay
protection; [scheduler integration](docs/scheduler-integration.md).

## Structure and checks

```text
src/orchestrator/
  domain/          validated data contracts
  application/     future guards/scheduling/reconciliation
  persistence/     SQLAlchemy metadata and engine factory
  control/         FastAPI liveness, unmounted official MCP SDK, local CLI
  worker/          disabled MacBook worker entry point
  providers/       future subscription-backed adapters
  integrations/    future scoped Linear/GitHub adapters
agent_templates/   role instructions and future request/result template boundary
migrations/        Alembic environment and schema foundation
tests/             unit, PostgreSQL integration and synthetic fixtures
deploy/railway/    future hosted configuration boundary, documentation only
docs/              architecture, workflow and implementation evidence
.github/           PR template and CI
```

`make check` runs Ruff lint, formatting and strict mypy over source, migrations and
tests. `make test` runs the full pytest suite, including actual PostgreSQL migration
round-trip and schema parity. `make test-unit` needs no database. GitHub Actions
performs a clean checkout and locked install for lint/types and a 3.12/3.15 test
matrix with isolated PostgreSQL services. It has read-only repository permission,
no model credentials and no deployment step. Branch pushes, PRs to develop/main/batch
branches, every PR (including parent targets) and manual dispatch trigger CI. The
quality job rejects unexpected routes. See [validation evidence](docs/llm-8-evidence.md).

## Review, architecture and hosting boundary

`develop` is the permanent integration branch, created from the approved bootstrap
squash `205af74bfdaca810c643bab5f7d03d27437ff2c5`. Standalone issue PRs target develop
and require passing CI, independent REV and scope/authorization checks. A separate
develop-to-main release PR needs explicit founder approval of exact head/base.
`main` remains stable/default. Branch protection is optional: the founder accepted
Free/private without server enforcement. Do not upgrade or make public. Keep
application/procedural authorization, scoped credentials, review and CI gates.
See [workflow and limitations](docs/development-workflow.md) and [AGENTS.md](AGENTS.md).
Engineering Playbook revision 6 retains the requirement for decomposed children to branch from and
PR to their parent integration branch. LLM-11 and all seven children are integrated
and cleaned up. Current LLM-58 targets `llm-13-orchestration`; the parent may target
develop only after its remaining authorized children and full parent CI/independent REV.

The approved eventual deployment is Railway control API/private PostgreSQL with an
outbound MacBook worker; [hosted configuration](deploy/railway/README.md) is kept
separate. No Railway resource, deployment or AI API call is part of this bootstrap.
Incremental AI API budget remains $0. Railway's existing $5 email alert is a
notification, not a spending cap. [Architecture and approved sources](docs/architecture.md).

## Explicit Codex adapter — LLM-10

The app-server adapter provides typed results/checkpoints,
requested versus reported model metadata, monotonic timing, UTC audits, bounded
deadlines/cancellation and fresh-quota guards. It is an explicitly invoked library;
the worker remains disabled and no unattended batch is authorized. The exact
validated CLI version is 0.176.0-alpha.10. CI uses deterministic mocks, no model
credentials or live requests. [Usage and boundaries](docs/codex-runner.md),
[live capability evidence](docs/llm-10-capabilities.md). LLM-48 now blocks all
subscription and credit dispatch before provider startup: enforceable funding
selection, trusted prospective consumption bounds, reporting latency and
granularity remain unestablished. [Funding evidence and unattended pilot
blockers](docs/provider-funding-capabilities.md).

LLM-49 adds an internal scheduler composition and migration0009 for durable
boundary audit/replay protection. It rechecks current authority, exact ownership,
quality, account quota and funding, and supports bounded stop and verified
recovery. Both live paths remain denied; the worker CLI stays disabled.
[Scheduler integration and validation boundaries](docs/scheduler-integration.md).

## Pinned task packets — LLM-56

The versioned [engineering policy and packet compiler](docs/policy-packets.md)
bind reviewed Playbook revision6 content to the approved manifest and each exact
DEV/independent REV attempt, including acceptance, deadline, model/effort and
funding constraints. Revision5 cleanup completion and revision6 file-first
diagnostics are included. Unsupported autonomous nested/exceptional tasks reject;
supervised nested branching remains supported. Packets never grant execution or
merge authority, and both live funding paths stay disabled. LLM-56 targets its
dedicated LLM-13 parent; later orchestration children remain separate approvals.

LLM-58 adds [isolated worktrees and typed DEV/REV handoffs](docs/worktree-handoffs.md),
with actual adapter-owned session provenance, exact candidate/base binding and
interruption preservation. These internal primitives do not start providers or
implement the LLM-61 workflow. Both live funding paths and the pilot remain blocked.

LLM-61 adds the internal [persistent correction lifecycle](docs/correction-lifecycle.md),
one combined three-correction limit, exact CI before independent REV and verified
stop/recovery gates. Migration0061 follows LEFT0009; no worker/funding activation,
live provider request or merge is enabled. Its child targets `llm-13-orchestration`.

LLM-64 adds [exact integration and verified cleanup](docs/integration-completion.md):
flat authorized routes, durable merge intent, independent receipt/CI gates and
separate recoverable cleanup outcomes. GitHub/status transports remain LLM-15
ports; both live funding paths and the unattended pilot remain disabled.


LLM-13 integration correction A composes separate immutable engineering-policy
and routing-configuration pins and uses authoritative database time for persisted
eligibility. See [policy packets](docs/policy-packets.md) and
[authorization](docs/authorization.md) for legacy compatibility and time domains.
The cleanup adapter bridge and final develop reconciliation remain separate.


## Integrated Linear/GitHub/control boundary — LLM-15

The parent combines [scoped intake](docs/linear-intake.md),
[phase/evidence synchronization](docs/linear-sync.md),
[GitHub operations/recovery/cleanup](docs/github-operations.md) and
[authenticated control/worker interfaces](docs/hosted-control.md).
All preserve Orchestrator-only manifests, explicit content refresh, immutable
history, replay denial and current credential/policy checks. Hosted and live write
transports remain unactivated; the worker CLI remains disabled.
Migration 0015_scheduler_integrations joins scheduler 0009 and control 0059
(after 0055) without changing either approved branch. Run migrations explicitly;
startup never migrates. See [final integration evidence](docs/llm-15-integration.md)
and [Railway prerequisites](docs/railway-readiness.md).


LLM-13 Correction B reconciles current develop into its dedicated child, retains
both accepted lanes and Correction A policy/time contracts, and joins migration
heads at0065_parent_integration. The [fenced GitHub binding](docs/orchestration-github.md)
passes the existing coordinator's durable mutation guard through the shared
integration boundary. Native unsupported writes, funding and dispatch stay disabled.
