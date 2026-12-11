# Scoped Linear intake — LLM-54

`LinearIntakeAdapter` is an explicitly invoked read-only library. It supports only
Linear project `3d39f6ee-a82d-45c8-bbab-541b3bbc93b6` and repository
`slavch3g/Orchestrator`. It is independent of the unmerged LLM-11 scheduler,
authorization ledger and migrations. No endpoint, worker dispatch or queue write
is enabled. LLM-55 status/log synchronization, LLM-57 PR operations and LLM-59
authenticated hosted control remain separate work.

## Trusted boundary

The caller supplies `CurrentIntakeAuthority`, backed by current authenticated
control authority. `current(batch_id)` must read through on every call and return
None when approval is missing/revoked. Do not construct it from model output,
Linear labels, issue descriptions, or a cached approval. `IntakeManifest` is a
narrow projection of already approved authority, not a second approval ledger
or a full manifest hash implementation. The caller verifies the complete canonical
manifest/hash and projects its exact reference, base, window, identities,
acceptance snapshots, dependency snapshot and task classification. No approval
write exists here. Later dispatch must independently check current transactional
authority and other execution gates; an intake mapping is never permission.

The adapter checks the caller's exact batch/revision/hash, fixed project/repository,
validity window, UUID plus LLM identifier, creation before approval, exact title
and description digest, archived state, and exact dependency identities. Every
declared blocker is freshly read and must be Orchestrator-local, unarchived, and
both `Done` and `completed`. Newly added blockers fail the snapshot comparison;
they do not become authorized tasks. Missing identities, invalid authority,
stale revisions and network/response failures yield no mapping.
Authority is read again after network reads; expiry/revocation/revision changes
discard the result. Linear reads are not a transactional snapshot of Linear.

Autonomous mode accepts only explicit ordinary, low-risk tasks without a parent
or children. Nested, exceptional and higher-risk tasks are rejected before any
dispatch; no flattening or downgrade occurs. Supervised intake can preserve an
approved parent relationship without implementing nested autonomous execution.

`mapping_key` is SHA-256 over canonical JSON of the exact manifest reference and
issue UUID/identifier. Repeated reads return the same immutable mapping, with
approved base/content digest; a revised manifest has a different key. There is
no queue mutation. Title/description hashing is deliberately conservative: even
an execution-log edit to the description needs a refreshed approved snapshot.

## Linear read transport

`GraphQLLinearReadClient` sends fixed read queries through an injected
`LinearQueryTransport`. The caller owns authenticated HTTPS, timeout/rate limits
and credential lifecycle. There is no live transport activation or credential
acquisition in this issue. Query fields were checked against Linear's
[public SDK schema](https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql)
and [API documentation](https://linear.app/developers/graphql).
Incoming `inverseRelations` with type `blocks` are blockers; outgoing links and
ordinary related issues do not become dependencies. Required nullable fields,
page metadata and relationship collections must be present. API errors, partial
responses and relationships beyond the bounded 250-node page fail closed rather
than silently dropping dependencies/children. Live API compatibility is untested;
automated tests use mocked native GraphQL responses only.

## SUP discovery

`discover_backlog` requires a current manifest with explicit discovery permission.
Its query filters to this project and backlog state, with 1–100 results and one
bounded cursor page per call. Responses are checked again for project/state,
identity collisions, page bounds and duplicate conflicts. Candidates are sorted
by UUID and deduplicated; already-authorized identities are excluded. The typed
`SupDiscoveryHandoff` contains proposals marked `requires_manifest_revision=True`,
with no enqueue or approval method. A new candidate remains unauthorized even
after repeated discovery; only a human-approved revised manifest naming it can
make a later intake eligible. Discovery never creates or modifies live issues.

## Worktree isolation and integration

LLM-54 branches from `llm-15-integrations` at validated develop
`ca77abb00ae8cba4ddbec3005166ed5f641cf6fe`; its PR targets that parent exclusively.
There is no parent PR yet. Tests use this worktree's `.venv` and Compose project
`orchestrator-llm54`, loopback port 55454, disposable `orchestrator_test` in tmpfs,
with no volume shared with the other worktree's ports 55432/55433. No migrations
or dependency changes are introduced. Local logs/configuration stay in ignored
`.local/llm-54/`.

CI now covers every PR target and base edits, with a route guard for this child
and the approved parent. It retains locked installs, formatting/lint, strict mypy,
both Python versions and real PostgreSQL upgrade/parity/round-trip tests. Shared
files that may overlap LLM-48/LLM-11 integration are `AGENTS.md`, `README.md`,
`docs/architecture.md`, `docs/development-workflow.md`, `.github/workflows/ci.yml`,
`.github/scripts/validate-pr-route.sh`, `.github/pull_request_template.md` and
`tests/unit/test_pr_routes.py`. Reconcile
both parents' route allowlists without dropping either set of tests/gates when
later integration is explicitly authorized. Route acceptance grants no work or
merge authority. Independent exact-head/base REV remains required.
