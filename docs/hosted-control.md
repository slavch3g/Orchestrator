# Minimum authenticated control plane — LLM-59

Current LLM-15 integration note: `0015_scheduler_integrations` now joins the unchanged
scheduler 0009 and audit 0059/0055 histories. Earlier child-scope notes below describe
the pre-integration boundary. Integrated regression and independent parent review
remain required; live execution and deployment stay disabled.

This change supplies an explicitly assembled, tested control API and outbound
worker connection. It does not deploy or activate them. The default local liveness
app, empty MCP server and disabled worker CLI remain unchanged. No scheduler branch,
queue, execution lease or generic remote management surface is introduced.

## Authentication and authority

`BearerAuthenticator` verifies opaque bearer tokens against **current trusted
server credential records**, using SHA-256 token fingerprints and constant-time
comparison. Only fingerprints belong in those records; raw high-entropy credentials
stay outside the agent workspace. Every request and accepted transition rechecks
credential identity, validity window, fixed project/repository and exact capabilities.
Revoked, expired, missing, duplicated or mismatched records fail closed. Configure
records through an authenticated operator/identity provider, never issue/model text.
No credential issuance/acquisition or permission-edit endpoint exists.

An owner principal with `authorize` capability is required for approval; a role name
alone or an operator with that capability is insufficient. Read, plan, pause/cancel
and worker connection capabilities are separate. A worker credential binds exactly
one worker UUID and cannot invoke owner/operator commands or general evidence reads.
Credentials are supplied inside trusted server/worker configuration, never returned
through the API, manifest or durable audit. No OAuth login/client registration is
implemented or claimed validated. Owner OAuth/custom MCP availability remains an
activation prerequisite; the minimum supervised API accepts existing verified bearer
records through the trusted authentication boundary. This does not bypass a future
owner identity provider or authorize public unauthenticated hosting.

## Narrow interfaces

| Interface | Contract |
| --- | --- |
| POST `/v1/commands`, action `plan` | Validates and records an unapproved exact manifest; never dispatches. |
| Action `authorize` | Owner-only explicit approval of the current returned batch/revision/hash and expected state version. |
| Actions `pause`, `cancel` | Exact-manifest/version scoped; cancellation is terminal. |
| GET `/v1/batches/{id}` | Authenticated scoped current snapshot. |
| GET `/v1/batches/{id}/evidence` | Authenticated latest 100 immutable accepted events; all history stays in PostgreSQL. |
| Action `worker_connect` | Worker-only outbound authenticated observation with exact manifest and worker identity; returns current stop/cancel state. |

Hosted requests require HTTPS. Trust forwarded scheme only from an explicitly
configured platform proxy; a client-controlled forwarding header cannot grant TLS
or identity. Hosted docs/OpenAPI routes are disabled. Invalid payloads and denials
return generic messages without reflecting input. Unknown fields, extra commands,
SQL/shell/database/credential/merge/release routes are absent. The local loopback
CLI does not become a production launcher.

`ManifestDraft.reference()` hashes canonical JSON of the entire typed snapshot:
fixed project/repo, batch/revision, validated base, policy hash, explicit issue IDs,
full acceptance digests/dependency identities, subscription provider/model allowlist,
window, attempt bound, correction bound, 3% reserve and zero incremental API budget.
Plan replies return this reference for explicit review/approval.
A read-only `ControlIntakeAuthority` projects only currently authorized snapshots
into the existing LLM-54 adapter. That adapter retains its separate fresh-intake
state checks; a started issue may receive an explicit continuation/content refresh
without becoming eligible for a new queued task. No Linear sync or GitHub mutation
grant is created by this projection. Server safety ports
must supply current authenticated base/policy/model and complete Linear facts.
Missing/changed/archived/unknown issues, unready dependencies, changed full
content (including managed synchronization text), cross-project scope and nested,
exceptional or higher-risk tasks are denied. Manual nested GitHub verification is
preserved in its existing adapter; unsupported tasks are never flattened here.

The safety port's `quiescent` result must come from verified runtime stop evidence;
it is not a model flag. Changed manifests require pause, verified quiescence, a new
revision and a new explicit owner approval. Approval is not inherited into revisions,
newly discovered issues, Linear recovery or GitHub mutations. Existing explicit
manifest-refresh and metadata-recovery contracts remain unchanged; this surface
cannot create GitHub grants or bypass an independent review/merge gate.

## Durability, replay and worker behavior

Migration `0059_control_events`, after `0055_sync_checkpoints`, adds only append-only
`audit.control_events`. A transaction serializes each aggregate (including first
creation), checks globally unique request IDs, expected consequential command version,
current authority and policy, then appends the state and audit fact together. A lost
acknowledgement is recovered through authenticated status/evidence; repeating an
accepted request ID returns denial and cannot repeat a mutation. Concurrent commands
at the same expected version permit only one transition. Immutable events retain
previous approvals, revisions and cancellations. UPDATE/DELETE/TRUNCATE are guarded;
nonempty downgrade refuses to erase evidence. Successful commands are audited;
rejected requests do not change state or manufacture accepted audit events.

Worker polls are read-only with respect to authority, but append a connection audit
fact using a separate event sequence; they do not advance the consequential control
version and cannot continually invalidate an operator cancellation by polling. They may observe a newer version than the last poll so cancellation is delivered
without guessing the current version. An old manifest reference is denied. Current
issue digests are revalidated before returning authorized metadata. Every reply binds
request ID, worker ID and manifest hash; `execution_allowed` is always **false** until
separate scheduler/worker integration is implemented and authorized. There is no
claim, queue, provider invocation or process execution in this API. A stop request
is not proof of process termination and never releases a scheduler slot here.

`OutboundWorkerConnection` sends only fixed worker commands to a configured HTTPS
origin with certificate verification, a 10-second socket timeout, a 1 MB response
limit and no redirect following. It rejects owner commands and mismatched reply identities/manifests.
It holds no PostgreSQL URL or approval/merge credential.

## Private hosting and readiness

`create_private_control_app` requires `PrivateDatabaseSettings`, trusted authentication
and current safety ports. Hosted DSNs must name a private `.railway.internal` host,
standard PostgreSQL port and no query overrides; no local `.env` is loaded. The engine
is server-only, never returned through HTTP; migrations are explicit, not startup work.
No raw database endpoint is exposed by this application. Platform public TCP proxy,
network access and DB role verification remain separate deployment checks.

A read-only inventory of existing Railway projects on 11 Dec 2026 found no accessible
Orchestrator project. No unrelated service or database was inspected or modified.
Hosted API/database availability, absence of platform public DB proxies, owner OAuth/
custom MCP and actual authenticated outbound runner connectivity remain **unverified
or unavailable**. No provisioning, activation, deployment, paid API fallback or live
provider probe is authorized by implementation tests. These limitations must remain
visible at parent/pilot readiness; local mocks are not hosted availability evidence.

Full validation uses this worktree's own `.venv`, Compose `orchestrator-llm59`, loopback
55459, tmpfs `orchestrator_test` and no shared volumes. Mandatory future reconciliation
of **both 0055 and 0059 with the scheduler migration chain**, final full parent regression
and independent review remain required before develop. No scheduler integration now.


Separate local availability observation: the worker CLI still exits 2 (disabled).
Installed Codex reports `0.177.0-alpha.2.1`, which differs from the adapter's previously
validated `0.176.0-alpha.10`. Binary presence is not current provider/auth/quota or
hosted-runner validation. No auth/quota/model probe, upgrade or fallback was performed;
version compatibility and runner availability remain prerequisites to activation.


## LLM-59 correction: fresh intake scope and credential binding

The intake authority projection requires current trusted safety facts on every read:
policy hash and validated repository base must match the approved manifest, and all
requested models must remain allowed. Missing safety, unavailable facts or mismatches
deny projection. Restoring matching facts does not alter the approved reference; a
changed manifest still needs its own explicit approved revision. Existing intake
readback revalidates this authority before returning a mapping.

Authentication binds the request-local principal to the exact verified token
fingerprint. Every later permission check compares the current credential record
with that original binding, so rotation or revocation invalidates an in-flight
context even when identity, credential ID and capabilities stay unchanged. The
binding is excluded from wire/audit serialization and display; a deserialized plain
principal is not an authenticated context. Fresh authentication with a legitimately
rotated token establishes a new binding. No credential material is exposed.
