# Railway readiness — LLM-15, 11 December 2026

No resource was deployed, provisioned, reconfigured or activated during this work.
Read-only project inventory still shows no accessible Orchestrator project. No
unrelated service, database, variable or deployment was inspected. Existing Hobby
and $5 email-alert context is not current billing verification, a spending cap or
permission to provision. LEFT, Fiezy and main remain untouched.

## Current evidence and remaining prerequisites

| Capability | Observed state | Required before deployment/activation |
| --- | --- | --- |
| Orchestrator Railway access | No accessible project in connected inventory | Founder select the correct workspace/project and grant scoped access; creation requires separate approval. |
| Private PostgreSQL | Code rejects public hosted DSNs; real hosted networking unverified | Orchestrator-only service/volume, private internal URL, no public TCP proxy, least-privilege app role, operator migration role and tested backup/restore. |
| Authenticated control API | Explicit factory and scoped command tests pass; production assembly/OAuth unverified | Reviewed production composition/start command, HTTPS/domain/proxy trust, real owner identity/credential records and current trusted safety ports. Local CLI is liveness-only and loopback. |
| Worker connectivity | Outbound HTTPS library tested with mocks; worker CLI disabled | Separate authenticated worker identity, TLS/reconnect/cancellation/verified-stop test against the actual hosted endpoint. No database credential on the worker. |
| Codex compatibility | Previously validated 0.176.0-alpha.10; observed installed 0.177.0-alpha.2.1 | Founder choose isolated validated pin or authorize fresh compatibility/auth/quota validation. No automatic CLI replacement, provider probe or paid fallback. |
| Linear/GitHub write transports | Typed scoped ports; no live activation | Separately approved project/repository credentials, serialized current-authority/CAS implementation, exact-SHA review/merge gates, explicit manifest refresh/recovery and audited rollback/checkpoints. |
| Scheduler/control composition | Unified schema and guarded contracts tested; dispatch disabled | Reviewed trusted approval-ledger/safety composition, one active attempt, fresh quota reserve and confirmed stop evidence. Approval metadata alone is not executable authorization. |
| Budget | Current account usage/remaining credit unknown | Founder choose Orchestrator resource limits, monthly budget and alerts; never alter shared workspace controls affecting Fiezy without separate explicit approval. |

## Exact founder actions

1. Identify the deployment candidate after independent exact-head/base REV, CI and
   authorized parent integration/cleanup. Ordinary integration follows existing
   REV/control authority; this DEV never self-merges. Code integration does not
   grant deployment permission.
2. Select an existing Orchestrator project/environment and grant the connector the
   minimum needed access. If absent, explicitly authorize creation of only a named
   Orchestrator project, control service and private PostgreSQL/volume, with region,
   retention/backups, resource ceilings and an approved monthly budget. No Pro upgrade
   or Railway Agent use is assumed.
3. Approve a specific deployment commit and a reviewed production composition/start
   command. The existing factory needs trusted auth/safety providers; the local CLI
   must not be used as a public approval API. Missing production wiring or owner OAuth/
   custom MCP validation may require separately scoped implementation/verification.
4. Install owner/worker and narrowly scoped Linear/GitHub credentials through the
   approved Railway secret controls and worker OS credential store. Bind owner identity,
   issuer/audience/scopes, worker UUID, expiry and rotation; separate human authorization
   from worker/read capabilities. **Never send secrets in chat, Linear, source or logs.**
5. Approve and verify private DB configuration: only server-side internal connection,
   no external raw DB proxy, least-privilege roles, explicit migrations to the unified
   head and disposable restore verification. Public API is HTTPS; DB is private.
6. Choose the supported Codex version and explicitly authorize any live compatibility/
   account/quota check. Preserve subscription-only routing, zero incremental API budget,
   fresh rolling-window telemetry and the 3% reserve; unknown telemetry pauses work.
7. Separately authorize the actual deployment/readiness experiment, then validate
   authenticated owner/worker connectivity, denied scopes/replays, cancellation and
   confirmed process stop. Keep integrations and execution disabled until this passes.
8. Grant a distinct activation/pilot authorization naming the exact manifest revision,
   acceptance snapshots, repository/base, model/permission envelope, task/attempt limits,
   time window and budget. No unattended execution follows from this report.

Railway services in one project/environment can communicate by internal DNS without
public port exposure. A public TCP proxy is an additional exposure mechanism and
must be absent for this database. [Private networking](https://docs.railway.com/networking/private-networking),
[TCP proxy](https://docs.railway.com/networking/tcp-proxy).

## Infrastructure estimate — illustrative, not a quote or spending authorization

Official rates checked 11 Dec 2026: RAM $10/GB-month, CPU $20/vCPU-month,
volume $0.15/GB-month and egress $0.05/GB. Hobby has a $5 monthly minimum credited
against usage, not an additional $5 on top of that usage. [Pricing](https://docs.railway.com/pricing),
[billing](https://docs.railway.com/pricing/understanding-your-bill).

| Assumed combined control + DB averages | RAM | CPU | Volume | Egress/month | Estimated resource usage/month |
| --- | --- | --- | --- | --- | --- |
| Small pilot | 0.75 GB | 0.05 vCPU | 1 GB | 1 GB | $8.70 |
| Headroom example | 1.5 GB | 0.10 vCPU | 5 GB | 5 GB | $18.00 |

Formula: `10 × RAM_GB + 20 × average_vCPU + 0.15 × volume_GB + 0.05 × egress_GB`.
These are unmeasured scenarios. Actual allocation, traffic, backups, growth and taxes
can differ. Other projects' usage and remaining included credit are unknown; this is
an Orchestrator resource estimate, not the total workspace bill. AI usage and any
future hosted-agent charges are separate; none are initiated here. Founder must
confirm plan, limits and billing scope before approving infrastructure.
