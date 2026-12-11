# LLM-48 funding capability evidence — 11 December 2026

Both subscription and purchased-credit **application dispatch remain disabled**.
LLM-48 establishes fail-closed behavior, not unattended pilot readiness. No live
provider probes, credit consumption, account changes, scraping, reset redemption
or API fallback were used. The supervised DEV session's funding authorization
does not enable application dispatch.

## Evidence and applicability

Inspected the LLM-10 implementation and [recorded observations](llm-10-capabilities.md),
its retained generated schemas for Codex CLI **0.176.0-alpha.10**, and the official
[App Server protocol](https://learn.chatgpt.com/docs/app-server),
[authentication](https://learn.chatgpt.com/docs/auth) and
[pricing](https://learn.chatgpt.com/docs/pricing) documentation on 11 December 2026.
No installed interface or account was queried anew. Documentation describes
interfaces; historical Plus observations establish only that those fields were
returned on the recorded date/account/version. Neither is fresh dispatch evidence.
Retained schemas live in ignored `.local/codex-schema/v2`; sanitized inspection
and validation logs are in `.local/llm48`. No private transcripts or credentials
are committed.

| Required control | Subscription | Purchased credits |
| --- | --- | --- |
| Authentication identification | `account/read` distinguishes ChatGPT from API key; LLM-10 observed Plus | ChatGPT authentication alone does not distinguish included usage from purchased credits |
| Enforceable per-attempt funding selection | Not established; login and `ordinaryUsageAllowed` do not prove exclusive included funding | Not established; no verified credit-only selector or enforced finite attempt ceiling |
| Account quota/reset observation | `account/rateLimits/read` exposes bucket percentages, duration and reset; LLM-10 observed 300/10080-minute windows | Quota windows are not a verified purchased-credit accounting ledger |
| Prospective upper bound for exact attempt/model/effort | Unsupported by inspected evidence, including in-flight use through safe stop | Unsupported by inspected evidence, including in-flight spend through safe stop |
| Reporting latency and uncertainty | No verified maximum backend sampling/reporting lag or unreported-consumption bound | No verified balance/final-charge lag or external-spend uncertainty bound |
| Accounting granularity | Integer `usedPercent` is a wire representation; rounding/error bound not established | Optional balance string has no verified unit/rounding/settlement contract for this integration |
| Usage reporting | Thread token notifications and account activity are retrospective; not prospective quota bounds | Credit/USD estimates and optional native usage are not verified final per-attempt purchased-credit debits |
| Readiness | Disabled; blocks unattended subscription pilot | Disabled independently; credit permission cannot override capability gaps |

The protocol's nullable primary/secondary windows are not guaranteed five-hour and
weekly telemetry for every account. Assessment requires all returned buckets to
contain those exact durations; absent, malformed, duplicate or reset-expired data
is rejected. Client observation freshness does not establish backend sampling age.
No reset-mode or rolling-window semantics beyond the recorded/provider fields
are independently attested. Concurrent interactive activity remains unbounded.

`CreditsSnapshot` contains `hasCredits`, `unlimited` and optional string `balance`.
These do not verify purchased-vs-included provenance, charging units, a funding
selector, finality or a pre-dispatch cap. Retained `ThreadUsage` explicitly names
estimated credit/USD fields; native USD usage is optional. Thread token counters
are not a conversion contract to quota percentage or charged purchased credits.
Public pricing/task ranges depend on task/model/context and are not upper bounds.
Neither a timeout, historical average, guessed percentage nor assumed zero is
accepted. Speed settings may affect consumption; no bound is inferred from them.

## Typed contract and fail-closed behavior

`FundingCapabilityReport` reports each path independently, with protocol-presence
flags, inspected version, evidence date and provenance. Those dates describe
inspection, not observation freshness. Unestablished controls and dispatch are
literal false fields; an input flag or founder credit switch cannot enable them.
`CapabilityReport.funding` exposes this report alongside the older LLM-10 fields;
authentication/quota flags alone must never be treated as readiness.

`ExecutionRequest.funding_mode` defaults to subscription and can explicitly request
credits solely to receive the same typed denial. `FundingAssessment` binds the
funding path, exact attempt UUID, model and reasoning to specific gaps. The
production adapter checks before opening the provider and before thread/turn
creation; resume uses the same gate. `ExecutionResult` returns BLOCKED with
`funding_capability_gap`, its assessment, and unknown actual funding usage. No
metered implementation or configurable production bypass exists.

The offline `parse_usage_activity` normalizer returns `FundingUsageReport` from
already-received official activity. Missing/malformed counts remain unknown;
reported zero remains zero. Estimated credits and native USD stay distinct and
cannot be attributed to an attempt, identified as a funding mode, marked final
or used to settle the credit ledger. It performs no provider read.

Optional telemetry and `ConsumptionBoundClaim` inputs to the offline assessor
improve diagnostics only. Monotonic age and observation timestamp must each be
under 30 seconds; exact expiry, missing/invalid windows, funding mismatch and
revocation remain denials. Claims bind attempt/model/reasoning/funding, observation
and expiry. Even a fresh exact match with provider-looking provenance is rejected:
there is no supported trusted bound verifier. No accepted bound is passed to the
LLM-46 policy or LLM-47 ledger. Those internal accounting/authorization contracts
remain inert and are not provider evidence. Current authority, leases, revocation
and quota gates must still compose at future separately authorized integration;
this capability report cannot serve as cached permission or stop evidence.

The existing LLM-10 lifecycle regressions use an explicit fake-transport-only test
harness beneath the new gate to preserve cancellation, refresh/revocation,
deadline and reconciliation coverage. Separate tests invoke the production
adapter and prove both funding paths/start/resume cannot open the provider.

## Pilot blocker and validation boundary

Unattended subscription execution requires trustworthy funding isolation,
prospective conservative consumption and in-flight bounds for the exact authorized
attempt/model/effort (and any consumption-affecting settings), plus accounting
granularity and bounded reporting latency/uncertainty. These remain unestablished.
Credit dispatch additionally needs verified balance units, final attributable
charges and enforceable finite spend controls. No future enablement is implied by
passing mock tests or by LLM-48 completion. Any new provider validation or activation
needs its own explicit authorization; worker dispatch stays disabled.

Deterministic validation covers independent path reports, missing/stale/unknown
telemetry, exact window shapes, missing/untrusted/stale/mismatched bound claims,
funding mismatch, unknown usage, revocation and production start/resume denial.
Full PostgreSQL regression/migration parity and quality checks are recorded in the
issue/PR handoff on the exact candidate; there is no new migration/dependency.
