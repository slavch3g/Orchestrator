# Subscription quota policy — LLM-46

The internal deterministic policy consumes LLM-10 QuotaSnapshot telemetry and
explicit trusted consumption bounds. It returns dispatch (quota eligible), pause,
defer or stop. It never calls a provider, claims a job, starts/stops a process,
releases a reservation, authorizes a task or switches funding. Worker and live
control/dispatch endpoints remain disabled. LLM-49 must compose these snapshots
with current authorization, fencing, deadlines and provider capability checks.

## Windows, freshness and reserve

Every reported bucket must contain exactly a primary five-hour window (300 minutes)
and a secondary weekly window (10,080 minutes); codex must be present. All buckets
are checked, with duplicate, missing, unknown-duration or inconsistent resets denied.
Reset timestamps must follow observation, fit the declared duration and remain in
the future. A passed reset requires a new sample, never an assumed zero usage.

Telemetry must be complete, ordinary included usage explicitly available, and free
of provider restrictions. Observations must be at most 30 seconds old, not from the
future and not older than the persisted observation watermark. Invalid runtime
values, unknown telemetry or unavailable control data fail closed. No clock-skew
allowance silently makes future observations valid.

For **each window**, require:

    used + unobserved in-flight upper bound + requested upper bound + granularity < 97%

The 3% interactive reserve is fixed. Equality denies. Decimal arithmetic over the
reported decimal values avoids a floating-point boundary bypass. Each bound is a
finite non-negative percentage-point value; no absent/unknown bound becomes zero.
Explicit zero is appropriate only when the trusted caller can verify that upper
bound. Unknown estimates or telemetry precision deny eligibility. LLM-10 does not
currently report trustworthy prospective consumption/granularity bounds; this
library requires them from a validated future control policy and supplies no
optimistic defaults or claim that unattended operation is currently supported.
The requested bound must cover work through the next check **and bounded safe
stop/checkpoint**, including in-flight usage and telemetry lag not already observed.

## Pause, stop and resume

Quota loss before dispatch yields pause; during an owned attempt it yields stop
with reconciliation_required. The reset eligibility is the latest reset among
blocked windows. Known eligibility survives unknown/stale observations. Rechecks
before that time stay paused; after it they still require fresh post-barrier data.
Unavailability also establishes a refresh barrier. A timer or a persisted old
successful decision never grants authority after restart.

A held reservation causes defer. A reconciling attempt causes stop. A stop latch
binds its exact attempt UUID/fence and survives restart and job-only checks; healthy
quota cannot clear it while the unresolved attempt still owns the slot. Only
existing verified-stop/checkpoint reconciliation and release/new attempt can retire
that latch. Quota policy never writes job/attempt lifecycle state or releases slots.
Typed stop is a request for future bounded cleanup, not evidence that a process
has physically stopped. Unknown stop remains reserved under LLM-44 rules.

## Persistent state and trusted boundary

Migration 0006 adds orchestration.quota_states: per-job version, attempt/fence,
latest decision, reason, observation watermark, refresh/reset eligibility and
expiry. SQL guards prevent DELETE/TRUNCATE, enforce monotonic versions, and prevent
clearing an exact unresolved stop latch. Downgrade refuses populated pause history.
The existing disposable-test owner-only transactional cleanup now covers this table
as well; it is restricted to the guarded loopback orchestrator_test database.
There is no runtime bypass flag. Schema owners/admins remain trusted DDL operators.

PostgresQuotaStore.check_job locks the singleton slot before reading/locking the
job and pause state. It derives state/deadlines from persisted records, validates
an active caller's exact identity/fence, serializes state versions and rechecks DB
time after the write. Late eligibility is replaced by a denial before returning.
Connection loss/unknown commit ACK raises QuotaUnavailable; no permission or release
is returned. Restart callers must perform a new assessment, not dispatch from
get_state. Returned validity timestamps are audit bounds, not bearer capabilities.
No cached decision replaces a current authorization/lease/provider check.

Funding remains subscription-only with metered_fallback=False on every decision.
A supervised developer's separately authorized manual Codex credits do not enable
autonomous paid dispatch. LLM-47 credit permissions, paid usage ledgers, live probes
and later scheduler/worker integration are outside this issue.

## Validation

make check and make test run strict typing/lint/format, deterministic telemetry and
clock fixtures, actual isolated PostgreSQL and full migration parity/round-trip.
Cases cover five-hour/weekly reserve and exhaustion, rounding/granularity and
in-flight bounds, freshness/reset/unknown/malformed data, multiple buckets,
out-of-order observations, persistent barriers, separate-process restart, competing
reservations, stale owners, exact verified retry, stop-latch erasure/reset attacks,
late writes, DB disconnect/commit ambiguity and downgrade safety. No live provider
or paid model request is used by these tests.
