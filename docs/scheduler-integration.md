# LLM-49 scheduler integration

This is an explicitly invoked internal coordinator, not an enabled worker,
control endpoint, live dispatch service or parent acceptance/release. Both funding
paths remain disabled. The LLM-22 unattended pilot is still blocked by the
[unestablished provider controls](provider-funding-capabilities.md): exclusive
funding identification/selection, trusted exact-attempt/model/effort prospective
consumption (including in-flight/safe stop), reporting latency/uncertainty and
accounting granularity. Credits additionally lack verified balance/final-charge
semantics and enforceable finite spend controls. No probe, application credit use,
Railway provisioning or LLM-13 workflow is part of this child.

## Invocation and trusted boundaries

`application.scheduler.Scheduler` composes the existing PostgreSQL queue, lease,
authorization, account quota and credit stores, a durable boundary journal and the
LLM-10 runner interface. `claim(worker_id, attempt_id)` remains the existing atomic
singleton reservation. The trusted caller constructs an `ExecutionRequest` from
that exact claim and supplies separately validated `BoundaryEvidence`.
`dispatch(identity, request, evidence)` re-reads ownership/job data, binds the
attempt/role/model/effort/repository/base/budget/deadline and checks current
manifest authority, quality, funding and account quota. Credit requests validate
an existing hold if supplied; no new hold can be manufactured without bounds.

`QualityEvidence` is a trusted control-port decision bound to exact attempt,
scope/base/model/effort and a short validity window. It is not self-approval, a
review verdict or an authenticated founder interface. Missing, rejected, stale
or mismatched quality denies. Model classification/envelope and exceptional
approvals remain LLM-45's current-state checks; new child issue IDs do not inherit
authority. No public tool can write approvals or inject a trusted verifier here.
The caller still owns authenticated worktree/instruction/acceptance preparation;
DEV/CI/REV workflow and full containment remain separately authorized work.

The concrete `CodexAdapter.funding_assessment` is offline and returns LLM-48's
typed assessment. Every dispatch and continuation revalidates it, checks exact
attempt/model/effort/funding identity and freshness and rejects any unsupported
path. Literal-false capability fields and revalidation reject optimistic
`model_copy`/mock flags as well. There is no simulation/configuration bypass.
The guarded runner `start`/`resume` calls cannot be reached with current contracts;
the runner independently preserves its own funding denial.

Authorization is read again after the other control checks, never reused as a
cached bearer capability. Individual store operations retain their transactional
fencing/authority locks; the scheduler does not pretend a collection of separate
transactions is one atomic provider transaction. Any future positive funding path
requires reviewed atomic final-dispatch/continuation validity and worker controls,
not changing an input flag or accepting a mock result.

## Quota, pause and funding

The coordinator calls `PostgresQuotaStore.check_job` on the exact owned attempt.
That store enforces the singleton account's five-hour/weekly windows, fixed3%
reserve, all buckets, observation watermark, reset/refresh barriers, exact stop
latches and shared cross-job/restart state. LLM-46's decimal arithmetic includes
in-flight/request/granularity bounds and rejects equality at97%.

LLM-48 established no trusted bound source, so this coordinator passes **None**
for consumption; it never converts a timeout, historical mean, optimistic mock or
missing value into zero/trust. Thus even a fresh healthy observation cannot enable
dispatch. A previously recorded account reset barrier remains across jobs and
restart; passing time alone is insufficient. Real reserve arithmetic and resets
are tested with explicit synthetic policy fixtures, then the actual scheduler
boundary still denies funding. Such policy observations are not provider readiness.

Credit validation is additional to current authority, never a fallback for
subscription denial. LLM-47's default-off grants, balance/cap checks, immutable
holds and exact verified-stop settlement remain intact. This integration neither
reserves unsupported spend nor settles from unknown/estimated usage. Existing
liabilities are never released by a funding failure, timeout or disconnect.

## Durable dispatch, stop and recovery

Migration0009 adds append-only `orchestration.scheduler_events`, an attempt FK and
a unique dispatch observation per attempt. It records allowlisted metadata,
identity/fence, request digest (not instructions), decision rationale,
requested/reported model/effort, role/funding, quota decision, optional provider
checkpoint, boundary elapsed time, separately reported runner elapsed/outcome and
explicit unknown actual funding/consumption/deltas. A claimed successful provider
outcome cannot override a stop decision. UPDATE, DELETE
and TRUNCATE are rejected; downgrade refuses populated history. Explicit operator
migrations only, never startup. Isolated test-owner cleanup is transactional and
continues to require loopback `orchestrator_test`.

The durable dispatch observation is inserted before any possible provider submit;
competing requests serialize on the same execution slot. Identical replay returns
historical audit only and never resubmits; a changed request digest conflicts.
Unknown commit acknowledgement never permits blind retry. A denied claimed attempt
is retained for reconciliation, not automatically released or requeued. It consumes
the existing bounded attempt allocation; no polling loop repeatedly claims blocked
work. Pending approved jobs remain in PostgreSQL while the MacBook is offline.

`continue_owned` accepts only an exact request-bound handle whose persisted attempt
is running with that execution reference. Current gates are rechecked before
continuation; today's funding denial requests bounded interruption. Even a mock
reporting success/stop cannot convert a denied continuation to success or release
the slot. Confirmed result metadata/checkpoint is journaled; checkpoint content is
addressed by `scheduler-events/<event UUID>` and its JSON hash is bound in the lease
checkpoint. This is a durable DB artifact reference, not a fictional local file.

The immutable request deadline, maximum1800-second budget and local monotonic
cutoff bound gate waits and cancellation. Repeated calls and wall-clock changes
cannot renew a known cutoff. Interrupt and collection share remaining time;
control operations reserve cleanup time. Local adapter ownership is checked
independently, so a failed control read still interrupts only its owned handle.
Loss of persisted running state or execution-reference binding uses the same
bounded owned-handle interruption/collection path and retains reservations for
reconciliation. Local stop cannot prove that a mismatched persisted execution
stopped; stale ownership cannot freeze or release a newer reservation.
uncertain interruption freezes the attempt before waiting for stop confirmation.
If the hard deadline/control connection prevents final audit/checkpoint writes,
the existing reservation stays held and explicit reconciliation is required.
Timed-out attempts are not successful; final `timed_out` state requires exact stop
verification through the existing lease transaction. LLM-10 also enforces its own
process deadline/termination; this coordinator cannot claim a real-time OS bound.
Timed-out DB threads may still commit after an await deadline; no late return can
dispatch a turn, release a slot or extend the provider attempt.

`recover` never submits work. It freezes the exact lease and delegates to LLM-44's
trusted `StopVerifier`, matching execution reference, state version, checkpoint
ID/hash and fresh stop/worktree evidence. Missing/mismatched proof retains the
slot. Exact reconciliation replay returns history. Explicit eligible retry stays
within job/manifest allocation/expiry and creates a new UUID/lease/fence; every new
boundary must still check current authority and funding. Verified resume checks
the previous attempt's terminal proof and durable checkpoint against the same
job/repository/issue/role/base/worktree. It cannot inherit permission or execute today.

## Validation and limits

Real PostgreSQL + deterministic mock tests cover typed denial at actual dispatch
and continuation, stale/mismatched/optimistic funding, scope/effort/quality gates,
mid-check and in-flight revocation, expired/reset/stale/unknown quota, decimal
reserve and account barriers across jobs/restarts, pending offline jobs, unknown
control state, bounded stalled cancellation, exact stop/retry/resume/fence checks,
changed-request replay, competing durable intents and immutable audit history.
No test bypasses the scheduler gate to start a mock provider. In-flight fixtures
explicitly seed a synthetic existing lease/handle solely to exercise stopping.
Mocked lifecycle success is never live provider readiness.

The CLI remains disabled. No live verifier, worker activation, authenticated
quality/approval endpoint, hosted deployment or final parent regression/review is
claimed. Exact local/CI results and this child's head/base belong to the Linear/PR
handoff. Parent LLM-11 still needs its separate integrated acceptance and review;
LLM-22's unattended pilot blocker remains explicit.
