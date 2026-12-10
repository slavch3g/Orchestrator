# LLM-10 capability validation

Date: 10 December 2026. Authorized issue: [LLM-10](https://linear.app/ai-reference-library/issue/LLM-10/030-build-codex-subscription-backed-runner-adapter).
Tested implementation: `a4b34edde91140040187bc0b5cffb87281ed61df`.
Only sanitized synthetic evidence is recorded here; no credentials/transcripts.

## Installed interface and live observations

- CLI: `codex-cli 0.176.0-alpha.10`, bundled with the installed VS Code extension.
  Its generated stable/experimental schemas and official documentation were read.
- Official login status and account/read both identified **ChatGPT Plus**. No API
  key/login-store scraping, auth copying, credit purchase/reset or paid fallback.
- model/list returned available models and supported reasoning settings. The live
  probes requested gpt-6.1-sol / low; thread/start and thread/resume reported those
  same settings. These are server-reported configurations, not backend attestations.
- Both quota windows/reset times were visible. At **13:06:06.876987 UTC**:
  primary 88% used / 300 minutes, reset **15:39:56 UTC**; secondary 92% used /
  10080 minutes, reset **11 December 09:00:25 UTC**. ordinaryUsageAllowed=true,
  spendControlReached=false. These are historical observations, not current
  headroom guarantees. New attempts must refresh telemetry and honor the reserve.
- Named read/write permission profiles were available and accepted. The library
  guards profile/provider/approval/cwd selection; source/env/credential boundaries
  and remaining worker limitations are described in [the runner guide](codex-runner.md).

## Real app-server sequence on the committed implementation

Synthetic disposable Git repository; five sequential attempts, no concurrent
dispatch. Each result had monotonic duration, UTC audit timestamps and a unique
attempt UUID. All process stops were confirmed; no reconciliation flags remained.

| Probe | Attempt UUID | Outcome | Measured seconds |
| --- | --- | --- | ---: |
| Structured result | c66e339a-7e7a-446c-aab8-811917fbfe12 | succeeded | 5.983333 |
| Fresh-server memory/session resume | b41b3ad6-7bac-4d72-8210-7256bb1e5ed3 | succeeded | 5.734270 |
| Actual-start cancellation | 9a294ad8-87fb-4942-b552-ac9ed8a915df | cancelled | 1.809411 |
| In-flight sleep under 12-second hard budget | aea8ddcd-c980-410f-b1e5-fecc9c0954f9 | timed_out | 10.835062 |
| Serialized timeout-checkpoint recovery, new server/attempt | 5a4f2ee5-ef48-4a95-bf5a-eef300d9f1e9 | succeeded | 5.453354 |

The sequence ran from 13:06:06.930527 to 13:06:36.749821 UTC. Resume retained a
synthetic marker without supplying it in the second prompt. The timed attempt
actually started /bin/sleep 20 and was interrupted within its 12-second budget;
cleanup time was reserved inside that budget. A JSON-serialized timeout checkpoint
was loaded into a new adapter/server and completed a new bounded recovery attempt.
The timed-out result stayed timed_out, never retrospectively changed to success.
Full sanitized envelopes are in ignored `.local/llm10/live-smoke-a4b34ed.json`.

Plain `codex exec --json --output-schema --ephemeral` was separately validated
with user config ignored and the same restrictive profile. It exited 0 in
**5.027757 seconds**, with thread.started, turn.started, item.completed and
turn.completed events and valid synthetic structured output. Its selected JSON
events did not expose actual model/effort: reported fields remain unknown rather
than copied from requested gpt-6.1-sol / low. This path is not an adapter fallback;
app-server is required for account/quota/cancellation control.

## Live-discovered failure cases retained in verification

The first request safely failed because this alpha rejects legacy readOnly.access,
despite its stable generated schema. Official beta named profiles replaced it;
the CLI also requires an invocation-local default_permissions when defining them.
No full-access fallback or user-config mutation was used.

Initial account notifications must be compared with a fresh account read, not
mistaken for a changed principal. A real principal change still blocks execution.
Cancellation immediately after turn/start initially returned no active turn to
interrupt: dispatch acknowledgment precedes actual activation. Earlier runs
stopped their processes and required reconciliation. Read-only thread status
confirmed those owned turns persisted as interrupted. Waiting for the actual
turn/started notification resolved the race; final interrupt responses and terminal
events were confirmed. These failures and corrections are covered by deterministic
tests; no blind retries or deliberate quota exhaustion.

## Initial implementation checks (before independent REV)

- `make test`: **51 passed**, including the unchanged real PostgreSQL integration.
- `make test-unit`: **50 passed**. Mock RPC/local fake-process coverage includes
  success, provider/output failure, timeout, cancellation, stale/unknown/reset/
  reserve/multi-bucket quota, in-flight revocation, account change, unknown model
  metadata, model reroute denial, deadline/UTC adjustment, stable IDs, session
  recovery, cross-role/issue rejection, protocol/approval denial and process stop.
- `make check`: Ruff lint/format and strict mypy pass (29 source files).
- Alembic parity: no new operations; `uv pip check`: all installed packages compatible.
  Dependencies/lockfile unchanged.
- Independent fresh clone/environment: all 51 tests and lint/format/types passed,
  no `.env`, explicit disposable test URL, clean worktree.
- [Implementation CI](https://github.com/slavch3g/Orchestrator/actions/runs/48552535048):
  quality, tests (3.12.16) and tests (3.15) succeeded. Final documentation-head CI
  and exact PR head/base are recorded in the PR and Linear handoff.

CI invokes no real Codex/model task and receives no model credential.

## Boundaries and handoff

Live necessary runner capabilities passed on this MacBook/version; no additional
founder decision is required to hand off for independent REV. This is not permission
to run M2/nightly work: global scope/leases/budgets, trusted worker/tool/credential
containment and end-to-end pilot gates remain their separate issues. Backend
sampling time is unavailable; fresh client receipts and reserve margins cannot
guarantee an exact remaining quota. Unknown/stale/restricted data blocks dispatch.
Other CLI versions/platforms require validation; no automatic upgrade/fallback.

Branching/CI/docs now use develop for validated issue PRs, founder-approved main
releases, optional protection and mandatory CI/REV/authorization. Verified LLM-8
post-merge cleanup is recorded on that issue. Automatic source deletion was
disabled/read back so permanent develop survives a release; the merging agent
performs exact verified remote/local cleanup. Active work/permanent branches remain.

Original estimates remain DEV 90 / REV 25 minutes. Actual DEV start was measured
at 12:23:19 UTC; final duration/variance is recorded in Linear at handoff. DEV model
metadata was gpt-6.1-sol / xhigh; planned High was not overwritten. Probe timings
are test measurements within that DEV attempt, not added twice. Independent REV
had not run at that initial handoff. No merge, Railway resource/deployment, paid
API or later issue work.

## Independent REV correction 1 — 10 December 2026

Independent REV returned Changes Required on `00c2e6e` with four findings. The
separate measured DEV correction attempt is `LLM-10-DEV-20261210-02`; its timing,
exact corrected SHA and CI links are recorded in Linear and PR #2. The original
estimates and all prior attempt/review evidence remain intact.

- Quota reads now follow an absolute monotonic refresh schedule, checked even
  during continuous events and before output acceptance. Refresh/account RPCs
  are bounded by the previous sample's expiry and attempt interruption cutoff.
  Synthetic event floods cover silent included-usage revocation and reserve
  crossing for both matching items and unrelated-thread events. Boundary-arrival
  and late-refresh tests cover freshness races without real subscription calls.
- Reconciliation binds the exact unresolved checkpoint/attempt/turn to its owned
  transport and verifies both process stop and execution-task completion. Tests
  reject successful A's checkpoint after unsafe B, reject unconfirmed B and altered
  turn/attempt IDs, then allow precisely B after verified stop. An unconfirmed
  capability probe also stays blocked when an old checkpoint is acknowledged.
- Interrupt and process cleanup share the attempt's absolute monotonic deadline,
  with final termination time reserved. No unconditional two-second wait remains.
  A fake clock/process proves zero waiting when expired and no fresh allowance
  with only 0.15 seconds left. Stalled interrupt/close tests enforce a 0.15-second
  attempt with 0.05-second scheduling tolerance. Measured overrun is explicit;
  simulated late cleanup cannot return success and uncertain stop blocks dispatch.
- Workflow instructions distinguish authorized, CI-checked and independently
  reviewed issue integration into develop from founder-approved main releases.

Final local correction checks: `make test` **63 passed** (including real isolated
PostgreSQL), `make check` passed Ruff, formatting and strict mypy. Twelve added
regression cases; existing functionality tests remain passing. GitHub CI runs the
same checks on Python 3.12.16 and 3.15; exact results belong to the PR/Linear handoff.
No additional live subscription probes were run for this correction; the live
observations above apply to the explicitly identified earlier implementation.
Corrected behavior is validated with deterministic mocks/local fake processes.
Re-review of the corrected SHA remains required; DEV has not approved or merged it.
