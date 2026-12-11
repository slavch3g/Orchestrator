# Codex subscription runner — LLM-10

**LLM-48 supersedes the earlier dispatch capability below.** Production start and
resume now return BLOCKED before provider startup for both subscription and
credits. Required funding selection and prospective consumption controls are
unestablished; [capability evidence and pilot blockers](provider-funding-capabilities.md).
The earlier live experiment remains historical evidence and must not be rerun
without separate explicit authorization. Other lifecycle controls remain dormant
and covered by a fake-transport-only test harness.

The explicitly invoked adapter uses official local Codex App Server JSON-RPC over
stdio, with the CLI's own ChatGPT login. It never reads/copies auth files or tokens.
Validated version: **0.176.0-alpha.10**. Other versions fail closed until validated.
No paid API, credit/reset operation, provider fallback, scheduler or worker startup
is implemented. The worker CLI remains disabled.

Official references checked 10 December 2026:

- [App Server](https://learn.chatgpt.com/docs/app-server)
- [Authentication](https://learn.chatgpt.com/docs/auth)
- [Non-interactive CLI](https://learn.chatgpt.com/docs/non-interactive-mode)
- [Permission profiles](https://learn.chatgpt.com/docs/permissions)

## Interface and scope

`CodexAdapter` exposes capabilities(), account_status(), quota_snapshot(), start(),
stream_events(), interrupt(), resume() and collect_result(). Provider-neutral
Pydantic envelopes live in domain/runner.py; transport/Codex details stay under
providers. No new dependency was needed.

ExecutionRequest binds a UUID attempt, role, LLM issue, exact Git base SHA, absolute
worktree, requested model/effort, instructions, aware deadline and bounded budget.
Repository identity is fixed to slavch3g/Orchestrator; actual Git HEAD must match.
REV/SUP are read-only. This request is not authorization: the future trusted control
service must bind manifest, scope, acceptance snapshot, lease and policy. Those
runtime gates remain LLM-11/13. No unattended batch is authorized here.

```python
handle = await adapter.start(request)
async for event in adapter.stream_events(handle):
    consume(event)  # lifecycle metadata, UTC, monotonic elapsed and remaining seconds
result = await adapter.collect_result(handle)
```

Identical requests/attempt IDs reuse one local handle; conflicting reuse fails.
One adapter instance owns one active model attempt. This is not a global/durable
scheduler; PostgreSQL slots, fencing and cross-restart idempotency are later work.

## Authentication, quota and isolation

The process environment preserves basic home/runtime/locale settings and strips
keys, alternate API routing and unrelated credentials. Only the CLI accesses its
official login store. account/read must report ChatGPT authentication; API-key,
unknown and other-provider auth cannot dispatch. Provider is forced to openai.
Requested model/effort must appear in model/list; no silent substitution. Reported
model/effort are separate audit fields; absent values remain unknown. Server
configuration reporting is not independent backend inference attestation.

Every dispatch reads all returned quota buckets and both primary/secondary windows.
Unknown/malformed windows, unknown included-usage/spend state, reached limits,
past resets, or any window at 97% used block dispatch. Client observations older
than 30 seconds are stale by default, checked monotonically again after setup.
In-flight notifications and monotonic refresh deadlines stop on restrictions.
Continuous item/unrelated events cannot postpone polling: the next refresh is
scheduled from the last read's dispatch time at min(poll interval, max age / 2),
checked before waiting and before accepting each event/output. Refresh and account
verification RPCs must finish before the prior sample's freshness expiry and the
attempt's interruption cutoff; late/missing replies fail closed.
Resets require a fresh read; no exhaustion experiment or credit redemption.
The server exposes no separate backend sampling timestamp: freshness means client
observation (conservatively aged from request dispatch, including RPC latency).
Concurrent interactive use/telemetry granularity prevent an exact reserve
guarantee. Aggregate batch budgets and global quota policy remain later work.

This CLI alpha rejects legacy readOnly.access despite its stable generated schema.
The adapter uses the documented beta named-profile interface with explicit opt-in.
Invocation-local profiles deny root reads, permit minimal runtime paths/worktree,
deny env files, disable command network and preserve protected metadata paths.
No global config change. Availability, selected profile, provider, approval policy
and cwd are checked; there is no full-access fallback. Server-initiated approval,
auth and tool requests are denied, never auto-approved. Account notifications are
verified by fresh reads and an ephemeral identity fingerprint that is never logged.

Profiles govern local commands. Connectors, MCP servers, hooks, browsers and Codex
service networking have separate controls. Review trusted CLI configuration before
unattended activation; worker/control tickets must enforce those surfaces, scoped
credentials and stronger process isolation. This adapter is not a complete hostile
code containment boundary.

## Time, outcomes and recovery

Elapsed execution uses a local monotonic clock; UTC start/end/deadline are audit
fields. Effective deadline is min(caller deadline, start + budget), maximum 1800s.
Startup/tools/cleanup consume that budget. Agents receive deadline, remaining time,
attempt/role/issue and checkpoint instructions. Stream events carry monotonic
remaining seconds and a warning at five minutes remaining for a 30-minute attempt
(proportional for shorter runs). No extra model tokens estimate time.

Cleanup time is reserved inside the hard budget. Interruption leaves a final
termination reserve; TERM, KILL and confirmation use the attempt's same absolute
monotonic deadline. Expired cleanup sends an immediate emergency kill without a
fresh wait budget. A stalled transport close cannot extend the attempt's wait.
Scheduling/OS delays can still cause overrun: deadline_overrun_seconds reports the
measured excess, and late completion cannot be reported as success. An unconfirmed
stop remains interrupted and blocks the slot. This is a cooperative local process
deadline, not a real-time OS guarantee.

turn/start acknowledges dispatch
before activation; graceful cancellation waits for the actual turn/started event.
The adapter checks matching terminal status, terminates its owned process group,
and confirms stop. A parent exit alone is insufficient. Unconfirmed termination
or an unacknowledged turn blocks further dispatch and requires reconciliation.
Escaped/detached descendants still need the later worker's containment/reconciliation.

Results distinguish success, failed, timed_out, cancelled, interrupted and blocked.
Success needs a completed provider turn and valid AgentPayload(status=completed).
Checkpoint/incomplete/malformed/failed output cannot succeed. Raw provider logs,
messages, backend errors and stderr are not retained in lifecycle evidence.
Agent payload/evidence remain untrusted; never pass secrets, and sanitize before
any durable publication.

Checkpoints bind issue/role, repository/base/worktree, attempt, official thread/turn
IDs, UTC observation, stop confirmation and reconciliation requirement. Serialize
with model_dump_json; partial source files stay in the worktree. Recovery calls
official thread/resume with a new bounded attempt ID. Another issue or REV cannot
reuse a DEV session; active sessions are denied. reconciled=True is a trusted
caller's acknowledgment of verified process/worktree state, not an agent override.
Within an adapter, reconciliation must match the exact stored unresolved checkpoint
(attempt, thread, turn and scope), confirm its owned process group stopped, and
confirm its execution task ended. An older successful checkpoint cannot clear a
later unsafe stop. An unconfirmed probe or a stop without a checkpoint stays
blocked; it needs external reconciliation before using a new adapter. Across
adapter restarts, the trusted caller must verify the serialized process/worktree
evidence; the checkpoint itself is not proof of reconciliation.
Durable storage and lease fencing remain later issues.

## Explicit live validation

Use the validated CLI and its official ChatGPT login; codex login status confirms
the mode. Never add an API key, copy auth files or alter global configuration.

```sh
uv run --locked python -m orchestrator.providers.codex_smoke \
  --model gpt-6.1-sol --reasoning low --report .local/llm10/live-smoke.json
```

This spends small subscription quota on synthetic tasks in its own temporary Git
repository: structured success, memory across a fresh server, cancellation, bounded
sleep timeout and recovery from a serialized timeout checkpoint. Each completed
stage is preserved; unconfirmed safety stops continuation. Synthetic history may
remain in Codex's official session store. CI never invokes this module or receives
model credentials; fake-RPC and local fake-process tests cover repeatable failures.
See [capability evidence](llm-10-capabilities.md) for observations and limitations.
