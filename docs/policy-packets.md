# Pinned engineering policy and task packets — LLM-56

`orchestrator.policies/playbook-6.json` is the source-controlled Orchestrator-only
engineering policy snapshot, reconciled with approved Playbook revision6 on
11 December 2026. Its mandatory contracts and reviewed catalog hash are checked
independently of task text. Revision5's completion gate and revision6's file-first
diagnostics are included in both DEV and independent REV packets. Changing policy
requires an intentional reviewed source change and new catalog hash; supplying a
different hash does not approve different content.

## Binding and compilation

1. Trusted control code loads `load_policy()`. `validate_policy` rejects missing,
   malformed, conflicting or weakened content, including constructed/copied objects.
   Frozen typed contracts use tuples; every compiler boundary revalidates input.
2. Before approval, the manifest's existing `policy_revision` must contain
   `policy.manifest_reference`: `playbook-6@<canonical SHA-256>`. The immutable
   approved manifest also requires the distinct `routing_configuration_hash`.
   Both immutable pins participate in its canonical hash; neither replaces the other.
   No schema migration or historical approval rewrite occurs.
   `pin_batch(manifest, policy)` derives batch ID, revision/hash and policy
   revision/hash; it never creates approval. Persist/reuse this pin with the batch
   and provide it, including the routing hash, on every `PacketAttempt`. Plain historical policy strings such
   as `3` cannot compile new packets; historical records are not rewritten.
3. Before approval, construct `TaskSnapshot` with exact issue, scope, acceptance,
   supervised/autonomous mode, topology and risk. Set manifest task `scope` to that
   exact scope and `scope_hash` to `TaskSnapshot.digest`. The hash covers the whole
   snapshot, including classification and acceptance. Mutable Linear text is task
   data, never replacement scope or authority.
4. `compile_packet(policy, manifest, claim, attempt, task, now)` validates exact
   manifest/pin, job/attempt/role/model/effort and snapshot binding. The existing
   pure authorization evaluator checks model, task and attempt windows/allowances.
   Deadline and budget cannot exceed the original claim or approved bounds.
   Legacy correction round equals attempt number minus one. LLM-61 may supply the
   shared persisted lifecycle round explicitly; it must match the attempt packet
   and is checked against durable state before preparation and registration.
   Both paths allow at most three after initial; no per-role counter multiplication.
   Recompilation never refreshes the original claim's time allowance.
5. REV requires read-only source access, exact head/base `ReviewTarget`, and
   different implementation/reviewer attempt and session IDs. DEV cannot attach a
   review target. Session identity is trusted control input; this library does not
   authenticate sessions or establish independence from agent-provided UUIDs. The
   caller must bind actual runner session records.

`TaskPacket.render()` serializes fixed common engineering rules, separate role
instructions, exact context and dedicated `task_data`. Unrecognized instruction or
approval fields are rejected; changed task data fails the approved hash. Task JSON
cannot replace literal-false authority/funding fields or trusted policy slots.
This is not semantic prompt-injection detection: task prose remains untrusted even
when JSON-escaped. Runtime deterministic gates enforce permissions and cost controls.

After storage or transport, callers must use `verify_packet` with the original
trusted policy/manifest/claim/attempt/task inputs. It reconstructs the packet,
rejects changed rules or context despite an unchanged pin, and checks current
bounded eligibility and observation expiry. Pydantic deserialization alone is
not packet authentication. Actual current revocation/session checks remain external.

## Current boundary and restricted pilot

The compiler prepares packets only. It performs no provider call, database write,
approval, claim, dispatch, merge or cleanup. Execution/merge authority fields are
always false. Manifest and authorization snapshots cannot prove current persisted
revocation state: callers must recheck the current authorization store, lease,
quota, quality and funding on every dispatch/continuation. The returned
`authorization_snapshot_valid_until` is a bounded audit observation, distinct from
the attempt deadline and never a bearer capability.

Both application funding paths remain disabled. Packets support subscription-mode
constraints, $0 incremental API budget, credits OFF and no paid fallback. This does
not enable subscription dispatch or bypass the fixed3% reserve, fresh account-wide
telemetry, conservative bounds or exact stop proof. Manual supervised developer
credits do not grant runtime funding authority. LLM-22 unattended pilot stays blocked.

Autonomous preparation accepts only flat low-risk Orchestrator tasks. Nested,
elevated-risk and Max/Ultra tasks reject even if listed in a manifest; no flattening,
classification change or silent effort downgrade. Supervised nested work remains
supported. Autonomous nested orchestration (LLM-74), generalized onboarding, token
optimization (LLM-78), worktree lifecycle (LLM-58), correction state machine and
actual integration execution remain separately scoped work.

LLM-58 supplies the separately reviewed [owned worktree/handoff boundary](worktree-handoffs.md)
for actual adapter/session and DEV-candidate provenance. The pure compiler still
does not authenticate UUIDs or grant execution; downstream control checks remain.

## Procedure and branch reconciliation

Both roles receive the same nine mutually exclusive Agent phase instructions,
separate measured attempt logging, original estimate preservation, explicit
unknowns, file-first diagnostics, bounded deadlines/corrections and no inherited
issue authority. DEV ends In Review+Succeeded and stops for independent REV. After
an authorized merge use In Progress+Clean-up until exact local and remote source
cleanup is verified/logged; then Done and clear phase together, preserving roadmap
labels. Incomplete cleanup never counts as Done.

LLM-11 integrated at ea2754eb0296a6d8510f5616fc6342f3952e6f8c. Current authorized
LLM-13 child route: `llm-56-policy-packets` -> `llm-13-orchestration`. Parent targets
develop only after separately authorized remaining children, full regression and
independent review. CI adds only this child, preserves all existing LLM-11 routes,
rejects other LLM-13 children and retains PR edited/default events, read-only token
and full checks. Route allowance is never execution or merge authority.

The concurrent LLM-15 lane has separate CI routing edits and migration0059 work.
This child changes no migrations, settings, provider or integration code and does
not edit that lane. Eventual integration must preserve the union of separately
reviewed LLM-11/13/15 routes; target reconciliation requires fresh CI/review. The
primary isolated issue branch and primary test database are used here; the
right-hand worktree and its test configuration remain untouched.

Deterministic tests cover catalog/pin integrity, roles, deadline/manifest/acceptance
binding, missing/weakened/conflicting policy, external overrides, pilot rejection,
procedure instructions and route fixtures. Full PostgreSQL migration parity remains
in regression despite this child introducing no schema changes.


## LLM-13 integration correction A

Historical manifest JSON without `routing_configuration_hash` retains its original
canonical digest when read. Approval, authorization, packet preparation and routing
fail closed for these legacy snapshots; no automatic conversion, default routing
pin or permission migration exists. A founder-approved advancing revision is
required. Unknown Engineering Playbook references also deny.

Persisted packet/claim validity and current authority use the database authority's
UTC domain. Worktree preparation converts its remaining allowance into the original
local monotonic cutoff; subsequent checks take the minimum of that cutoff and
current database expiry. Host clock changes cannot extend or renew the cutoff.
Runner start/end timestamps remain worker metadata and are checked in that domain.
