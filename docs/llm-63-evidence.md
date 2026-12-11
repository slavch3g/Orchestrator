# LLM-63 DEV evidence

Authorized issue: [LLM-63](https://linear.app/ai-reference-library/issue/LLM-63/076-implement-sup-manifest-planning-and-founder-authorization),
first child of LLM-30. Parent `llm-30-supervisor` was created/pushed unchanged from
validated develop `581d5c7d39b407d398b7a63f9578cf10c9fd351d`; isolated child
`llm-63-sup-manifest-planning` targets that parent only. External ChatGPT owns SUP
and independent REV. No merge or active-source cleanup is part of this DEV handoff.

Prerequisite inspection observed LLM-11/13/15/17 Done, expected develop SHA, all
three passing jobs in develop CI run
[48880982189](https://github.com/slavch3g/Orchestrator/actions/runs/48880982189),
and absent LLM-13 parent/correction remote branches. Main/develop are preserved;
RIGHT remains detached at d04ca34 and untouched. Effective Git author/committer
identity is Georgi Slavchev <141998846+slavch3g@users.noreply.github.com>, with no
author/committer environment overrides. Actual existing HTTPS Git credential was
separately verified as slavch3g without emitting credential-helper output.

| Acceptance | Implementation and evidence |
| --- | --- |
| Flat deterministic proposals and dependency order | `plan_evening`; deterministic tie breaking, exact issue identities, completed external dependencies; unit cycle/unresolved/scope tests |
| Explicit criteria, effort, models and limits | Immutable PlanningTask/TaskSnapshot, dated DEV/REV and correction estimates, LLM-17 recommendations, finite count/window/time/attempt limits, quality gates/exclusions |
| Exact founder approval and revisions | Existing owner-authenticated plan/authorize/pause/cancel with exact reference/version; original proposal and model revision tests; no new approval store |
| Stale/modified/unapproved/revoked denial | Recompile against current policy/configuration/issues; existing credential checks; real PostgreSQL restart/approval/revocation/attempt test |
| Policy and routing pins | Playbook6 validated catalog plus complete RoutingConfiguration digest and full proposal planning_hash; TaskPermissions use exact TaskSnapshot digest |
| Historical compatibility | Both old approved-manifest shapes (with/without routing pin) and old control draft hash tests; absent new optional pins omitted from canonical hash |
| Funding/execution restrictions | FundingConstraints literal false flags, ControlReply.execution_allowed false; no provider, scheduler or worker activation |
| PR routes | Exact LLM-63 child-to-parent allowlist, parent-to-develop guard and negative fixtures including unapproved LLM-66 route; existing edited activity retained |

Architecture: domain data and application planning compose existing contracts.
Control events use existing append-only PostgreSQL JSONB storage. Internal
approved-manifest preparation does not install authority into the scheduler ledger;
future batch wiring must compose its current transactional/revocation gates. The
private control assembly uses existing authoritative PostgreSQL UTC, preserving
separate monotonic process allowances. See [boundary and interaction](supervisor-planning.md).

Original 11 December 2026 baseline is preserved: initial DEV24, REV9, separately
authorized anticipated correction DEV4/re-review1; total38 minutes. Planned DEV
GPT-6.1 SOL Extra High where available; independent REV Extra High or adequate
lower. Initial DEV attempt ID `9e3cb959-5f5d-45d6-adf5-5c9a189cf937`; measured
monotonic start at `2026-12-11T21:45:03.877155Z`. Exact runtime model and reasoning
are not exposed and remain unknown. Actual end, duration, signed variance and
separate CI waiting are recorded in the Linear execution log/final handoff, rather
than inventing them in advance. No independent REV effort is claimed here.

Detailed local diagnostics live in `/private/tmp/llm-63-evidence/`:
`uv-sync.log`, `make-check.log`, `make-test.log`, `alembic-heads.log`,
`alembic-upgrade.log`, `alembic-before.log`, `alembic-after.log`,
`supervisor-postgres.log`, `development-recovery.md`, and final `HANDOFF.md`.
The final handoff records command exit codes/counts, exact candidate/base, PR URL
and fresh PR CI evidence. Initial fixture/collection/type failures were corrected
within the same DEV attempt and retained in diagnostics; they are not REV results.

No migrations or dependencies changed. The sole migration head remains
`0065_parent_integration`; full tests include guarded loopback PostgreSQL migration
round-trip and schema parity. No hosted database, deployment, paid API, credit
purchase, live probe, merge, later-child execution or unattended activation.
Both live funding paths and worker execution remain disabled; LLM-22 remains blocked.

Fresh PR CI run151 exposed a real initial-candidate serialization defect on Python
3.12: a model feature frozenset could reload from JSONB in a different order and
change the exact proposal reference. Quality and Python3.15 passed, while Python3.12
correctly denied the changed reference. The scoped fix canonicalizes recommendation
features/role capabilities and compares full canonical proposal references. A new
regression checks JSON round-trip and five different Python hash seeds. Preserve
[failed run151](https://github.com/slavch3g/Orchestrator/actions/runs/48884362470)
and `ci-151-python312.log`; final candidate requires new full checks and PR CI.

## Independent REV correction A — 12 December 2026

The founder authorized correction of aggregate-budget retrieval and correction
estimate bounds on the existing PR27 branch, with no LLM-66 implementation.
`ApprovedManifest.total_time_budget_seconds` now carries the exact approved
aggregate into the existing immutable ledger and trusted current-manifest reader.
Its optional absence preserves historical hashes; a future batch consumer must
defer when it is missing. PostgreSQL restart/revision/revocation coverage proves
the4000→5000 budget change requires a new exact founder approval and invalidates
prior authority. No migrations or new approval boundary.

Correction estimates are aggregates per role, bounded by authorized correction
rounds × per-attempt cap. Boundary/rejection tests cover zero through three rounds,
60/1800-second caps, each role, exact capacity and one second over. Separate tests
preserve pre-budget SUP and older manifest digests and bind budget changes to hash.

Original DEV24 + correction4, REV9 + re-review1 (total38) baseline is unchanged.
Correction attempt `a2de8ba8-9b47-4dee-9b1c-322626d7f69d` starts
`2026-12-11T22:08:17.057479Z`; actual exact model/reasoning unknown. A separately
dated forecast revision is9 DEV minutes, including full regression/handoff,
versus the original4-minute correction allowance; no baseline replacement.
Actual correction time, variance, fresh exact-head/base CI and final evidence are
recorded separately in the Linear execution log and correction handoff. No merge,
RIGHT edits, paid usage, live probes, deployment or execution activation.
