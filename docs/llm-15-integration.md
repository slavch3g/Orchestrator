# LLM-15 final parent integration

The four original children (LLM-54/55/57/59) are Done after independent review,
exact-parent squash verification and separate remote/local/tracking cleanup.
Parent history includes f4cf9a36 (intake), 265ceb28 (sync), 618347c7 (GitHub) and
5970177e (control). The validated upstream is develop ea2754eb; its passing
[CI](https://github.com/slavch3g/Orchestrator/actions/runs/48786130656) precedes this
integration. The common ancestor is ca77abb0. No LEFT worktree/local branch changed.

## Migration graph and data preservation

Existing approved revisions stay unchanged:

```mermaid
flowchart LR
    A[0001] --> S[0002 through 0009]
    A --> I[0055_sync_checkpoints]
    I --> C[0059_control_events]
    S --> M[0015_scheduler_integrations]
    C --> M
```

Revision 0015_scheduler_integrations is an Alembic merge with parents 0009 and
0059_control_events. It adds no tables and rewrites no approved revision. One head
requires both branches. The metadata registry imports queue, leases, authorization,
quota, credits, scheduler events, synchronization checkpoints and control events.
Audit protections and scheduler constraints coexist in their original schemas.

Operator migrations remain explicit. Upgrade from either prior branch to `head`;
never stamp past missing revisions. A relative downgrade such as `-1` at this merge
is ambiguous: choose an explicit reviewed target. An explicit downgrade to either parent removes only the merge marker and retains
both parent heads and their existing data; tests verify this exact two-row state,
then re-upgrade to the unified head.
The full empty disposable schema also downgrades to base and upgrades again; guards
continue to refuse erasing nonempty immutable history. These are isolated test
operations, not production rollback approval. Preserve backups and obtain separate
operator authorization before any hosted migration.

## Integrated contracts and retained gates

The combined PostgreSQL contract regression follows explicit owner plan/authorization
into scoped intake, writes synchronization evidence, requires a new owner-approved
full-content manifest after that write, and supplies separately authorized exact
GitHub evidence before a mocked squash. A further changed synchronization digest
blocks cleanup before deletion. Control authorization cannot manufacture GitHub or
Linear write grants, enqueue a scheduler job, or reserve the execution slot.

Existing regressions retain current policy/base/model readback, scoped credentials
and original credential fingerprints, exact head/base/route/CI/REV proof, immutable
history, replay denial, cancellation, quota/credit reserve, deadline/stop checks,
explicit metadata recovery and separate remote/local cleanup verification. All
external Linear/GitHub responses in tests are mocked. No live integrations, agent
execution, hosting or paid provider fallback is activated.

Conflicts in policy, README/architecture, PR template, routing tests, Alembic imports
and migration fixtures were resolved by retaining both child families and all gates.
CI remains GitHub-hosted, read-only-token, locked-install, Ruff/format/strict-mypy,
real PostgreSQL, Python 3.12.16/3.15. Both parent route allowlists remain tested;
LLM-15 itself may target only develop. LLM-79 local CI remains deferred.

## Review and readiness

The parent PR targets develop exclusively and requires fresh exact-head push/PR CI
and independent review of the entire parent diff before merge. This DEV attempt
cannot approve or merge its own work. Parent Done additionally requires its
successful upstream merge and source cleanup. [Railway readiness](railway-readiness.md)
records remaining founder actions and costs; deployment and live activation stay
separate and unauthorized. LLM-17 remains unstarted.
