# LLM-13 Correction B — shared fenced GitHub binding

The authorized child `llm-13-integration-correction-b` starts from parent
`9ae84127a919c0076d5fe2b11798a5a5d3555032` and targets only
`llm-13-orchestration`. Develop was fetched at
`d04ca34a1c6d566a1901aaabf4f4ce7a540affe1`. All reconciliation occurs in LEFT;
RIGHT and permanent branch contents are preserved.

## Binding and authority

`GitHubOperationsAdapter.orchestration_port(identity, plan, transport)` supplies
`IntegrationGitHubPort` using the same scoped transport, current GitHub grant
source, independent review source, workflow preflight and authoritative clock as
the existing facade. A different transport is rejected. Immutable plan binding
includes operation, issue, canonical manifest hash/revision, source/target,
head/base, PR and route generation. Current grants and credentials are rechecked;
neither plan data, a UUID nor transported evidence creates authority.

`FencedGitHubTransport` extends the existing port with authenticated source
incarnation observations and serialized merge/delete methods. A generation must
identify the original ref incarnation, including its tombstone; a SHA-derived
substitute cannot distinguish same-SHA recreation. Conditional writes must
serialize current exact refs, route, dependencies and original generation and call
the supplied authorization callback at the actual mutation boundary. Unsupported
transports deny. No HTTP client or native head-only fallback is added.

The binding maps current LLM-15 CI/review DTOs to LLM-64 evidence and cross-checks
independent DEV/REV attempt identities against the privately registered REV
receipt and its exact implementation target. Fresh readback timestamps may change;
immutable run/route/receipt facts must not. The binding enforces the coordinator's
exclusive30-second observation bound and propagates the oldest source timestamp;
it cannot freshen stale transport evidence by stamping the current time. Base retargets still invalidate both
review and CI, including identical commits. Workflow preflight remains mandatory.

The existing PostgreSQL integration coordinator owns all intent, cleanup owner,
fence, quarantine and exact stop recovery. The binding enters its supplied
cleanup context before the destructive transport call and retains the locks
through return or error. It rechecks current scoped permission again at the
transport's serialized boundary. The original owner/generation cannot be renewed
by a new adapter, process restart, lost acknowledgement or cached receipt.

The local port remains `GitSourceCleanup`, guarding each real worktree, branch and
tracking-ref deletion under the same coordinator context. The separate mandatory
status port still publishes/readbacks verified status and one Agent phase through
the existing synchronization contracts; this binding never manufactures status,
merge permission, cleanup completion or approval. Fenced transports reject legacy facade squash/cleanup/recovery entry points,
including through a different facade instance, so they cannot bypass this owner.
No new cleanup authority,
background retry, live mutation client or automatic assembly is introduced.

## Reconciliation and migration history

Fourteen merge conflicts were reconciled. Routing components from Correction A
were compared against their exact import baseline and current develop; current
develop is byte-identical to that baseline. The independently reviewed composed
pins, legacy hash compatibility, database authority time and monotonic allowances
were retained. Other accepted RIGHT code and tests were incorporated, route
allowlists were combined, schema metadata/table guards were united and both sets
of documentation preserved. Scoped resolution evidence is in
`.local/llm13/correction-b/conflict-resolutions.json`.

New revision `0065_parent_integration` has parents `0064_fence` and
`0015_scheduler_integrations`. Upgrade and downgrade change only the merge marker;
both original histories and guards remain. Regression tests cover installation
from base, upgrade from each original branch and accepted head, downgrade with
branch data preserved, re-upgrade and schema parity. Earlier migration files are
verified byte-for-byte against both accepted Git histories. No startup migration,
stamp, SQLite substitution or history rewrite occurs.

## Validation and handoff

New boundary tests compose the actual coordinator, real PostgreSQL and real Git
cleanup with deterministic LLM-15 transport fixtures. They cover successful
integration, independently refreshed observations, swapped receipts, head/base/
route/source replacement, revoked grants, unsupported atomicity, missing mutation
callbacks, stale/quarantined ownership, lost merge acknowledgement and partial
cleanup requiring exact stop proof plus a strictly higher fence. Existing tests
retain the separate Linear synchronization, control, authorization, lease, quota,
funding, packet and worker guarantees.

Persistent evidence, commands/results, exact changed files and final candidate/CI
are in `.local/llm13/correction-b/handoff.md`. Correction A cleanup has a separate
measured operation in `.local/llm13/cleanup-a/`; original estimates and measurements
remain. Both funding paths stay disabled; LLM-22 remains blocked pending its own
requirements and authorization. No probes, spending, deployment or dispatch.
Stop for independent exact-head/base REV; no Correction B merge or parent PR.
