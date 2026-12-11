# LLM-13 parent integration correction A

Authorized child `llm-13-integration-correction-a` starts at parent
`3b0d29f5af3cefeb4d9d595f5efe84b6ebbdbec6` and targets only
`llm-13-orchestration`. Develop was independently reverified at
`d04ca34a1c6d566a1901aaabf4f4ce7a540affe1`. LEFT only.

## Manifest composition

The overloaded `policy_revision` field remains the Engineering Playbook reference
`playbook-6@<canonical engineering policy hash>`. The separate immutable
`routing_configuration_hash` binds routing configuration, including its catalog,
policy, preferences and task facts. Both fields participate in the canonical
manifest hash. Authorization, packet pins, routing requests/decisions and execution
evidence consistently bind the same approved snapshot.

Legacy manifests without the new routing pin retain their original canonical
hash when inspected. New approval, authorization, packet compilation and current
routing deny them. An explicitly approved advancing manifest revision is required;
there is no automatic conversion or database-history rewrite.

To make this child independently testable against its parent, the following
already reviewed routing components were extracted from develop at the exact SHA
above: `application/model_recommendations.py`, `application/model_routing.py`,
`application/routing_evidence.py`, `domain/model_routing.py`,
`domain/model_capabilities.py`, `domain/intake.py`, `persistence/routing.py`.
Their recommendation/routing/evidence/store tests and documentation accompany the
extraction. The immutable source list is recorded in
`.local/llm13/correction-a/imported-routing-files.json`; compare against that SHA
to separate the accepted source import from this correction's changes.
No GitHub adapter, hosted control transport or migration is imported.

The original combined-source conflict was rerun without edits to the preserved
probe: the routing digest passes the router but fails packet pinning; replacing it
with the Playbook reference passes pinning but fails routing. The new
`test_manifest_composition.py` runs authorization, packet compilation/verification
and routing on one composed manifest and rejects missing/substituted/stale pins.
Routing execution evidence also rejects substituted policy, routing or manifest
hashes. No selection grants execution permission.

## Time domains

Production worktree preparation previously compared a database authorization
snapshot and database-compiled packet against host UTC. Any positive database
skew could deny current authority. Scheduler guards had the same mixed-domain
comparison. Authorization/routing ports now expose bounded authoritative database
UTC; persisted eligibility, packet age, current authorization and expiry use that
time domain. The local monotonic allowance remains independent and cannot renew.
Worker result timestamps remain worker metadata checked in their own domain.

The original evidence measured database time ahead of host by 2.194–2.318ms. This
attempt's five read-only observations reproduced clock disagreement in the other
direction (database about 6.7ms behind host). The environment also exhibited a UTC
jump while monotonic elapsed advanced normally; no clocks were changed here.
The root infrastructure cause remains unknown. Deterministic tests cover both
skew directions and exact exclusive expiry independently of that environment.

A separate fixture defect produced synthetic CI timestamps on host UTC. CI and
permit fixtures now deliberately use database time; the stale-quality fixture
expires in the same domain as the evaluator. No grace period or expiry relaxation
is used. Existing lifecycle, scheduler, lease, correction, receipt and cleanup
invariants remain in the full PostgreSQL regression.

## Evidence and remaining parent work

Persistent local evidence is under `.local/llm13/correction-a/`: original conflict
reproduction, clock observations, strict checks, every failed/passing regression,
import provenance, exact changed files and final handoff/timing. Historical parent
finalization evidence and estimates remain unchanged. The first corrected run
reported 788 passed / 48 failed, identifying remaining fixture-domain issues; the
focused corrected lifecycle/integration suite then passed all 70 cases. A duplicate
pytest test basename was corrected before the final full run. See final handoff
for exact final candidate and results; this document does not self-approve DEV.

The fenced cleanup adapter bridge, combined develop conflict/migration join,
parent PR/integration, live funding, provider probes, deployment and unattended
pilot activation remain outside this correction. A green correction child does
not establish final-parent readiness. Stop for independent exact-head/base REV.
