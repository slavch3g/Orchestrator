# Delivery Team

**v0.1 · Review draft** · [Operating manual](ORGANIZATION.md)

The Delivery Team (DT) owns one verified outcome. Four responsibilities cover the normal case. SUP names the owners and checks independence before dispatch. During a read-only session, return a proposed handoff and stop.

## From brief to integration

| Owner | Responsibility | Handoff |
| --- | --- | --- |
| SUP | Maintain one ordered queue, resolve routine trade-offs, check scope and [allocate actions](DECISIONS.md). Monitor blockers and review effort. | Authorized scope, current base, named owners, limits, integration target and stop conditions. |
| Planner | Keep one issue ready and a second provisional when useful. Trace the real entry point, dependencies, ownership and missing capabilities. | A short, testable brief with a readiness verdict and any unresolved decision. |
| Developer (DEV) | Verify the brief against the current base, challenge contradictions and reproduce the riskiest case first. Implement the smallest scoped change and tests. | Exact candidate, changed paths, reproducible checks, results, limitations and checkpoint. No self-approval. |
| Independent reviewer (REV) and quality assurance (QA) | Derive a failure case from the approved outcome before reading DEV’s explanation. Review the source and verify behavior in a separate session. | Two verdicts and one consolidated list of findings for SUP. |

## What makes a brief ready?

The planner supplies these details once, preferably in the existing issue when edits are authorized.

- **Intent** — user-visible outcome, exclusions, current acceptance criteria and affected interfaces.
- **Starting point** — target and base revision, dependencies, overlapping work, owner of shared changes and any capability still missing.
- **Proof** — executable examples for success, a forbidden effect and applicable interruption or recovery. Identify real components, simulated boundaries and the whole-batch check.
- **Effort** — original estimate, assumptions, revised range if needed and time reserved for testing, review, corrections and integration.

Mark the brief **ready** when material questions are resolved or safely excluded. Otherwise name the blocker and its owner. Recheck the affected assumptions after each preceding merge. If the base changed underneath a prepared issue, update the brief before dispatch. A ready brief still needs valid authorization.

**Example handoff.** The planner specifies that retrying after a lost reply must produce one external result. DEV tests the retry. REV/QA independently interrupts the process after the external service accepts the request and before the local record is saved. If the service cannot identify an earlier request, SUP returns the recovery decision to planning before DEV guesses how to handle it.

## Two verdicts, one feedback cycle

| Verdict | Independent evidence |
| --- | --- |
| Source review | Exact head, base and target, approved criteria, diff, authorization, security, regression risk and required CI. |
| Behavioral QA | Exercise the real path and an adversarial case. Check the user result, durable state, external effects and recovery where applicable. Identify limits of the environment. |

Use **PASS**, **CHANGES_REQUIRED** or **INCOMPLETE** for each. Both must pass. Report each defect with severity, location, affected requirement, reproduction, expected result and actual result. Missing proof stays incomplete even when the code looks sound.

Split out a separate QA reviewer when a novel recovery path spans stored state and external effects without reliable coverage, a failure recurs, expertise is missing or evidence is disputed. Reserve effort before dispatch. If the review runs out of time, checkpoint and arrange the remaining checks within authorized limits. Replace a conflicted reviewer.

SUP routes a defect to DEV, a contradiction to planning and a proof gap to the reviewer who can close it. Keep unrelated improvements outside the correction. Preserve the attempt history and cap. Recheck the corrected candidate and regressions.

## Close the loop

Verify the exact integration target and current revisions again. A changed head, base or target requires fresh checks and independent review. Review the integrated batch end to end, including failure and partial completion. Child verdicts alone cannot establish batch success. Merge only with applicable authorization. Verify integration and required cleanup before marking Done.

Preserve baseline and revised estimates separately. Compare actual planning, DEV, corrections, review, extra QA, re-review, integration and cleanup against the plan. Separate elapsed time, CI-only waits and manual relays. Count shared work once. Leave missing measurements unknown. SUP reports the bottleneck and one improvement worth testing.
