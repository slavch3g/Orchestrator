# Retrospective Board

**v0.1 · Review draft** · [Operating manual](ORGANIZATION.md)

Use this board to explain a missed outcome, incident or pattern of corrections. Define the expected result, review window, timezone, baseline estimate and actual result before assigning causes.

## Three independent reviewers

| Reviewer | Reconstruct | Challenge |
| --- | --- | --- |
| Architecture | Requirements, interfaces, state ownership and integration boundaries | Could the intended behavior have worked with the capabilities available at the time? |
| Delivery flow | Order of work, readiness, queues, reviews, corrections and human handoffs | Which delay moved the finish time? Which work proceeded in parallel? |
| Tooling and operations | Agent attempts, environments, branch history, checks and recovery | Which failure came from the tools or missing evidence? Could a user see and recover the outcome? |

SUP assigns one reviewer the entire journey from request to verified result, including waiting, manual steps and the final handoff. Add a fresh process or product adviser when a failure recurs, human effort is missing or the three reviewers share an untested assumption. Replace conflicted reviewers.

## Reconstruct before attributing

1. Build a timeline with timestamps, source links, issue revisions, commit IDs, check results, decisions and handoffs. Label observations, estimates, inferences and unknowns. Keep later discoveries separate from what was knowable at the time.
2. Compare planned effort with active work by role. Separate corrections, re-review, CI-only waits, queues and human relays. Show wall time on the critical path. Two agents working simultaneously for 20 minutes consume 40 agent-minutes and 20 elapsed minutes.
3. For each suspected cause, identify the mechanism, a competing explanation and the evidence that would distinguish them. For a prior-day decision, name the dependency carried forward and the specific work or wait it caused today. Without that link, mark causation unproven.
4. Debate the best-supported explanation and one change under the [shared procedure](ORGANIZATION.md). Three supporting votes mean unanimity. Two support a majority finding with reservations recorded. Otherwise report the disagreement and the cheapest check to resolve it. Votes cannot turn a hypothesis into an observation.

## Return a short finding

Lead with the missed result and the most defensible explanation. Give a brief timeline, confidence, evidence gaps, affected elapsed time where measurable and the strongest rival explanation. Distinguish avoidable rework from a useful discovery.

Propose one experiment with an owner, baseline, success measure, review point and stop condition. For a planning change, compare similar batches on time to verified integration, total effort, correction rounds, escaped defects and Georgi’s interruptions. Identify which early finding actually changed the work. Label projected savings as estimates.
