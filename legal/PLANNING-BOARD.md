# Planning Board

**v0.1 · Review draft** · [Operating manual](ORGANIZATION.md)

Use this board to decide what to build, how it should work and what belongs in the next batch. A planner can prepare a familiar issue under an existing decision. Convene the board when the outcome, architecture, cost or recovery model needs a fresh decision.

## Four independent seats

| Reviewer | Question to defend | Bring to the debate |
| --- | --- | --- |
| Product and user experience | What is the smallest change that helps the user? | User journey, observable benefit, exclusions, success measure and a reason to stop investing. |
| Systems architecture | Can the proposed components perform every required transition? | Owners of data and interfaces, permissions, dependencies and capabilities still to prove. |
| Delivery and economics | Is building this now worth the effort and ongoing cost? | Compare doing nothing, a smaller or manual option and the full proposal. Include opportunity cost and sequencing. |
| End-to-end quality and operations | Where can a plausible success hide a failed user outcome? | Independent walkthrough, evidence requirements, interruption, recovery, monitoring, rollout, rollback and support. |

Keep the fourth seat independent of the design author. SUP may add one or two advisers for named risks. Examples include security for new privileges, metering for delayed charges, accessibility for a complex interaction and data engineering for a migration. State which decision their expertise could change. If expertise is unavailable, name the validation still needed.

## Test the proposal

Trace one complete journey from user intent through permission, state change and external effect to the result the user can verify. At each critical handoff name the owner, evidence, possible failure, safe recovery and user-visible status. Challenge the journey with an interrupted attempt, a replay and a forbidden effect.

For example, after a service accepts a request but its reply is lost, determine how the user sees uncertainty, how the system checks the first outcome and what prevents a duplicate. A successful demonstration with a simulated service proves only the simulated path.

Inspect the actual entry points for an existing system. Separate missing implementation from the work of validating it. In [isolated MVP planning](MVP-REVIEW.md), describe required capabilities as assumptions until comparison is allowed.

## One proposal

Use the [shared debate procedure](ORGANIZATION.md). Return a concise recommendation covering the following.

- **Outcome** — user, change, measure, exclusions and the smallest viable alternative.
- **Scope** — ordered work, dependencies, shared ownership, safe parallel work and the first issue to prepare.
- **Proof** — normal, partial, recovery and forbidden cases plus a whole-batch demonstration. Give every material gap a test, a justified deferral with an owner, or a decision.
- **Effort** — ranges for planning, DEV, likely corrections, review, extra QA and integration. State assumptions, confidence, elapsed time and ongoing cost separately.
- **Decision** — actual votes, dissent, blockers, decision owner and what would reopen the plan.

Four votes in favor mean unanimity. Three identify a preferred option with any dissent or abstention recorded. At two against two, present both options and a deciding test. For any other split, record that the motion lacks support. Put a concrete alternative to a fresh vote if useful. Unresolved feasibility, safety or permission gaps block readiness regardless of votes.
