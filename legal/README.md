# Orchestrator boards and delivery team

**v0.1 · Review draft · 14 December 2026**

Start with [the operating manual](ORGANIZATION.md). It tells a fresh chat which files to read, who should participate and what to return. The drafts in this folder grant no operational authority.

## Review the proposed defaults

| Decision for Georgi | Proposed approach | Where to challenge it |
| --- | --- | --- |
| Who decides and who does the work? | The supervisor (SUP) identifies the decision owner and chooses the executor separately. Georgi decides material questions. | [Decisions and delegation](DECISIONS.md) |
| Who plans new capabilities? | Four independent reviewers cover the user, architecture, delivery cost and end-to-end operation. | [Planning Board](PLANNING-BOARD.md) |
| Who investigates a setback? | Three reviewers reconstruct events. Add a fourth when human handoffs or a repeated failure need fresh scrutiny. | [Retrospective Board](RETROSPECTIVE-BOARD.md) |
| How should delivery work? | Keep one issue ready and a second provisional. One independent reviewer gives separate code and behavior verdicts by default. | [Delivery Team](DELIVERY-TEAM.md) |
| How should we reconsider the MVP? | Agree on the smallest useful result before examining the current build. Then compare and choose a route. | [MVP review](MVP-REVIEW.md) |

## Start a fresh chat

Copy one prompt and replace the bracketed text. These prompts use the draft on branch `legal`. Each runs a read-only discussion.

### Plan a feature or batch

> In slavch3g/Orchestrator on branch legal, read legal/ORGANIZATION.md and the required modules at the same commit. Convene the Planning Board with fresh independent agents for [goal and constraints]. Return the smallest useful proposal, trade-offs and actual votes. Read only.

### Investigate a setback

> In slavch3g/Orchestrator on branch legal, read legal/ORGANIZATION.md and the required modules at the same commit. Convene the Retrospective Board with fresh independent agents to investigate [outcome, dates and issue or PR references]. Reconstruct the timeline and recommend one measurable change. Read only.

### Prepare a delivery handoff

> In slavch3g/Orchestrator on branch legal, read legal/ORGANIZATION.md and the required modules at the same commit. Act as Delivery Team SUP for [issue and target branch]. Assess readiness, decide who should do each step and draft the next handoff. Do not dispatch work or change records.

### Begin the Orchestrator MVP review

> On branch legal of slavch3g/Orchestrator, read only legal/ORGANIZATION.md and the modules it names for MVP stage 1 at that commit. Convene a Planning Board using fresh independent agents with no inherited conversation or implementation context. Use only this brief — [user, problem, desired result and hard constraints]. Stop at a proposed MVP for my review. Read only.
