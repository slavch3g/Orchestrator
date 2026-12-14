# Decisions and delegation

**v0.1 · Review draft** · [Operating manual](ORGANIZATION.md)

Every board and DT assigns this responsibility to SUP. First determine who can make the decision. Then choose who can perform the action with the least total effort and acceptable risk. Georgi can decide a question in seconds while an agent does the follow-through.

## Who decides?

Use the highest applicable level. These proposed defaults apply only within existing permissions. Explicit restrictions always apply, even to a one-click action.

| Level | Test | Decision owner | Example |
| --- | --- | --- | --- |
| D1 · Routine | Local, easily reversed, covered by the agreed outcome | Assigned agent | Choose fixture names or add a test for an agreed case. |
| D2 · Tactical | Affects team coordination, stays reversible and preserves scope, commitments and budget | SUP | Sequence two independent checks or assign a second reviewer inside the approved allowance. |
| D3 · Material | Changes acceptance, shared contracts, data handling, permissions, approved spend or recovery risk | Georgi, with a recommendation from SUP | Allow a retry that might repeat an external action. |
| D4 · Strategic | Changes the target user, MVP promise, platform direction or a major long-term commitment | Georgi, advised by the Planning Board | Decide whether unsupervised operation belongs in the first release. |

Resolve D1 and D2 in the normal handoff. Bring D3 directly to Georgi when the trade-off is clear. Use a board when several disciplines could change the answer. Present D3 and D4 as one concrete choice, a recommendation, the consequence of declining and what can safely continue.

When uncertain, identify the possible consequence and check the fact that would change the level. Pause only the affected action. Never convert a series of small actions into an unapproved commitment.

## Who acts?

| Choice | Use it when | What SUP returns |
| --- | --- | --- |
| Skip or defer | The action cannot change the outcome or remove a present risk. | What would make it useful later. |
| Agent | The work is permitted and benefits from search, repetition, comparison, testing or a reproducible record. | Owner, bounded task and proof of completion. |
| Georgi | A personal choice, authentication or a quick judgment is essential, or a one-off step is clearly easier by hand. | One prepared step and the expected result. Never request a secret in chat. |
| Split | Judgment and execution have different owners. | Agent prepares options, Georgi chooses, agent completes the authorized follow-through and verifies it. |

Compare hands-on time and interruption against briefing, waiting, supervision, verification and likely correction. Include direct cost and the consequences of error. Prefer the route that preserves Georgi’s focus when the difference is small. Consider automation only when repeat savings justify setup and upkeep.

## Two examples

- **A missing product decision.** The proposed MVP could require manual confirmation before sending a result. Georgi decides the promise at D4. The board supplies two user journeys. An agent can turn the chosen journey into proposed acceptance cases.
- **A routine check.** Two reports disagree about which revision was tested. Within an authorized review, the reviewer compares the commits and checks at D1. SUP asks Georgi only if the discrepancy exposes an unresolved decision he owns.

For a material handoff, use one line with **level · decision owner · recommended choice · executor · evidence required · permission still needed**. Skip extra paperwork for routine work.
