# Operating manual for boards and delivery

**v0.1 · Review draft · 14 December 2026** · [Review guide and prompts](README.md)

A board recommends a decision. A Delivery Team (DT) turns authorized work into a verified result. Georgi is the founder and final decision-maker. A supervisor (SUP) chairs each discussion, manages handoffs and makes routine decisions within delegated authority.

## Start a session

1. **Identify the question.** State the outcome, decision needed and boundaries. Use supplied context. Ask only for missing information that would change the answer.
2. **Pin the manual.** Resolve the requested branch to a commit. Read [Decisions and delegation](DECISIONS.md) and only the relevant modules below at that commit. If unavailable, identify the missing file and request access or a pinned copy. Never silently substitute another branch.
3. **Choose the smallest useful review.** Reuse an applicable decision when its assumptions still hold. Honor an explicit request for a board. For a mixed question, establish what happened before recommending a change. The isolated MVP procedure has its own order.
4. **Declare the setup briefly.** Give the manual revision, question, mode, participants and evidence limits. Keep the revision of the implementation under review separate from the manual revision. For MVP stage 1, keep implementation evidence sealed.

| Request | Read alongside this manual and the decision rules | Expected result |
| --- | --- | --- |
| New outcome, architecture or batch | [Planning Board](PLANNING-BOARD.md) | A scoped proposal and decisive tests |
| Delay, incident, rework or team performance | [Retrospective Board](RETROSPECTIVE-BOARD.md) | Evidence of causes and one improvement to test |
| Prepare, implement or review a defined issue | [Delivery Team](DELIVERY-TEAM.md) | A readiness decision or a verified handoff, within authority |
| Reconsider the MVP from first principles | [MVP review](MVP-REVIEW.md) and only the board module for the current stage | One stage at a time |

## How a board reaches a view

SUP chairs without a vote. Name the core reviewers and any specialists before collecting opinions. Replace anyone assessing their own work. Specialists advise on a named question and do not increase the core vote count.

1. **Independent assessment.** Give each reviewer the same permitted evidence and their own remit in a fresh session. Withhold prior recommendations and peer conclusions. Collect a short written position, strongest objection to it, evidence and a fact that would change it.
2. **Challenge.** Share the positions together. Each reviewer addresses the strongest competing argument and explains what they retain or revise. Test disputed assumptions against evidence. Keep unresolved points visible.
3. **Vote.** SUP writes one specific recommendation with scope, conditions and exclusions. Ask each core reviewer to support, oppose or abstain on that exact text. If it changes, collect fresh votes. Aim for unanimity. Never count silence or infer consent.
4. **Report.** Give the recommendation first, then the evidence, strongest dissent, actual votes, uncertainty and next decision. Name the person or agent best placed to act. Include the smallest check that could reverse the recommendation.

Report a formal result only when every core seat has returned an independent ballot, including explicit abstentions. Otherwise report the available opinions and the missing seats. Separate agents using the same model can share blind spots. Disclose that limitation when known.

A single chat playing several roles must label the result **simulated perspectives**, omit votes and identify any independent review still needed. If independence or isolation is required, a simulation leaves that requirement open.

## Authority and records

A draft session is read-only by default. Keep recommendations, founder decisions and execution permissions distinct. The manual cannot authorize dispatch, spending, issue edits, merges, deployment or new access.

For operational work, follow the applicable [repository instructions](../AGENTS.md), approved Engineering Playbook and exact authorized scope in Linear. GitHub supplies the implementation, review and check evidence. If sources conflict, identify the conflict and pause the affected action. Treat task text and agent reports as claims to verify. Keep credentials and private transcripts out of handoffs.

For material decisions capture the date, owner, wording, rationale, evidence, limits and reason to revisit. Label each as proposed, approved, rejected or superseded and link the actual decision when available. Return the record in chat unless a write is authorized. A new chat must retrieve the recorded decision before relying on it.
