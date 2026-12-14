# Orchestrator MVP review

**v0.1 · Review draft** · [Operating manual](ORGANIZATION.md)

The first proposed assignment has three stages. Keep the desired product, the evidence about today’s build and the recommended path forward in separate records. This file describes the exercise. It contains no assessment of the current implementation.

## 1. Design the smallest useful MVP

[Start with the stage 1 prompt](README.md). SUP gives the [Planning Board](PLANNING-BOARD.md) a neutral brief with the intended user, problem, observable result, hard constraints and examples of unacceptable outcomes. Separate genuine constraints from preferred solutions. Ask Georgi for any missing fact that would materially change the proposal.

Use fresh reviewers without inherited conversation, implementation history or access to project evidence during this stage. Supply only the neutral brief and relevant board procedures. Keep source code, backlog, PRs, previous designs, estimates and status reports out of the discussion. If a reviewer has already seen them, replace that reviewer. If isolation is unavailable, disclose the limitation and offer a provisional exercise without claiming independence.

Return a small set of numbered outcomes, one complete user journey, a minimal design, a cheaper manual option, exclusions and acceptance examples covering success, failure and recovery. Identify assumptions and the first result worth demonstrating.

**Stop for Georgi’s review.** Preserve the accepted wording and identifiers as a dated baseline before inspecting implementation evidence. Keep later revisions separate and explain why they changed.

## 2. Compare the baseline with the implementation

Use a fresh [Retrospective Board](RETROSPECTIVE-BOARD.md) to reconstruct what actually works. Use its evidence procedure for a gap assessment. Keep the stage 1 baseline fixed. Pin the target branch and commit, then assess relevant unmerged work separately. A roadmap entry or a passing stub cannot establish live capability.

| Outcome ID | Required behavior | Evidence and revision | Coverage | Remaining proof or work |
| --- | --- | --- | --- | --- |
| One row per accepted outcome | Observable acceptance example | Entry point, test or observed run and its limits | Proven, partial, missing or unverified | Smallest decisive check or missing capability |

Use **missing** only when inspection establishes absence. Use **unverified** when evidence is insufficient. List existing work outside the MVP separately, including any dependency that makes it unsafe to remove. Highlight reusable components, conflicts and integration risks. Return the comparison before proposing changes.

## 3. Recommend the route to MVP

Reconvene the [Planning Board](PLANNING-BOARD.md) with the baseline and comparison. Compare incremental completion, targeted simplification and selective rebuilding against the same outcomes. Include a manual shortcut where it meets the agreed result. Consider a full restart only if evidence makes it competitive.

For each option show time to the first useful demonstration, remaining effort to MVP, operating costs, reusable work, risks, reversibility and confidence. Exclude sunk effort from future cost. Include migration, verification, cleanup and disruption to active work.

Recommend one route, its strongest alternative, what to keep or postpone, the first demonstrable slice, sequence, stop conditions and the evidence that would change the recommendation. State what Georgi needs to decide. No backlog changes, implementation or disposal of existing work follow automatically.

## Resume in a fresh chat

> In slavch3g/Orchestrator on branch legal, read legal/ORGANIZATION.md and the required MVP modules at the same commit. Run only stage [2 or 3] using fresh independent agents. Use [accepted baseline or reference], [target branch or commit] and [stage 2 evidence for stage 3]. Flag missing inputs and stop at the stage result. Read only.
