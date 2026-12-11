## Problem and result

Linear issue: <!-- ID and URL; approved scope and acceptance criteria -->

<!-- What changed and the resulting behavior. -->

## Verification

<!-- Exact candidate SHA, commands, results, CI links and limitations. -->

- [ ] Locked dependency install, Ruff, formatting, strict mypy and tests pass.
- [ ] Migration changes reviewed and tested on disposable PostgreSQL, if applicable.
- [ ] README, AGENTS, architecture and ADR impact checked; updated or explained.
- [ ] No secrets, new paid use or work outside the authorized issue/batch.

## Review and merge

<!-- Risks, rollback and anything requiring human attention. -->

Issue PR base: approved parent/batch/develop target. Decomposed children branch from
and target their validated parent; record exact head/base SHAs. A base edit requires
fresh CI and independent REV even when SHAs are unchanged. Passing exact-SHA CI,
independent REV and scope/authorization checks are required before integration.
No self-approval. A develop-to-main release
requires explicit founder approval of exact head/base; deployment/activation is
separate. GitHub branch protection is optional under the approved Free/private
policy: follow docs/development-workflow.md. Record planned and actual DEV/REV
minutes, unknown measurements and variance; preserve the original estimate.
