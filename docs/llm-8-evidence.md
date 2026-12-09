# LLM-8 validation evidence

Date: 9 December 2026. Authorized issue: [LLM-8](https://linear.app/ai-reference-library/issue/LLM-8/020-create-separate-repository-and-establish-ciagent-instructions).

## Repository and environment

- Local: `/Users/admin/Documents/Orchestrator`; private GitHub:
  [slavch3g/Orchestrator](https://github.com/slavch3g/Orchestrator).
- Authenticated connector and osxkeychain-backed Git identities independently
  verified as `slavch3g` (user ID 141998846). Repository owner/private visibility
  and administration rights read back after creation. GitHub personal plan: Free.
- Existing conventions inspected read-only at
  `/Users/admin/Documents/ai-reference-library/AI-Reference-Library`: instructions,
  backend project configuration, PostgreSQL CI, PR template and ignore rules.
  Existing native scheme/plist edits and untracked COMMIT file were untouched.
- Python 3.12.16; uv 0.13.13; Git 2.56.0; Docker CLI 29.10.1; Compose 5.8.1;
  Colima 0.10.3. Docker/Colima/uv were absent and installed; founder selected Colima.
  Isolated `orchestrator` Colima profile; default Docker context unchanged.
- GitHub CLI was absent; not required. The connector returned 404 for this newly
  created repository; local authenticated Git/API transport was used instead.
- Implementation performed by the current Codex development session; the exact
  session model identifier is not exposed to the repository. No operational
  provider/model is selected or executed here; real Codex validation remains LLM-10.

## Local checks observed

- `uv sync --locked`: successful exact dependency installation.
- `uv pip check`: all 53 installed packages compatible.
- `make db-up`: independent development/test PostgreSQL containers healthy;
  both ports bind loopback. Development volume and disposable test tmpfs separate.
- `make migrate`, `uv run --locked alembic check`: revision 0001 applied to the
  new development database; no schema/model drift.
- `make check`: Ruff lint and formatting pass; strict mypy passes 23 source files.
- `make test`: **13 passed**, including real PostgreSQL upgrade, repeat upgrade,
  schema parity, downgrade/re-upgrade, MCP in-memory handshake/tool inventory,
  liveness, worker fail-closed behavior, configuration redaction and DB guards.
- `make test-unit`: **12 passed**, no database needed.
- Installed control CLI: HTTP 200 on loopback `/healthz`; process stopped after
  smoke test. Installed worker CLI: expected exit 2, execution unavailable.

The sandbox check commands used `UV_CACHE_DIR=.local/uv-cache` so uv writes only
within the repository. Docker/database socket checks required normal host access.
No hosted data, AI provider request or Railway action was used.

## CI and clean checkout

Pending remote CI and independent clean checkout evidence; do not treat this
section as completed until run URLs/results are recorded.

## Review and limitations

Main contains only the initial ignore-rule seed. All implementation is on
`llm-8-bootstrap`; founder PR/merge approval is required. Independent REV has not
run; no Reviewing label or independent-review claim is appropriate.

GitHub protection PUT and ruleset GET both returned 403 requiring Pro or a public
repository. No protection is enforced; see [workflow](development-workflow.md).
Keep private, do not upgrade plans automatically, and keep unattended agent
execution blocked pending restricted credentials/protection validation.

No approved architectural deviation. uv, PostgreSQL 17 and current compatible exact
package versions concretize the approved stack. Hosted configuration remains
documentation-only. Railway was not provisioned/deployed, incremental AI API spend
is $0, no multi-project implementation or later issue work was begun.

AGENTS.md includes the complete General-team Agent phase, Reviewing and For approval
policy. Succeeded is independent of Done; final bootstrap review/merge remains a
human gate. LLM-8 must remain open while that approval is outstanding.
