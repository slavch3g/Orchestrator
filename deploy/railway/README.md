# Hosted configuration boundary — not deployed

Future authorized environment: authenticated MCP/control API and private PostgreSQL
on Railway; worker remains on the MacBook and connects outbound to the control
API. Never expose the hosted database to workers or copy production DB/provider
credentials to an agent worktree. LLM-15 and later deployment acceptance must
validate OAuth, worker scopes, TLS, lease/reconnect behavior and MCP compatibility.

Configure the future service through approved scoped Railway variables, not a
committed env file. The persistence layer expects `ORCHESTRATOR_DATABASE_URL` in
`postgresql+psycopg://...` format. A future deployment adapter must normalize and
validate Railway's connection URL/TLS requirements explicitly. The current local
CLI deliberately binds loopback and is not a production launcher. Never load
`.env` or use Compose's local sample passwords in a hosted service. Migrations
are explicit operator actions, not startup behavior.

No Railway manifest, service, database, network change or deployment is created
by LLM-8. Before provisioning, obtain explicit infrastructure/deployment approval,
review current/estimated workspace usage and backups/restore. Hobby is active;
the existing $5 compute email alert was verified in Linear on 9 December 2026.
It is a notification, not a cap. No plan upgrade, paid Railway Agent use, or
incremental AI API spending is authorized. The latter remains $0.


## LLM-59 implementation and observed availability — 11 Dec 2026

`create_private_control_app` now assembles the authenticated API with a server-only
PostgreSQL store, provided trusted credential records and current safety facts.
`PrivateDatabaseSettings` accepts only `.railway.internal` PostgreSQL endpoints on
the standard port, with no URL query override or local `.env` loading. This is a
configuration guard, not evidence that a deployed database lacks public proxies.
The HTTP surface exposes no SQL, connection URL, credentials or provider tools.
Migrations are operator commands; startup never migrates or launches a worker.

Read-only Railway project inventory found **no accessible Orchestrator project**.
No other project's services/configuration/data were inspected or changed. Essential
hosted control, private database/TCP exposure, authenticated owner OAuth/MCP, and
live worker-to-control connectivity are **unavailable or unverified**, not passed.
No provisioning, secret acquisition, live provider probe, deployment or spending
was performed. Existing local Codex capability evidence is not hosted availability.
Do not activate this factory until separately authorized resources/authentication,
TLS/proxy trust, private networking, restore and actual runner availability are
verified. See [minimum control contract](../../docs/hosted-control.md).
