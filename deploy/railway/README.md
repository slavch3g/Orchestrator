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
