# Persistent queue — LLM-43

Internal `application.job_queue.JobQueue` is implemented by `PostgresJobQueue`.
It stores jobs and reserves one active attempt; no control endpoint, worker
dispatch, provider call or authorization service is activated. Scope is strictly
Orchestrator. Migration `0002` adds three orchestration tables:

| Table | Persisted purpose |
| --- | --- |
| jobs | UUID and unique enqueue key; project/repository/issue/batch; manifest revision/hash, scope hash, policy revision, base SHA; role/provider/model/reasoning; availability, expiry, budget, state and UTC creation. |
| attempts | Caller-supplied stable UUID; job/attempt-number uniqueness; worker, leased state, selected role/provider/model/reasoning, UTC claim and bounded deadline. |
| execution_slot | Seeded singleton row 1 and FK to its active attempt. Reservation persists across connections/process restarts. |

`enqueue(JobSpec)` atomically inserts or returns the original job for an identical
idempotency key/payload. A different payload raises `IdempotencyConflict`, even
after the job has been claimed. Concurrent duplicate inserts cannot create more
than one job. Records contain references, not prompts, credentials or transcripts.
Manifest/scope hashes are references to approvals to be verified by later gates;
their presence never proves approval.

`claim(worker_id, attempt_id)` runs one READ COMMITTED transaction:

1. Lock singleton row 1. Its absence raises an error; it never means free capacity.
2. An existing attempt ID returns the same historical claim for the same worker;
   another worker raises an idempotency conflict. Replay never grants a new turn,
   renews a deadline or bypasses expiry/authorization checks at later dispatch.
3. If already reserved, return no new claim. No automatic release on elapsed time,
   crash, reconnect, worker loss or reservation deadline expiry.
4. Mark expired queued jobs, then select an available unexpired queued row with
   FOR UPDATE SKIP LOCKED, ordered by available_at, created_at and UUID. Recheck
   database clock after its lock before reservation. Expiry is eligibility at
   claim time, not permission to execute until/after that timestamp.
5. Insert leased attempt 1, set job leased and set the singleton FK atomically.
   Attempt deadline is min(job expiry, database claim time + budget ≤ 1800s).

The slot serializes all DEV/REV/SUP claimers. A partial unique index independently
rejects a second leased attempt even if another SQL writer bypasses the repository.
Constraint checks enforce singleton identity, fixed project/repository/provider,
states/roles, references and time bounds. Failure rolls back job, attempt and slot
together. `get_job`/`get_attempt` are read-only; a fresh repository/engine reconnect
retrieves persisted records. Scheduling order beyond availability/FIFO belongs to
later scheduler integration.

There is deliberately no release/retry/completion API here. LLM-44 must add fenced
leases, heartbeat and verified-stop recovery before releasing an unsafe reservation;
later children implement approval/quota/funding/dispatch gates. A claimed attempt
is **not** authorized to run, and the worker remains disabled. No later child is
authorized by this implementation. Database request timeout/operational monitoring
and cross-service orchestration remain later control/worker responsibilities.

## Migration and validation

Run the normal explicit `make migrate` operator command for local development.
Migration 0002 creates only these tables/indexes and seeds the free singleton.
Its explicit downgrade drops these queue tables/data; review and back up durable
data before any non-test downgrade. There is no CASCADE or hosted migration here.
Alembic metadata imports the queue tables for drift checks; imports never connect.

`make test` runs actual loopback orchestrator_test PostgreSQL integration checks:
concurrent identical enqueues, conflicting replay, eight simultaneous claimers
across roles, reconnect/fresh-process persistence, stable claim replay, unavailable/expired jobs,
bounded deadlines, injected transaction failure, direct-SQL duplicate-active
rejection and missing-singleton failure. Migration upgrade/downgrade/re-upgrade and
Alembic parity remain required. Fixture cleanup is restricted by the existing
loopback/name/query guard and touches only the isolated test database.

Engineering Playbook revision 2: this child PR targets llm-11-scheduler. Its merge
requires exact head/base CI, independent REV and authorization. Keep the parent
until all seven child integrations, full regression, final independent REV and
its own PR to develop; clean each merged child without deleting the parent.
