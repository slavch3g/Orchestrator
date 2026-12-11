import hashlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr, ValidationError

from orchestrator.application.control import ControlDenied, ControlService, ReplayDenied
from orchestrator.control.auth import BearerAuthenticator, CredentialRecord
from orchestrator.control.hosted import create_hosted_app
from orchestrator.domain.control import (
    Action,
    Capability,
    ControlCommand,
    ControlEvent,
    ControlReply,
    ControlSnapshot,
    ManifestDraft,
    Principal,
)
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    IntakeTask,
    IssueIdentity,
    LinearIssue,
    issue_content_digest,
)
from orchestrator.settings import PrivateDatabaseSettings

NOW = datetime(2026, 12, 11, 12, tzinfo=UTC)
OWNER_TOKEN, WORKER_TOKEN = "test-owner-token-" * 4, "test-worker-token-" * 4
BATCH, WORKER = UUID(int=59), UUID(int=600)


def issue(number: int = 59) -> LinearIssue:
    return LinearIssue(
        identity=IssueIdentity(id=UUID(int=number), identifier=f"LLM-{number}"),
        project_id=ORCHESTRATOR_PROJECT,
        title="Approved issue",
        description="Exact acceptance",
        created_at=NOW - timedelta(days=1),
        state="Todo",
        state_type="unstarted",
        archived=False,
        parent_id=None,
        child_ids=(),
        dependencies=(),
    )


def draft() -> ManifestDraft:
    target = issue()
    return ManifestDraft(
        batch_id=BATCH,
        revision=1,
        project_id=ORCHESTRATOR_PROJECT,
        repository=ORCHESTRATOR_REPOSITORY,
        base_sha="b" * 40,
        policy_sha256="c" * 64,
        tasks=(
            IntakeTask(
                identity=target.identity,
                content_sha256=issue_content_digest(target),
                dependencies=(),
                risk="low",
                kind="ordinary",
            ),
        ),
        allowed_models=("codex-subscription:gpt-6.1",),
        valid_from=NOW - timedelta(minutes=1),
        expires_at=NOW + timedelta(hours=1),
        max_attempt_seconds=1800,
        max_corrections=3,
    )


class Safety:
    def __init__(self) -> None:
        self.issues = {issue().identity.id: issue()}
        self.idle = True

    def base_sha(self) -> str:
        return "b" * 40

    def policy_sha256(self) -> str:
        return "c" * 64

    def allowed_models(self) -> frozenset[str]:
        return frozenset({"codex-subscription:gpt-6.1"})

    def quiescent(self, batch_id: UUID) -> bool:
        return self.idle

    def issue(self, issue_id: UUID) -> LinearIssue | None:
        return self.issues.get(issue_id)


class MemoryStore:
    def __init__(self) -> None:
        self.events: list[ControlEvent] = []

    def read(self, batch_id: UUID) -> ControlSnapshot | None:
        found = [e.snapshot for e in self.events if e.snapshot.manifest.batch_id == batch_id]
        return found[-1] if found else None

    def evidence(self, batch_id: UUID) -> tuple[ControlEvent, ...]:
        return tuple(e for e in self.events if e.snapshot.manifest.batch_id == batch_id)

    def transact(
        self,
        command: ControlCommand,
        principal: Principal,
        now: datetime,
        transition: Callable[[ControlSnapshot | None], ControlSnapshot],
    ) -> ControlSnapshot:
        if any(e.request_id == command.request_id for e in self.events):
            raise ReplayDenied("replay")
        result = transition(self.read(command.batch_id()))
        self.events.append(
            ControlEvent(
                request_id=command.request_id,
                sequence=len(self.evidence(command.batch_id())) + 1,
                actor_kind=principal.kind,
                action=command.action,
                credential_id=principal.credential_id,
                actor=principal.subject,
                occurred_at=now,
                snapshot=result,
                worker_id=command.worker_id,
            )
        )
        return result


class Context:
    def __init__(self) -> None:
        self.now = NOW
        self.owner = Principal(
            credential_id=UUID(int=1),
            subject="owner",
            kind="owner",
            capabilities=frozenset({"read", "plan", "authorize", "pause", "cancel"}),
            valid_from=NOW - timedelta(minutes=1),
            expires_at=NOW + timedelta(hours=2),
        )
        self.worker = self.owner.model_copy(
            update={
                "credential_id": UUID(int=2),
                "subject": "worker",
                "kind": "worker",
                "capabilities": frozenset({"worker_connect"}),
                "worker_id": WORKER,
            }
        )
        self.records = tuple(
            CredentialRecord(token_sha256=hashlib.sha256(token.encode()).hexdigest(), principal=p)
            for token, p in [(OWNER_TOKEN, self.owner), (WORKER_TOKEN, self.worker)]
        )
        self.auth = BearerAuthenticator(lambda: self.records, lambda: self.now)
        self.owner = self.auth.authenticate(SecretStr(OWNER_TOKEN))
        self.worker = self.auth.authenticate(SecretStr(WORKER_TOKEN))
        self.safety, self.store = Safety(), MemoryStore()
        self.service = ControlService(self.store, self.auth, self.safety, lambda: self.now)
        self.client = TestClient(
            create_hosted_app(self.service, self.auth), base_url="https://control.example"
        )

    def command(self, action: Action, **changes: object) -> ControlCommand:
        current = self.store.read(BATCH)
        data: dict[str, object] = {
            "request_id": uuid4(),
            "action": action,
            "expected_version": current.version if current else 0,
        }
        if action == "plan":
            data["draft"] = draft()
        else:
            data["manifest"] = draft().reference()
        if action == "worker_connect":
            data["worker_id"] = WORKER
        data.update(changes)
        return ControlCommand.model_validate(data)

    def post(self, command: ControlCommand, token: str = OWNER_TOKEN) -> ControlReply:
        response = self.client.post(
            "/v1/commands",
            json=command.model_dump(mode="json"),
            headers={"Authorization": "Bearer " + token},
        )
        assert response.status_code == 200, response.text
        return ControlReply.model_validate(response.json())

    def ready(self) -> None:
        self.post(self.command("plan"))
        self.post(self.command("authorize"))


def test_exact_manifest_auth_pause_cancel_worker_and_audit() -> None:
    c = Context()
    planned = c.post(c.command("plan"))
    assert planned.snapshot.approved_manifest is None and not planned.execution_allowed
    authorized = c.post(c.command("authorize"))
    assert authorized.snapshot.approved_manifest == draft().reference()
    assert c.post(c.command("worker_connect"), WORKER_TOKEN).worker_id == WORKER
    assert c.post(c.command("pause")).stop_required
    assert c.post(c.command("worker_connect"), WORKER_TOKEN).stop_required
    assert c.post(c.command("cancel")).stop_required
    assert c.post(c.command("worker_connect"), WORKER_TOKEN).stop_required
    headers = {"Authorization": "Bearer " + OWNER_TOKEN}
    evidence = c.client.get(f"/v1/batches/{BATCH}/evidence", headers=headers)
    assert evidence.status_code == 200 and len(evidence.json()) == 7
    assert OWNER_TOKEN not in evidence.text and WORKER_TOKEN not in evidence.text
    assert c.client.get(f"/v1/batches/{BATCH}", headers=headers).json()["state"] == "cancelled"


@pytest.mark.parametrize("token", ["", "bogus", "x" * 64])
def test_missing_or_invalid_authentication_has_no_effect(token: str) -> None:
    c = Context()
    response = c.client.post(
        "/v1/commands",
        json=c.command("plan").model_dump(mode="json"),
        headers={"Authorization": "Bearer " + token},
    )
    assert response.status_code == 401 and not c.store.events


def test_expired_revoked_credentials_and_plain_http_fail_closed() -> None:
    c = Context()
    c.now = NOW + timedelta(hours=3)
    with pytest.raises(ControlDenied):
        c.auth.authenticate(SecretStr(OWNER_TOKEN))
    c.now = NOW
    c.records = ()
    with pytest.raises(ControlDenied):
        c.auth.authenticate(SecretStr(OWNER_TOKEN))
    insecure = TestClient(create_hosted_app(c.service, c.auth), base_url="http://control.example")
    assert insecure.get(f"/v1/batches/{BATCH}").status_code == 400


@pytest.mark.parametrize("action", ["plan", "authorize", "pause", "cancel"])
def test_worker_cannot_invoke_owner_or_operator_commands(action: Action) -> None:
    c = Context()
    c.ready()
    with pytest.raises(ControlDenied):
        c.service.execute(c.worker, c.command(action))
    assert len(c.store.events) == 2


@pytest.mark.parametrize("capability", ["read", "plan", "authorize", "pause", "cancel"])
def test_capability_is_not_inferred_from_role(capability: Capability) -> None:
    c = Context()
    limited = c.owner.model_copy(update={"capabilities": frozenset()})
    c.records = (c.records[0].model_copy(update={"principal": limited}),)
    if capability == "read":
        with pytest.raises(ControlDenied):
            c.service.status(limited, BATCH)
    else:
        with pytest.raises(ControlDenied):
            c.service.execute(limited, c.command(capability))


def test_authorization_requires_owner_even_with_forged_role_capability() -> None:
    c = Context()
    c.post(c.command("plan"))
    operator = c.owner.model_copy(update={"kind": "operator"})
    c.records = (c.records[0].model_copy(update={"principal": operator}),)
    with pytest.raises(ControlDenied):
        c.service.execute(operator, c.command("authorize"))


@pytest.mark.parametrize(
    "field,value",
    [
        ("project_id", UUID(int=999)),
        ("repository", "other/repository"),
        ("base_sha", "d" * 40),
        ("policy_sha256", "d" * 64),
        ("allowed_models", ("metered:unapproved",)),
        ("expires_at", NOW - timedelta(seconds=1)),
    ],
)
def test_manifest_scope_base_policy_model_and_staleness(field: str, value: object) -> None:
    c = Context()
    changed = draft().model_copy(update={field: value})
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, c.command("plan", draft=changed))
    assert not c.store.events


@pytest.mark.parametrize(
    "field,value", [("kind", "nested"), ("kind", "exceptional"), ("risk", "high")]
)
def test_unsupported_autonomous_task_denied_before_authorization(field: str, value: str) -> None:
    c = Context()
    changed = draft().model_copy(
        update={"tasks": (draft().tasks[0].model_copy(update={field: value}),)}
    )
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, c.command("plan", draft=changed))


@pytest.mark.parametrize("change", ["content", "unknown", "nested", "dependency"])
def test_changed_unknown_nested_or_unready_issue_rejects_authorization(change: str) -> None:
    c = Context()
    c.post(c.command("plan"))
    target = issue()
    if change == "unknown":
        c.safety.issues = {}
    else:
        values: dict[str, object] = {
            "content": {"description": "Unapproved new content"},
            "nested": {"parent_id": UUID(int=2)},
            "dependency": {"dependencies": (issue(2).identity,)},
            "started": {"state": "In Progress", "state_type": "started"},
        }
        c.safety.issues[target.identity.id] = target.model_copy(update=values[change])  # type: ignore[arg-type]
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, c.command("authorize"))
    assert len(c.store.events) == 1


def test_replay_stale_version_manifest_and_worker_identity_are_denied() -> None:
    c = Context()
    command = c.command("plan")
    c.post(command)
    with pytest.raises(ReplayDenied):
        c.service.execute(c.owner, command)
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, c.command("authorize", expected_version=0))
    with pytest.raises(ControlDenied):
        c.service.execute(
            c.owner,
            c.command(
                "authorize", manifest=draft().reference().model_copy(update={"sha256": "f" * 64})
            ),
        )
    c.post(c.command("authorize"))
    with pytest.raises(ControlDenied):
        c.service.execute(c.worker, c.command("worker_connect", worker_id=UUID(int=999)))
    c.safety.issues[issue().identity.id] = issue().model_copy(
        update={"description": "Managed synchronization changed digest"}
    )
    with pytest.raises(ControlDenied):
        c.service.execute(c.worker, c.command("worker_connect"))


def test_refresh_is_explicit_new_revision_and_needs_new_owner_authorization() -> None:
    c = Context()
    c.ready()
    updated = draft().model_copy(update={"revision": 2})
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, c.command("plan", draft=updated))
    c.post(c.command("pause"))
    c.safety.idle = False
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, c.command("plan", draft=updated))
    c.safety.idle = True
    planned = c.post(c.command("plan", draft=updated))
    assert planned.snapshot.state == "planned" and planned.snapshot.approved_by is None
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, c.command("authorize"))
    command = c.command("authorize", manifest=updated.reference())
    assert c.post(command).snapshot.approved_manifest == updated.reference()


def test_cancelled_batch_cannot_be_resumed_or_replanned() -> None:
    c = Context()
    c.ready()
    c.post(c.command("cancel"))
    for command in [
        c.command("authorize"),
        c.command("pause"),
        c.command("plan", draft=draft().model_copy(update={"revision": 2})),
    ]:
        with pytest.raises(ControlDenied):
            c.service.execute(c.owner, command)


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://user:secret@public.proxy.rlwy.net:1234/db",
        "postgresql+psycopg://user:secret@127.0.0.1/db",
        "postgresql+psycopg://user:secret@db.railway.internal/db?host=public.example",
    ],
)
def test_hosted_database_rejects_public_raw_access_and_query_overrides(url: str) -> None:
    with pytest.raises(ValidationError) as error:
        PrivateDatabaseSettings(database_url=SecretStr(url), _env_file=None)
    assert "secret" not in str(error.value)


def test_hosted_database_accepts_private_configuration_without_connecting() -> None:
    settings = PrivateDatabaseSettings(
        database_url=SecretStr("postgresql+psycopg://user:secret@db.railway.internal/db"),
        _env_file=None,
    )
    assert "secret" not in repr(settings)


def test_no_raw_sql_mcp_shell_merge_or_credential_endpoints_and_no_secret_echo() -> None:
    c = Context()
    for path in ["/sql", "/mcp", "/shell", "/merge", "/credentials", "/docs", "/openapi.json"]:
        assert c.client.post(path).status_code == 404
    payload = c.command("plan").model_dump(mode="json")
    payload["credential"] = "should-never-echo"
    response = c.client.post("/v1/commands", json=payload)
    assert response.status_code == 422 and "should-never-echo" not in response.text


@pytest.mark.parametrize(
    "field,value", [("project_id", UUID(int=999)), ("repository", "other/repo")]
)
def test_outer_command_and_authenticated_principal_scope_cannot_be_spoofed(
    field: str, value: object
) -> None:
    c = Context()
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, c.command("plan").model_copy(update={field: value}))
    changed = c.owner.model_copy(update={field: value})
    c.records = (c.records[0].model_copy(update={"principal": changed}),)
    with pytest.raises(ControlDenied):
        c.service.execute(changed, c.command("plan"))
    assert not c.store.events


def test_authority_loss_during_policy_validation_rolls_back() -> None:
    c = Context()

    def revoke(batch_id: UUID) -> bool:
        c.records = ()
        return True

    c.safety.quiescent = revoke  # type: ignore[method-assign]
    with pytest.raises(ControlDenied):
        c.service.execute(c.owner, c.command("plan"))
    assert not c.store.events


def test_expired_manifest_worker_connection_returns_stop_without_execution() -> None:
    c = Context()
    c.ready()
    c.now = NOW + timedelta(hours=1, seconds=1)
    result = c.service.execute(c.worker, c.command("worker_connect"))
    assert result.stop_required and not result.execution_allowed


def test_explicit_refresh_handles_started_issue_without_requeueing_or_write_grants() -> None:
    from orchestrator.integrations.control_intake import ControlIntakeAuthority
    from orchestrator.integrations.linear_intake import IntakeRejected, LinearIntakeAdapter
    from tests.unit.test_linear_intake import MockLinear

    c = Context()
    authority = ControlIntakeAuthority(c.store, lambda: c.now, c.safety)
    assert authority.current(BATCH) is None
    c.ready()
    approved = authority.current(BATCH)
    assert approved is not None and approved.reference == draft().reference()
    adapter = LinearIntakeAdapter(MockLinear((issue(),)), authority, lambda: c.now)
    assert adapter.intake(approved.reference, issue().identity).manifest == approved.reference
    updated = issue().model_copy(
        update={
            "description": "New managed synchronization evidence",
            "state": "In Progress",
            "state_type": "started",
        }
    )
    c.safety.issues[updated.identity.id] = updated
    c.post(c.command("pause"))
    assert authority.current(BATCH) is None
    revised = draft().model_copy(
        update={
            "revision": 2,
            "tasks": (
                draft()
                .tasks[0]
                .model_copy(update={"content_sha256": issue_content_digest(updated)}),
            ),
        }
    )
    planned = c.post(c.command("plan", draft=revised))
    assert planned.snapshot.approved_manifest is None and authority.current(BATCH) is None
    c.post(c.command("authorize", manifest=revised.reference()))
    assert authority.current(BATCH) is not None
    adapter = LinearIntakeAdapter(MockLinear((updated,)), authority, lambda: c.now)
    with pytest.raises(IntakeRejected, match="eligible"):
        adapter.intake(revised.reference(), updated.identity)
    c.post(c.command("cancel", manifest=revised.reference()))
    assert authority.current(BATCH) is None


def test_worker_polling_cannot_invalidate_concurrent_operator_cancellation() -> None:
    c = Context()
    c.ready()
    cancel = c.command("cancel")
    previous = c.store.read(BATCH)
    for _ in range(3):
        c.post(c.command("worker_connect"), WORKER_TOKEN)
    assert c.store.read(BATCH) == previous
    assert c.post(cancel).snapshot.state == "cancelled"
    assert [e.sequence for e in c.store.evidence(BATCH)] == list(range(1, 7))


def test_private_server_assembly_revalidates_settings_and_never_connects_on_startup() -> None:
    from orchestrator.control.hosted import create_private_control_app

    c = Context()
    forged = PrivateDatabaseSettings.model_construct(
        database_url=SecretStr("postgresql+psycopg://user:secret@public.example/db")
    )
    with pytest.raises(ValidationError):
        create_private_control_app(forged, c.auth, c.safety)
    private = PrivateDatabaseSettings(
        database_url=SecretStr("postgresql+psycopg://user:secret@db.railway.internal/db"),
        _env_file=None,
    )
    with TestClient(
        create_private_control_app(private, c.auth, c.safety), base_url="https://control.example"
    ) as client:
        assert client.get("/docs").status_code == 404


@pytest.mark.parametrize("version", [0, 2])
def test_unsupported_wire_schema_version_cannot_mutate_state(version: int) -> None:
    c = Context()
    body = c.command("plan").model_dump(mode="json")
    body["schema_version"] = version
    response = c.client.post(
        "/v1/commands", json=body, headers={"Authorization": "Bearer " + OWNER_TOKEN}
    )
    assert response.status_code == 422 and not c.store.events
