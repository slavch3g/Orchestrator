"""Finalized independent REV regressions for current scope and credential binding."""

import hashlib
from typing import Literal
from uuid import UUID

import pytest
from pydantic import SecretStr

from orchestrator.application.control import ControlDenied
from orchestrator.control.auth import BearerAuthenticator, CredentialRecord
from orchestrator.domain.control import Action, Principal
from orchestrator.domain.intake import LinearIssue
from orchestrator.integrations.control_intake import ControlIntakeAuthority
from orchestrator.integrations.linear_intake import IntakeRejected, LinearIntakeAdapter
from tests.unit.test_control_plane import BATCH, OWNER_TOKEN, Context, draft, issue
from tests.unit.test_linear_intake import MockLinear


@pytest.mark.parametrize("fact", ["base_sha", "policy_sha256", "allowed_models"])
@pytest.mark.parametrize("missing", [False, True])
def test_approved_intake_denies_changed_or_missing_current_trusted_facts(
    monkeypatch: pytest.MonkeyPatch,
    fact: str,
    missing: bool,
) -> None:
    c = Context()
    c.ready()
    authority = ControlIntakeAuthority(c.store, lambda: c.now, c.safety)
    adapter = LinearIntakeAdapter(MockLinear((issue(),)), authority, lambda: c.now)
    original = authority.current(BATCH)
    assert original is not None
    before = tuple(c.store.events)
    value: object = (
        None
        if missing
        else (
            frozenset({"different-model"})
            if fact == "allowed_models"
            else "d" * (40 if fact == "base_sha" else 64)
        )
    )
    with monkeypatch.context() as patch:
        patch.setattr(c.safety, fact, lambda: value)
        assert authority.current(BATCH) is None
        with pytest.raises(IntakeRejected, match="authorization"):
            adapter.intake(draft().reference(), issue().identity)
    assert authority.current(BATCH) == original
    assert adapter.intake(draft().reference(), issue().identity).manifest == draft().reference()
    assert tuple(c.store.events) == before  # No refresh, reapproval or write.


def test_missing_or_unavailable_safety_never_projects_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = Context()
    c.ready()
    assert ControlIntakeAuthority(c.store, lambda: c.now).current(BATCH) is None

    def unavailable() -> str:
        raise OSError("trusted policy unavailable")

    monkeypatch.setattr(c.safety, "policy_sha256", unavailable)
    assert ControlIntakeAuthority(c.store, lambda: c.now, c.safety).current(BATCH) is None


@pytest.mark.parametrize(
    "action", ["plan", "authorize", "pause", "cancel", "read", "evidence", "worker_connect"]
)
@pytest.mark.parametrize("change", ["rotation", "revocation"])
def test_original_authenticated_context_rejects_rotated_or_revoked_credential(
    action: Action | Literal["read", "evidence"],
    change: str,
) -> None:
    c = Context()
    if action == "authorize":
        c.post(c.command("plan"))
    elif action != "plan":
        c.ready()
    principal = c.worker if action == "worker_connect" else c.owner
    index = 1 if action == "worker_connect" else 0
    before = tuple(c.store.events)
    record = c.records[index]
    if change == "rotation":
        # The configured principal, credential ID and all permissions stay identical.
        changed = record.model_copy(
            update={
                "token_sha256": hashlib.sha256(b"test-rotated-token-material-00000000").hexdigest()
            }
        )
        c.records = tuple(changed if n == index else r for n, r in enumerate(c.records))
        assert c.auth.current(principal.credential_id) != principal
        assert changed.principal == record.principal
    else:
        c.records = tuple(r for n, r in enumerate(c.records) if n != index)
    with pytest.raises(ControlDenied):
        if action == "read":
            c.service.status(principal, BATCH)
        elif action == "evidence":
            c.service.evidence(principal, BATCH)
        else:
            c.service.execute(principal, c.command(action))
    assert tuple(c.store.events) == before


def test_unchanged_authenticated_binding_remains_valid_and_is_never_serialized() -> None:
    c = Context()
    original = c.auth.authenticate(SecretStr(OWNER_TOKEN))
    assert c.auth.current(original.credential_id) == original == c.owner
    c.ready()
    assert c.service.status(original, BATCH).state == "authorized"
    fingerprint = original.credential_fingerprint
    assert fingerprint is not None
    for rendered in [
        repr(original),
        original.model_dump_json(),
        str(original.model_dump()),
        str(c.service.evidence(original, BATCH)),
    ]:
        assert fingerprint not in rendered and OWNER_TOKEN not in rendered
    # A serialized principal is intentionally not an authentication context.
    unbound = Principal.model_validate(original.model_dump())
    with pytest.raises(ControlDenied):
        c.service.status(unbound, BATCH)


def test_rotation_during_manifest_checks_rejects_old_request_but_new_token_can_authenticate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = Context()
    old = c.owner
    new_token = "test-fresh-rotated-token-" * 3

    def rotate(batch_id: UUID) -> bool:
        c.records = (
            c.records[0].model_copy(
                update={"token_sha256": hashlib.sha256(new_token.encode()).hexdigest()}
            ),
            c.records[1],
        )
        return True

    with monkeypatch.context() as patch:
        patch.setattr(c.safety, "quiescent", rotate)
        with pytest.raises(ControlDenied):
            c.service.execute(old, c.command("plan"))
    assert not c.store.events
    with pytest.raises(ControlDenied):
        c.auth.authenticate(SecretStr(OWNER_TOKEN))
    current = c.auth.authenticate(SecretStr(new_token))
    assert current.credential_id == old.credential_id and current != old
    assert c.service.execute(current, c.command("plan")).snapshot.state == "planned"


@pytest.mark.parametrize(
    "models", [frozenset(), "codex-subscription:gpt-6.1", ["codex-subscription:gpt-6.1"]]
)
def test_empty_or_malformed_trusted_model_information_denies_intake(
    monkeypatch: pytest.MonkeyPatch,
    models: object,
) -> None:
    c = Context()
    c.ready()
    monkeypatch.setattr(c.safety, "allowed_models", lambda: models)
    assert ControlIntakeAuthority(c.store, lambda: c.now, c.safety).current(BATCH) is None


def test_intake_readback_rejects_base_change_during_issue_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = Context()
    c.ready()
    client = MockLinear((issue(),))
    original = client.issue

    def read(issue_id: UUID) -> LinearIssue | None:
        observed = original(issue_id)
        monkeypatch.setattr(c.safety, "base_sha", lambda: "d" * 40)
        return observed

    monkeypatch.setattr(client, "issue", read)
    adapter = LinearIntakeAdapter(
        client, ControlIntakeAuthority(c.store, lambda: c.now, c.safety), lambda: c.now
    )
    with pytest.raises(IntakeRejected, match="authorization"):
        adapter.intake(draft().reference(), issue().identity)


def test_rotation_between_token_verification_and_current_read_rejects_authentication() -> None:
    c = Context()
    old = c.records
    replacement = old[0].model_copy(
        update={"token_sha256": hashlib.sha256(b"test-rotated-token-material-00000000").hexdigest()}
    )
    reads = 0

    def records() -> tuple[CredentialRecord, ...]:
        nonlocal reads
        reads += 1
        return old if reads == 1 else (replacement, old[1])

    auth = BearerAuthenticator(records, lambda: c.now)
    with pytest.raises(ControlDenied):
        auth.authenticate(SecretStr(OWNER_TOKEN))
