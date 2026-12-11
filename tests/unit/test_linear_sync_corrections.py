import hashlib

import pytest

from orchestrator.application.linear_sync import BEGIN, END, STATE, SyncConflict, desired_state
from orchestrator.domain.linear_sync import IssueProjection
from orchestrator.integrations.linear_sync import LinearSyncAdapter
from tests.unit.test_linear_sync import (
    IDENTITY,
    MANIFEST,
    ORIGINAL,
    Client,
    Source,
    context,
    proof,
    record,
)

__all__ = ["context"]


@pytest.mark.parametrize(
    "corruption",
    ["deleted", "both_markers", "orphan_state", "only_begin", "only_end", "stripped_state"],
)
@pytest.mark.parametrize("history_change", ["missing_attempt", "rewritten_estimate", "stale"])
def test_missing_markers_never_reinitialize_trusted_history(
    context: tuple[Source, Client, LinearSyncAdapter],
    corruption: str,
    history_change: str,
) -> None:
    source, client, adapter = context
    adapter.reconcile(IDENTITY, MANIFEST)
    source.advance(stage="paused")
    adapter.reconcile(IDENTITY, MANIFEST)
    persisted = client.checkpoints.state
    body = client.view.description
    if corruption == "deleted":
        body = ORIGINAL
    elif corruption == "both_markers":
        body = body.replace(BEGIN, "").replace(END, "")
    elif corruption == "orphan_state":
        body = ORIGINAL + "\n" + STATE + "orphan -->"
    elif corruption == "only_begin":
        body = body.replace(BEGIN, "")
    elif corruption == "only_end":
        body = body.replace(END, "")
    else:
        body = body.replace(STATE, "stripped-state:")
    client.view = client.view.model_copy(update={"description": body})
    assert source.value is not None
    if history_change == "missing_attempt":
        source.advance(attempts=())
    elif history_change == "rewritten_estimate":
        old = source.value.projection.estimates[0]
        source.advance(estimates=(old.model_copy(update={"assumptions": "rewritten baseline"}),))
    else:
        source.value = source.value.model_copy(
            update={"projection": source.value.projection.model_copy(update={"revision": 1})}
        )
    with pytest.raises(SyncConflict):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert client.view.description == body and len(client.writes) == 2
    assert client.checkpoints.state == persisted


def test_complete_deletion_is_rejected_even_with_unchanged_authority(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    _, client, adapter = context
    adapter.reconcile(IDENTITY, MANIFEST)
    client.view = client.view.model_copy(update={"description": ORIGINAL})
    with pytest.raises(SyncConflict, match="persisted managed history"):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert len(client.writes) == 1


def test_first_initialization_orphan_state_is_not_silently_adopted(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    _, client, adapter = context
    client.view = client.view.model_copy(update={"description": ORIGINAL + STATE + "orphan -->"})
    with pytest.raises(SyncConflict, match="unregistered"):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert client.checkpoints.state is None and not client.writes


def test_crash_before_write_reuses_persisted_intent(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    source, client, adapter = context
    assert source.value is not None
    projection = source.value.projection
    prepared = client.checkpoints.prepare(
        IDENTITY, projection, hashlib.sha256(ORIGINAL.encode()).hexdigest(), None
    )
    assert not prepared.confirmed
    assert adapter.reconcile(IDENTITY, MANIFEST).changed
    assert client.checkpoints.state is not None and client.checkpoints.state.confirmed
    assert not adapter.reconcile(IDENTITY, MANIFEST).changed
    assert len(client.writes) == 1


def completed() -> IssueProjection:
    return IssueProjection(
        revision=1,
        stage="merged",
        attempts=(
            record(outcome="passed"),
            record("rev-1", role="REV", outcome="passed"),
            record("cleanup-1", operation="cleanup", outcome="passed", merge_sha="e" * 40),
        ),
        integration=proof(
            merge_sha="e" * 40,
            remote_cleanup_verified=True,
            local_cleanup_verified=True,
            cleanup_logged=True,
            cleanup_attempt_id="cleanup-1",
        ),
    )


@pytest.mark.parametrize("attempt_id", ["dev-1", "rev-1", "cleanup-1"])
@pytest.mark.parametrize(
    "change",
    [
        {"candidate_sha": "f" * 40},
        {"base_sha": "f" * 40},
        {"outcome": None},
        {"outcome": "failed"},
        {"merge_sha": "f" * 40},
    ],
)
def test_done_rejects_stale_or_contradictory_integrated_attempts(
    attempt_id: str, change: dict[str, object]
) -> None:
    value = completed()
    altered = tuple(
        a.model_copy(update=change) if a.attempt_id == attempt_id else a for a in value.attempts
    )
    with pytest.raises(SyncConflict):
        desired_state(value.model_copy(update={"attempts": altered}))


@pytest.mark.parametrize("missing", ["dev-1", "rev-1", "cleanup-1"])
def test_done_requires_named_successful_role_and_cleanup_records(missing: str) -> None:
    value = completed()
    with pytest.raises(SyncConflict):
        desired_state(
            value.model_copy(
                update={"attempts": tuple(a for a in value.attempts if a.attempt_id != missing)}
            )
        )


def test_cleanup_for_same_head_base_but_other_merge_is_rejected() -> None:
    value = completed()
    assert desired_state(value) == ("Done", None)
    assert value.integration is not None
    invalid_proofs: list[dict[str, object]] = [
        {"merge_sha": "f" * 40},
        {"dev_attempt_id": None},
        {"rev_attempt_id": "cleanup-1"},
    ]
    for changed in invalid_proofs:
        with pytest.raises(SyncConflict):
            desired_state(
                value.model_copy(
                    update={"integration": value.integration.model_copy(update=changed)}
                )
            )
    cleanup = value.attempts[-1].model_copy(update={"merge_sha": None})
    with pytest.raises(SyncConflict):
        desired_state(value.model_copy(update={"attempts": (*value.attempts[:-1], cleanup)}))
