import hashlib
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from orchestrator.application.linear_sync import (
    BEGIN,
    END,
    SyncConflict,
    canonical_projection,
    desired_state,
    reconcile_description,
    render_block,
    validate_attempt_update,
    variance,
)
from orchestrator.domain.intake import (
    ORCHESTRATOR_PROJECT,
    ORCHESTRATOR_REPOSITORY,
    REQUIREMENTS_V1,
    IssueIdentity,
    ManifestReference,
    acceptance_content_digest,
)
from orchestrator.domain.linear_sync import (
    GENERAL_TEAM,
    AgentPhase,
    AttemptRecord,
    AuthorizedIssueProjection,
    EstimateRevision,
    IntegrationEvidence,
    IssueProjection,
    LinearSyncPatch,
    LinearSyncView,
    PhaseCatalog,
    PhaseLabel,
    SyncCheckpoint,
    SyncGrant,
)
from orchestrator.integrations.linear_sync import LinearSyncAdapter
from orchestrator.persistence.sync_checkpoints import prepare_checkpoint

NOW = datetime(2026, 12, 11, 11, tzinfo=UTC)
IDENTITY = IssueIdentity(id=UUID(int=55), identifier="LLM-55")
MANIFEST = ManifestReference(batch_id=UUID(int=1), revision=1, sha256="a" * 64)
ROADMAP, UNRELATED, RETIRED = UUID(int=200), UUID(int=201), UUID(int=202)
HEAD, BASE = "b" * 40, "c" * 40
ORIGINAL = (
    "Requirements remain exact.\n\n## Agent execution log\nHistorical manual row: unknown time."
)


def record(attempt_id: str = "dev-1", **changes: object) -> AttemptRecord:
    value: dict[str, object] = {
        "attempt_id": attempt_id,
        "revision": 1,
        "role": "DEV",
        "correction": 0,
        "candidate_sha": HEAD,
        "base_sha": BASE,
    }
    value.update(changes)
    return AttemptRecord.model_validate(value)


def estimate(revision: int = 1, **changes: object) -> EstimateRevision:
    value: dict[str, object] = {
        "revision": revision,
        "estimated_at": NOW - timedelta(hours=1),
        "dev_minutes": "20",
        "rev_minutes": "7",
        "dev_correction_minutes": "4",
        "rev_correction_minutes": "1",
        "dev_model": "planned-dev",
        "rev_model": "planned-rev",
        "dev_reasoning": "Extra High",
        "rev_reasoning": "Extra High",
        "assumptions": "Original estimate before execution",
    }
    value.update(changes)
    return EstimateRevision.model_validate(value)


def proof(**changes: object) -> IntegrationEvidence:
    value: dict[str, object] = {
        "head_sha": HEAD,
        "base_sha": BASE,
        "acceptance_passed": True,
        "ci_passed": True,
        "independent_rev_passed": True,
        "merge_authorized": True,
        "dev_attempt_id": "dev-1",
        "rev_attempt_id": "rev-1",
    }
    value.update(changes)
    return IntegrationEvidence.model_validate(value)


class Source:
    def __init__(self) -> None:
        self.value: AuthorizedIssueProjection | None = AuthorizedIssueProjection(
            grant=SyncGrant(
                manifest=MANIFEST,
                identity=IDENTITY,
                project_id=ORCHESTRATOR_PROJECT,
                repository=ORCHESTRATOR_REPOSITORY,
                valid_from=NOW - timedelta(minutes=1),
                expires_at=NOW + timedelta(hours=1),
                allow_sync=True,
                approved_content_sha256=acceptance_content_digest("Issue", ORIGINAL),
            ),
            projection=IssueProjection(
                revision=1, stage="dev", attempts=(record(),), estimates=(estimate(),)
            ),
        )
        self.reads = 0
        self.revoke_on_second = False

    def current(self, identity: IssueIdentity) -> AuthorizedIssueProjection | None:
        assert identity == IDENTITY
        self.reads += 1
        if self.revoke_on_second and self.reads == 2:
            self.value = None
        return self.value

    def advance(self, **changes: object) -> None:
        assert self.value is not None
        value = self.value.projection.model_dump()
        value.update(revision=self.value.projection.revision + 1)
        value.update(changes)
        self.value = self.value.model_copy(
            update={"projection": IssueProjection.model_validate(value)}
        )


class MemoryCheckpoints:
    def __init__(self) -> None:
        self.state: SyncCheckpoint | None = None

    def read(self, identity: IssueIdentity) -> SyncCheckpoint | None:
        return self.state

    def prepare(
        self,
        identity: IssueIdentity,
        projection: IssueProjection,
        initial_digest: str,
        expected: SyncCheckpoint | None,
        *,
        recovery: bool = False,
        expected_issue_version: str | None = None,
    ) -> SyncCheckpoint:
        if expected != self.state:
            raise SyncConflict("concurrent checkpoint change")
        self.state = prepare_checkpoint(
            identity,
            projection,
            initial_digest,
            self.state,
            recovery=recovery,
            expected_issue_version=expected_issue_version,
        )
        return self.state

    def confirm(self, expected: SyncCheckpoint) -> SyncCheckpoint:
        if expected != self.state:
            raise SyncConflict("concurrent checkpoint confirmation")
        if not expected.confirmed:
            self.state = expected.model_copy(
                update={"generation": expected.generation + 1, "confirmed": True}
            )
        assert self.state is not None
        return self.state


class Client:
    def __init__(self) -> None:
        self.source: Source | None = None
        self.checkpoints = MemoryCheckpoints()
        self.revoke_at_write = False
        self.catalog = PhaseCatalog(
            team_id=GENERAL_TEAM,
            group="Agent phase",
            group_type="singleSelect",
            labels=tuple(
                PhaseLabel(id=UUID(int=10 + i), name=phase) for i, phase in enumerate(AgentPhase)
            ),
            retired_phase_ids=(RETIRED,),
        )
        self.view = LinearSyncView(
            identity=IDENTITY,
            project_id=ORCHESTRATOR_PROJECT,
            team_id=GENERAL_TEAM,
            title="Issue",
            description=ORIGINAL,
            status="In Progress",
            label_ids=(ROADMAP, UNRELATED),
            version="1",
            archived=False,
        )
        self.unrelated_fields = {"assignee": "unchanged", "priority": 2}
        self.writes: list[LinearSyncPatch] = []
        self.issue_reads = 0
        self.conflict = False
        self.crash_after_write = False

    def issue(self, identity: IssueIdentity) -> LinearSyncView:
        self.issue_reads += 1
        return self.view

    def phase_catalog(self) -> PhaseCatalog:
        return self.catalog

    def apply_if_unchanged(
        self, expected: LinearSyncView, patch: LinearSyncPatch, grant: SyncGrant
    ) -> bool:
        assert grant.allow_sync and grant.identity == IDENTITY and patch.manifest == grant.manifest
        assert self.source is not None
        if self.revoke_at_write:
            self.source.value = None
        current = self.source.value
        if current is None or current.grant != grant:
            return False
        projection = canonical_projection(current.projection)
        checkpoint = self.checkpoints.read(IDENTITY)
        if checkpoint is None or checkpoint.generation != patch.checkpoint_generation:
            return False
        if (
            projection.revision != patch.projection_revision
            or hashlib.sha256(projection.model_dump_json().encode()).hexdigest()
            != patch.projection_sha256
        ):
            return False
        if self.conflict:
            self.view = self.view.model_copy(
                update={
                    "description": self.view.description + "\nExternal edit",
                    "version": "external",
                }
            )
            return False
        if expected != self.view:
            return False
        self.writes.append(patch)
        self.view = self.view.model_copy(
            update={
                "status": patch.status,
                "label_ids": patch.label_ids,
                "description": patch.description,
                "version": str(len(self.writes) + 1),
            }
        )
        if self.crash_after_write:
            self.crash_after_write = False
            raise ConnectionError("simulated lost acknowledgement")
        return True


@pytest.fixture
def context() -> tuple[Source, Client, LinearSyncAdapter]:
    source, client = Source(), Client()
    client.source = source
    return source, client, LinearSyncAdapter(source, client, lambda: NOW, client.checkpoints)


def test_repeated_reconciliation_preserves_unrelated_content_labels_and_digest_boundary(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    source, client, adapter = context
    stale_phases = tuple(label.id for label in client.catalog.labels)
    client.view = client.view.model_copy(
        update={"label_ids": (ROADMAP, UNRELATED, RETIRED, *stale_phases, *stale_phases)}
    )
    result = adapter.reconcile(IDENTITY, MANIFEST)
    assert (
        result.changed
        and result.phase == AgentPhase.IMPLEMENTING
        and result.manifest_refresh_required
    )
    assert client.view.description.startswith(ORIGINAL + "\n\n")
    assert set(client.view.label_ids) == {ROADMAP, UNRELATED, client.catalog.labels[1].id}
    assert client.unrelated_fields == {"assignee": "unchanged", "priority": 2}
    assert source.value is not None and source.value.grant.manifest == MANIFEST
    repeat = adapter.reconcile(IDENTITY, MANIFEST)
    assert not repeat.changed and repeat.manifest_refresh_required and len(client.writes) == 1
    # Explicit trusted approved refresh, not an adapter action; no rewrite loop.
    new_ref = MANIFEST.model_copy(update={"revision": 2, "sha256": "d" * 64})
    source.value = source.value.model_copy(
        update={
            "grant": source.value.grant.model_copy(
                update={
                    "manifest": new_ref,
                    "approved_content_sha256": result.observed_content_sha256,
                }
            )
        }
    )
    with pytest.raises(SyncConflict):
        adapter.reconcile(IDENTITY, MANIFEST)
    refreshed = adapter.reconcile(IDENTITY, new_ref)
    assert not refreshed.changed and not refreshed.manifest_refresh_required
    assert len(client.writes) == 1


@pytest.mark.parametrize(
    "phase",
    [AgentPhase.INVESTIGATING, AgentPhase.IMPLEMENTING, AgentPhase.DEBUGGING, AgentPhase.VERIFYING],
)
def test_active_dev_phase_replacement(
    context: tuple[Source, Client, LinearSyncAdapter], phase: AgentPhase
) -> None:
    source, client, adapter = context
    source.advance(dev_phase=phase)
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == phase
    assert len(set(client.view.label_ids) & {label.id for label in client.catalog.labels}) == 1


def test_full_review_correction_approval_merge_cleanup_lifecycle(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    source, client, adapter = context
    dev = record(
        revision=2,
        outcome="passed",
        elapsed_seconds="120",
        duration_complete=True,
        timing_source="runner",
    )
    source.advance(
        stage="dev_handoff",
        current_attempt_id="dev-1",
        attempts=(dev,),
        integration=proof(independent_rev_passed=False),
    )
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.SUCCEEDED
    assert client.view.status == "In Review"
    review = record("rev-1", role="REV")
    source.advance(stage="review", current_attempt_id="rev-1", attempts=(dev, review))
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.REVIEWING
    rejected = review.model_copy(update={"revision": 2, "outcome": "changes_required"})
    source.advance(stage="changes_required", attempts=(dev, rejected))
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.IDLE
    correction = record("dev-2", correction=1)
    source.advance(stage="dev", current_attempt_id="dev-2", attempts=(dev, rejected, correction))
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.IMPLEMENTING
    passed = record("rev-2", role="REV", correction=1, outcome="passed")
    source.advance(
        stage="review_passed",
        current_attempt_id="rev-2",
        attempts=(dev, rejected, correction, passed),
        integration=proof(),
    )
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.SUCCEEDED
    source.advance(
        stage="approval",
        pending_decision="Exact release approval requested",
        pending_decision_id=UUID(int=300),
    )
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.APPROVAL
    merged = proof(merge_sha="e" * 40, rev_attempt_id="rev-2")
    source.advance(
        stage="merged",
        pending_decision=None,
        pending_decision_id=None,
        resolved_decision_ids=(UUID(int=300),),
        integration=merged,
        cleanup_activity="active",
    )
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.CLEANUP
    assert client.view.status == "In Progress"
    source.advance(
        integration=merged.model_copy(update={"remote_cleanup_verified": True}),
        cleanup_activity="blocked",
    )
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.IDLE
    source.advance(
        cleanup_activity="approval",
        pending_decision="Resolve dirty worktree",
        pending_decision_id=UUID(int=301),
    )
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.APPROVAL
    cleanup = record(
        "cleanup-1",
        operation="cleanup",
        merge_sha="e" * 40,
        outcome="passed",
        elapsed_seconds="30",
        duration_complete=True,
        timing_source="runner",
    )
    source.advance(
        pending_decision=None,
        pending_decision_id=None,
        resolved_decision_ids=(UUID(int=300), UUID(int=301)),
        cleanup_activity="pending",
        attempts=(dev, rejected, correction, passed, cleanup),
        integration=merged.model_copy(
            update={
                "remote_cleanup_verified": True,
                "local_cleanup_verified": True,
                "cleanup_logged": True,
                "cleanup_attempt_id": "cleanup-1",
            }
        ),
    )
    result = adapter.reconcile(IDENTITY, MANIFEST)
    assert result.status == "Done" and result.phase is None
    assert set(client.view.label_ids) == {ROADMAP, UNRELATED}
    assert client.view.description.count("cleanup-1 |") == 1
    assert "Cleanup known subtotal 0.50 min, included once" in client.view.description
    assert "changes_required" in client.view.description


@pytest.mark.parametrize(
    "activity,phase",
    [("pending", AgentPhase.IDLE), ("active", AgentPhase.CLEANUP), ("blocked", AgentPhase.IDLE)],
)
def test_premature_done_is_corrected_until_both_cleanup_outcomes_logged(
    context: tuple[Source, Client, LinearSyncAdapter], activity: str, phase: AgentPhase
) -> None:
    source, client, adapter = context
    client.view = client.view.model_copy(update={"status": "Done"})
    source.advance(
        stage="merged",
        integration=proof(merge_sha="e" * 40, remote_cleanup_verified=True),
        attempts=(record(outcome="passed"), record("rev-1", role="REV", outcome="passed")),
        cleanup_activity=activity,
    )
    result = adapter.reconcile(IDENTITY, MANIFEST)
    assert result.status == "In Progress" and result.phase == phase
    assert not adapter.reconcile(IDENTITY, MANIFEST).changed


@pytest.mark.parametrize(
    "missing",
    ["acceptance_passed", "ci_passed", "independent_rev_passed", "merge_authorized", "merge_sha"],
)
def test_done_cannot_be_claimed_without_verified_reviewed_authorized_merge(missing: str) -> None:
    p = proof(merge_sha="e" * 40)
    p = p.model_copy(update={missing: None if missing == "merge_sha" else False})
    with pytest.raises(SyncConflict):
        desired_state(IssueProjection(revision=1, stage="merged", integration=p))


def test_cleanup_record_and_specific_decisions_required() -> None:
    with pytest.raises(SyncConflict):
        desired_state(IssueProjection(revision=1, stage="approval"))
    with pytest.raises(SyncConflict, match="cleanup record"):
        desired_state(
            IssueProjection(
                revision=1,
                stage="merged",
                attempts=(record(outcome="passed"), record("rev-1", role="REV", outcome="passed")),
                integration=proof(
                    merge_sha="e" * 40,
                    remote_cleanup_verified=True,
                    local_cleanup_verified=True,
                    cleanup_logged=True,
                ),
            )
        )
    assert desired_state(IssueProjection(revision=1, stage="backlog")) == ("Backlog", None)
    assert desired_state(IssueProjection(revision=1, stage="paused")) == (
        "In Progress",
        AgentPhase.IDLE,
    )
    with pytest.raises(SyncConflict):
        desired_state(IssueProjection(revision=1, stage="backlog", attempts=(record(),)))


@pytest.mark.parametrize("stage", ["dev_handoff", "review_passed"])
def test_success_requires_current_role_exact_head_and_checks(stage: str) -> None:
    role = "DEV" if stage == "dev_handoff" else "REV"
    invalid_updates: list[dict[str, object]] = [
        {"outcome": None},
        {"candidate_sha": "f" * 40},
        {"base_sha": None},
        {"role": "SUP"},
    ]
    for changes in invalid_updates:
        r = record(role=role, outcome="passed").model_copy(update=changes)
        with pytest.raises(SyncConflict):
            desired_state(
                IssueProjection.model_validate(
                    {
                        "revision": 1,
                        "stage": stage,
                        "current_attempt_id": "dev-1",
                        "attempts": [r],
                        "integration": proof(),
                    }
                )
            )


def test_duplicate_out_of_order_timeout_records_unknowns_and_immutable_estimates() -> None:
    active = record(elapsed_seconds="15", timing_source="runner")
    timeout = active.model_copy(
        update={"revision": 2, "outcome": "timed_out", "elapsed_seconds": Decimal(30)}
    )
    value = canonical_projection(
        IssueProjection(
            revision=2,
            stage="paused",
            attempts=(timeout, active, timeout),
            estimates=(estimate(2, dev_minutes="25"), estimate(), estimate()),
        )
    )
    assert len(value.attempts) == 1 and value.attempts[0].outcome == "timed_out"
    rendered = render_block(value)
    assert "0.50 (partial; total unknown)" in rendered
    assert "Issue effort total: Unknown" in rendered
    assert "| DEV | 20 | Unknown" in rendered and "| REV | 7 | Unknown" in rendered
    assert "Unknown/Unknown" in rendered  # No planned model passed off as actual.
    assert "20 / 7" in rendered and "25 / 7" in rendered
    with pytest.raises(SyncConflict):
        canonical_projection(
            value.model_copy(
                update={"attempts": (timeout, timeout.model_copy(update={"outcome": "passed"}))}
            )
        )
    with pytest.raises(SyncConflict):
        canonical_projection(
            value.model_copy(update={"estimates": (estimate(), estimate(dev_minutes="21"))})
        )


def test_complete_totals_signed_variances_and_zero_plan_percentage() -> None:
    dev = record(
        outcome="failed", elapsed_seconds="60", duration_complete=True, timing_source="runner"
    )
    correction = record(
        "dev-2",
        correction=1,
        outcome="passed",
        elapsed_seconds="120",
        duration_complete=True,
        timing_source="runner",
    )
    rev = record(
        "rev-1",
        role="REV",
        outcome="passed",
        elapsed_seconds="30",
        duration_complete=True,
        timing_source="runner",
    )
    value = canonical_projection(
        IssueProjection(
            revision=1,
            stage="paused",
            history_complete=True,
            attempts=(dev, correction, rev),
            estimates=(estimate(),),
        )
    )
    text = render_block(value)
    assert "| DEV | 20 | 3.00" in text and "| REV | 7 | 0.50" in text
    assert "Issue effort total: 3.50" in text and "-17.00 (-85.0%)" in text
    assert variance(Decimal(1), Decimal(0)) == "+1.00 (percentage N/A)"
    assert variance(None, Decimal(20)) == "Unknown"


def test_historical_rows_estimates_and_partial_measurements_cannot_be_erased(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    source, client, adapter = context
    adapter.reconcile(IDENTITY, MANIFEST)
    invalid_updates: list[dict[str, object]] = [
        {"attempts": ()},
        {"estimates": ()},
        {"estimates": (estimate(dev_minutes="99"),)},
        {"revision": 1, "stage": "paused"},
    ]
    for changes in invalid_updates:
        before = source.value
        source.advance(**changes)
        with pytest.raises(SyncConflict):
            adapter.reconcile(IDENTITY, MANIFEST)
        assert len(client.writes) == 1
        source.value = before


@pytest.mark.parametrize(
    "changes",
    [
        {"elapsed_seconds": "-1"},
        {"elapsed_seconds": "NaN"},
        {"elapsed_seconds": "1"},
        {"duration_complete": True},
        {"started_at": NOW, "ended_at": NOW - timedelta(seconds=1)},
    ],
)
def test_measurement_contract_does_not_invent_complete_time(changes: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        record("dev-1", **changes)


def test_concurrent_external_edit_is_preserved_and_retry_requires_reread(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    source, client, adapter = context
    adapter.reconcile(IDENTITY, MANIFEST)
    source.advance(stage="paused")
    client.conflict = True
    with pytest.raises(SyncConflict, match="concurrent"):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert "External edit" in client.view.description and len(client.writes) == 1
    client.conflict = False
    assert adapter.reconcile(IDENTITY, MANIFEST).changed
    assert "External edit" in client.view.description


def test_crash_after_remote_write_recovers_idempotently(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    _, client, adapter = context
    client.crash_after_write = True
    with pytest.raises(ConnectionError):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert not adapter.reconcile(IDENTITY, MANIFEST).changed
    assert len(client.writes) == 1 and client.view.description.count("dev-1 |") == 1


def test_authority_loss_during_read_prevents_write(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    source, client, adapter = context
    source.revoke_on_second = True
    with pytest.raises(SyncConflict):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert not client.writes


def test_mutation_boundary_rechecks_authority_after_adapter_reads(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    _, client, adapter = context
    client.revoke_at_write = True
    with pytest.raises(SyncConflict):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert not client.writes and client.view.description == ORIGINAL


def test_duplicate_ids_are_reconciled_but_readback_label_order_is_irrelevant(
    context: tuple[Source, Client, LinearSyncAdapter],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, client, adapter = context
    adapter.reconcile(IDENTITY, MANIFEST)
    client.view = client.view.model_copy(
        update={
            "label_ids": (*client.view.label_ids, client.view.label_ids[0]),
        }
    )
    original = client.issue

    def read(identity: IssueIdentity) -> LinearSyncView:
        result = original(identity)
        return result.model_copy(update={"label_ids": tuple(reversed(result.label_ids))})

    monkeypatch.setattr(client, "issue", read)
    # Normalize order at the test CAS boundary just as a live client must.
    original_apply = client.apply_if_unchanged

    def apply(expected: LinearSyncView, patch: LinearSyncPatch, grant: SyncGrant) -> bool:
        return original_apply(client.view, patch, grant)

    monkeypatch.setattr(client, "apply_if_unchanged", apply)
    assert adapter.reconcile(IDENTITY, MANIFEST).changed
    assert len(client.view.label_ids) == len(set(client.view.label_ids))
    assert not adapter.reconcile(IDENTITY, MANIFEST).changed


@pytest.mark.parametrize(
    "change",
    [
        {"allow_sync": False},
        {"project_id": uuid4()},
        {"repository": "other/repo"},
        {"expires_at": NOW},
        {"identity": IssueIdentity(id=uuid4(), identifier="LLM-999")},
    ],
)
def test_write_authorization_and_project_allowlist(
    context: tuple[Source, Client, LinearSyncAdapter], change: dict[str, object]
) -> None:
    source, client, adapter = context
    assert source.value is not None
    source.value = source.value.model_copy(
        update={"grant": source.value.grant.model_copy(update=change)}
    )
    with pytest.raises(SyncConflict):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert client.issue_reads == 0 and not client.writes


@pytest.mark.parametrize(
    "change",
    [
        {"project_id": uuid4()},
        {"team_id": uuid4()},
        {"archived": True},
        {"identity": IssueIdentity(id=uuid4(), identifier="LLM-999")},
    ],
)
def test_remote_identity_mismatch_never_writes(
    context: tuple[Source, Client, LinearSyncAdapter], change: dict[str, object]
) -> None:
    _, client, adapter = context
    client.view = client.view.model_copy(update=change)
    with pytest.raises(SyncConflict):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert not client.writes


def test_managed_section_tampering_ambiguity_and_suffix_preservation(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    source, client, adapter = context
    adapter.reconcile(IDENTITY, MANIFEST)
    original = client.view.description
    for body in [
        original + BEGIN,
        original.replace("Unknown/Unknown", "forged/model"),
        original.replace(END, ""),
    ]:
        client.view = client.view.model_copy(update={"description": body})
        with pytest.raises(SyncConflict):
            adapter.reconcile(IDENTITY, MANIFEST)
    client.view = client.view.model_copy(update={"description": original + "\nUnrelated suffix"})
    source.advance(stage="paused")
    adapter.reconcile(IDENTITY, MANIFEST)
    assert client.view.description.startswith(
        ORIGINAL + "\n\n"
    ) and client.view.description.endswith("\nUnrelated suffix")


def test_incomplete_or_wrong_team_catalog_is_rejected(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    _, client, _ = context
    invalid_catalogs: list[dict[str, object]] = [
        {"team_id": uuid4()},
        {"labels": client.catalog.labels[:-1]},
        {"group_type": "multiSelect"},
        {"retired_phase_ids": (client.catalog.labels[0].id,)},
    ]
    for change in invalid_catalogs:
        with pytest.raises(ValidationError):
            PhaseCatalog.model_validate({**client.catalog.model_dump(), **change})


def test_markdown_and_marker_injection_is_escaped_without_losing_source() -> None:
    item = record(
        model="model|name\nline",
        evidence=(
            BEGIN,
            "scope | evidence",
        ),
    )
    text = reconcile_description(
        "Keep this content exactly",
        canonical_projection(IssueProjection(revision=1, stage="paused", attempts=(item,))),
        checkpoint=None,
    )
    assert text.count(BEGIN) == 1 and "model&#124;name<br>line" in text
    assert "scope &#124; evidence" in text and text.startswith("Keep this content exactly\n\n")


def test_unknown_history_keeps_totals_unknown_even_for_measured_current_attempts() -> None:
    known = record(
        outcome="passed", elapsed_seconds="60", duration_complete=True, timing_source="runner"
    )
    value = canonical_projection(
        IssueProjection(revision=1, stage="paused", attempts=(known,), estimates=(estimate(),))
    )
    text = render_block(value)
    assert "| DEV | 20 | Unknown | 1.00" in text
    assert "Issue effort total: Unknown" in text


@pytest.mark.parametrize(
    "change",
    [
        {"revision": 1},
        {"elapsed_seconds": Decimal(29)},
        {"elapsed_seconds": None},
        {"duration_complete": False},
        {"outcome": "passed"},
        {"evidence": ()},
        {"provider": None},
        {"operation": "cleanup"},
        {"candidate_sha": "f" * 40},
    ],
)
def test_known_runner_facts_and_failed_evidence_are_append_only(change: dict[str, object]) -> None:
    old = record(
        revision=2,
        provider="provider",
        outcome="timed_out",
        elapsed_seconds="30",
        duration_complete=True,
        timing_source="runner",
        evidence=("timeout checkpoint",),
    )
    new = old.model_copy(update={"revision": 3, **change})
    with pytest.raises(SyncConflict):
        validate_attempt_update(old, new)


def test_for_approval_cannot_be_cleared_without_explicit_resolution(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    source, client, adapter = context
    decision = UUID(int=300)
    source.advance(
        stage="approval", pending_decision="Review exact scope", pending_decision_id=decision
    )
    adapter.reconcile(IDENTITY, MANIFEST)
    source.advance(stage="dev", pending_decision=None, pending_decision_id=None)
    with pytest.raises(SyncConflict, match="explicit founder decision resolution"):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert len(client.writes) == 1
    source.advance(resolved_decision_ids=(decision,))
    assert adapter.reconcile(IDENTITY, MANIFEST).phase == AgentPhase.IMPLEMENTING


def test_catalog_drift_or_readback_failure_cannot_report_success(
    context: tuple[Source, Client, LinearSyncAdapter], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, client, adapter = context
    first = client.catalog
    changed = first.model_copy(update={"retired_phase_ids": ()})
    calls = 0

    def catalog() -> PhaseCatalog:
        nonlocal calls
        calls += 1
        return first if calls == 1 else changed

    monkeypatch.setattr(client, "phase_catalog", catalog)
    with pytest.raises(SyncConflict, match="catalog changed"):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert not client.writes
    monkeypatch.setattr(client, "phase_catalog", lambda: first)
    original = client.issue

    def read(identity: IssueIdentity) -> LinearSyncView:
        result = original(identity)
        return (
            result.model_copy(update={"description": "write was not persisted"})
            if client.writes
            else result
        )

    monkeypatch.setattr(client, "issue", read)
    with pytest.raises(SyncConflict, match="readback mismatch"):
        adapter.reconcile(IDENTITY, MANIFEST)


def test_requirements_rule_rejects_an_exact_log_without_a_persisted_intent(
    context: tuple[Source, Client, LinearSyncAdapter],
) -> None:
    source, client, adapter = context
    assert source.value is not None
    original = client.view
    source.value = source.value.model_copy(
        update={
            "grant": source.value.grant.model_copy(
                update={
                    "issue_content_rule": REQUIREMENTS_V1,
                    "approved_content_sha256": acceptance_content_digest(
                        original.title, original.description, rule=REQUIREMENTS_V1
                    ),
                }
            )
        }
    )
    client.view = original.model_copy(
        update={
            "description": original.description + "\n\n" + render_block(source.value.projection)
        }
    )
    with pytest.raises(SyncConflict, match="unregistered execution log"):
        adapter.reconcile(IDENTITY, MANIFEST)
    assert not client.writes and client.checkpoints.state is None
