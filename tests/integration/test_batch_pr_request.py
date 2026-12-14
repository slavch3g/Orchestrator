"""Final PR reservation and confirmation on owned PostgreSQL and temporary Git."""

import hashlib
import subprocess
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import copy, deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from threading import Barrier
from typing import Any
from uuid import UUID, uuid4, uuid5

import pytest
from alembic import command
from alembic.config import Config
from pydantic import ValidationError
from sqlalchemy import (
    Connection,
    Engine,
    Text,
    create_engine,
    delete,
    event,
    insert,
    select,
    text,
    update,
)
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import NullPool

from orchestrator.application.policy_packets import pin_batch
from orchestrator.domain.authorization import AuthorizationDenied
from orchestrator.domain.batch import BatchRejected
from orchestrator.domain.batch_pr import (
    BatchPRBinding,
    BatchPRCheck,
    BatchPRConfirmation,
    BatchPREvidence,
    BatchPRIdentity,
    BatchPRLookup,
    BatchPROpenPermit,
    BatchPRReceipt,
    BatchPRRequest,
    BatchPRScope,
    BatchPRSendDecision,
)
from orchestrator.domain.intake import REQUIREMENTS_V1, IssueContentRule, LinearIssue
from orchestrator.domain.integration_completion import IntegrationRecord
from orchestrator.domain.jobs import JobSpec, QueueUnavailable
from orchestrator.domain.model_routing import RoutingConfiguration
from orchestrator.domain.policy import content_hash
from orchestrator.domain.supervisor import EveningRequest
from orchestrator.integrations.git_batch import GitBatchBranches
from orchestrator.persistence import batch as batch_module
from orchestrator.persistence.authorization_tables import manifests
from orchestrator.persistence.batch import PostgresBatchStore
from orchestrator.persistence.batch_tables import batch_events, batch_runs
from orchestrator.persistence.completion_tables import integrations
from orchestrator.persistence.job_queue import PostgresJobQueue
from orchestrator.persistence.leases import PostgresLeaseStore
from orchestrator.persistence.lifecycle import PostgresLifecycleStore
from orchestrator.persistence.queue_tables import jobs
from orchestrator.persistence.transactions import database_now, queue_transaction
from orchestrator.policies import load_policy
from tests.integration.test_batch_store import Env, authorized_env, reservation_state
from tests.integration.test_job_queue import spec
from tests.integration.test_leases import Verifier
from tests.unit import test_supervisor_planning
from tests.unit.test_worktree_handoffs import git


@dataclass
class TrustedTestRecords:
    """Authenticated-record stand-in isolated to the PostgreSQL tests."""

    batch_id: UUID
    evidence: BatchPREvidence | None
    proofs: dict[UUID, BatchPRConfirmation] = field(default_factory=dict)
    evidence_reads: int = 0

    def current_evidence(self, c: Connection, batch_id: UUID) -> BatchPREvidence | None:
        assert c.in_transaction() and batch_id == self.batch_id
        self.evidence_reads += 1
        return self.evidence

    def verified_confirmation(
        self, c: Connection, request: BatchPRRequest, proof_id: UUID
    ) -> BatchPRConfirmation | None:
        assert (
            c.in_transaction() and request.evidence.scope.binding.policy.batch_id == self.batch_id
        )
        return self.proofs.get(proof_id)


@dataclass
class Pilot:
    env: Env
    repository: Path
    branches: GitBatchBranches
    receipts: list[IntegrationRecord] = field(default_factory=list)

    def complete(self, task: str, *, sync: bool = True, already_selected: bool = False) -> None:
        if not already_selected:
            self.env.select(task)
        (self.repository / f"{task}.txt").write_text(f"Reviewed change for {task}\n")
        git(self.repository, "add", f"{task}.txt")
        git(self.repository, "commit", "-m", task)
        record, ci = self.env.integration(
            merge_sha=git(self.repository, "rev-parse", "HEAD"),
            tree=git(self.repository, "rev-parse", "HEAD^{tree}"),
        )
        self.env.run = self.env.store.complete(
            self.env.id,
            self.env.run.version,
            record.plan.operation_id,
            ci,
            self.branches.guard_head,
        )
        self.receipts.append(record)
        if sync:
            self.env.run = self.env.store.acknowledge_sync(self.env.id, self.env.run.version, task)

    def evidence(self, *, generation: str | None = "test-generation") -> BatchPREvidence:
        run = self.env.run
        binding = BatchPRBinding(
            policy=pin_batch(self.env.manifest, load_policy()),
            approval_id=self.env.manifest.approval_id,
            task_ids=run.completed,
            receipts=tuple(
                BatchPRReceipt(
                    operation_id=record.plan.operation_id,
                    receipt_sha256=content_hash(record.model_dump(mode="json")),
                )
                for record in self.receipts
            ),
            anchor_sha=run.anchor_sha,
            head_sha=run.head_sha,
        )
        base = git(self.repository, "rev-parse", "refs/heads/develop")
        diff = subprocess.check_output(
            ["git", "diff", "--no-ext-diff", "--binary", base, run.head_sha], cwd=self.repository
        )
        assert diff
        scope = BatchPRScope(
            binding=binding,
            repository=self.env.manifest.repository,
            source_ref=f"refs/heads/{run.branch}",
            base_ref="refs/heads/develop",
            source_ownership_ref=f"owned-batch/{self.env.id}",
            source_generation=generation,
            develop_base_sha=base,
            full_diff_sha256=hashlib.sha256(diff).hexdigest(),
            contributors=tuple(
                BatchPRIdentity(principal_id=uuid4(), session_id=uuid4()) for _ in self.receipts
            ),
        )
        now = self.env.auth.current_time()
        expiry = now + timedelta(minutes=5)
        return BatchPREvidence(
            scope=scope,
            refs_observed_at=now,
            refs_expires_at=expiry,
            regression=BatchPRCheck(
                kind="full_regression",
                evidence_id=uuid4(),
                artifact_sha256="1" * 64,
                scope_sha256=scope.digest,
                identity=BatchPRIdentity(principal_id=uuid4(), session_id=uuid4()),
                verdict="PASS",
                completed_at=now,
                observed_at=now,
                expires_at=expiry,
            ),
            review=BatchPRCheck(
                kind="independent_review",
                evidence_id=uuid4(),
                artifact_sha256="2" * 64,
                scope_sha256=scope.digest,
                identity=BatchPRIdentity(principal_id=uuid4(), session_id=uuid4()),
                verdict="PASS",
                completed_at=now,
                observed_at=now,
                expires_at=expiry,
            ),
            permit=BatchPROpenPermit(
                permission_id=uuid4(),
                scope_sha256=scope.digest,
                credential_subject="scoped-final-pr-writer",
                action="open_pr",
                valid_from=now,
                expires_at=expiry,
            ),
        )


@contextmanager
def pilot_batch(
    engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
    repository: Path,
    *,
    count: int = 2,
    content_rule: IssueContentRule | None = REQUIREMENTS_V1,
) -> Iterator[Pilot]:
    original = test_supervisor_planning.scenario
    removed = {"LLM-102", "LLM-103"} if count == 1 else {"LLM-102"}

    def restricted() -> tuple[EveningRequest, tuple[LinearIssue, ...], RoutingConfiguration]:
        request, issues, routing = original()
        return (
            request.model_copy(
                update={
                    "max_tasks": count,
                    "tasks": tuple(t for t in request.tasks if t.snapshot.issue_id not in removed),
                }
            ),
            tuple(issue for issue in issues if issue.identity.identifier not in removed),
            routing.model_copy(
                update={
                    "tasks": tuple(
                        fact
                        for fact in routing.tasks
                        if fact.task.identity.identifier not in removed
                    )
                }
            ),
        )

    monkeypatch.setattr(test_supervisor_planning, "scenario", restricted)
    git(repository, "init", "-b", "develop")
    git(repository, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
    git(repository, "commit", "--allow-empty", "-m", "approved batch anchor")
    anchor = git(repository, "rev-parse", "HEAD")
    with authorized_env(
        engine, monkeypatch, base_sha=anchor, issue_content_rule=content_rule
    ) as env:
        branches = GitBatchBranches(repository)
        env.run = env.store.ready(env.id, env.run.version, branches.ensure(env.run.branch, anchor))
        git(repository, "switch", env.run.branch)
        yield Pilot(env, repository, branches)


@pytest.fixture
def complete_pilot(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Iterator[Pilot]:
    with pilot_batch(queue_engine, monkeypatch, tmp_path) as pilot:
        pilot.complete("LLM-101")
        pilot.complete("LLM-103")
        yield pilot


def assert_rejected(pilot: Pilot, records: TrustedTestRecords | None, match: str) -> None:
    env = pilot.env
    before = reservation_state(env.engine)
    with pytest.raises((BatchRejected, AuthorizationDenied, ValidationError), match=match):
        PostgresBatchStore(env.engine, pr_records=records).reserve_final_pr(env.id, env.run.version)
    assert reservation_state(env.engine) == before
    assert PostgresBatchStore(env.engine).lookup_final_pr(env.id) is None


def verified_proof(pilot: Pilot, request: BatchPRRequest) -> BatchPRConfirmation:
    return BatchPRConfirmation(
        proof_id=uuid4(),
        proof_sha256="3" * 64,
        operation_id=request.operation_id,
        request_digest=request.evidence_digest,
        pr_number=51,
        route_revision="authentic-route-51-v1",
        observed_at=pilot.env.auth.current_time(),
    )


def reserve(pilot: Pilot) -> tuple[PostgresBatchStore, TrustedTestRecords, BatchPRRequest]:
    env = pilot.env
    records = TrustedTestRecords(env.id, pilot.evidence())
    store = PostgresBatchStore(env.engine, pr_records=records)
    decision = store.reserve_final_pr(env.id, env.run.version)
    assert isinstance(decision, BatchPRSendDecision)
    request = decision.take()
    assert request is not None and decision.take() is None
    return store, records, request


def journal(pilot: Pilot, engine: Engine | None = None) -> tuple[Any, list[Any]]:
    env = pilot.env
    with (engine or env.engine).connect() as c:
        run = c.execute(select(batch_runs).where(batch_runs.c.batch_id == env.id)).mappings().one()
        events = (
            c.execute(
                select(batch_events)
                .where(batch_events.c.batch_id == env.id)
                .order_by(batch_events.c.version)
            )
            .mappings()
            .all()
        )
        return dict(run), [dict(row) for row in events]


@pytest.mark.parametrize("count", (1, 2))
def test_settled_entire_run_reserves_after_commit_and_confirms_once(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, count: int
) -> None:
    with pilot_batch(queue_engine, monkeypatch, tmp_path, count=count) as pilot:
        pilot.complete("LLM-101")
        if count == 2:
            pilot.complete("LLM-103")
        env = pilot.env
        evidence = pilot.evidence(generation="test-generation" if count == 2 else None)
        records = TrustedTestRecords(env.id, evidence)
        store = PostgresBatchStore(env.engine, pr_records=records)
        assert store.reserve_final_pr(env.id, env.run.version - 1) == BatchPRLookup(
            env.id, "stale_version"
        )
        assert records.evidence_reads == 0
        decision = store.reserve_final_pr(env.id, env.run.version)
        assert isinstance(decision, BatchPRSendDecision)
        alias = copy(decision)
        request = decision.take()
        assert request is not None and alias.take() is None
        assert request.evidence == evidence and request.journal_version == env.run.version + 1
        binding = request.evidence.scope.binding
        assert binding.task_ids == env.run.completed and binding.operations == env.run.operations
        assert binding.approval_id == env.manifest.approval_id
        assert request.evidence.scope.source_generation == evidence.scope.source_generation
        assert store.lookup_final_pr(env.id) == (request, None)
        before, events = journal(pilot)
        assert len(events) == request.journal_version
        assert (
            events[-1]["event_id"] == request.operation_id
            and events[-1]["payload"] == before["payload"]
        )
        assert "final_pr_confirmation" not in before["payload"]
        assert (
            "pr_number" not in request.model_dump() and "route_revision" not in request.model_dump()
        )
        proof = verified_proof(pilot, request)
        with pytest.raises(BatchRejected, match="no current verified"):
            store.confirm_final_pr(env.id, proof.proof_id)
        assert journal(pilot) == (before, events)
        records.proofs[proof.proof_id] = proof
        assert store.confirm_final_pr(env.id, proof.proof_id) == proof
        assert store.confirm_final_pr(env.id, proof.proof_id) == proof
        confirmed, updated_events = journal(pilot)
        assert confirmed["version"] == request.journal_version + 1
        assert updated_events[:-1] == events
        assert len(updated_events) == len(events) + 1
        assert updated_events[-1]["event_id"] == proof.proof_id
        assert updated_events[-1]["payload"] == confirmed["payload"]
        assert PostgresBatchStore(env.engine).lookup_final_pr(env.id) == (request, proof)
        conflict = proof.model_copy(update={"pr_number": proof.pr_number + 1})
        records.proofs[proof.proof_id] = conflict
        with pytest.raises(BatchRejected, match="conflicting"):
            store.confirm_final_pr(env.id, proof.proof_id)
        assert journal(pilot) == (confirmed, updated_events)


@pytest.mark.parametrize("case", ("partial", "pending_sync", "reordered"))
def test_final_gate_does_not_change_intermediate_progress(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, case: str
) -> None:
    with pilot_batch(queue_engine, monkeypatch, tmp_path) as pilot:
        if case == "reordered":
            pilot.complete("LLM-103")  # Independent, but second in the approved order.
            pilot.complete("LLM-101")
            assert pilot.env.run.completed == ("LLM-103", "LLM-101")
        else:
            pilot.complete("LLM-101")
            if case == "pending_sync":
                pilot.complete("LLM-103", sync=False)
        env = pilot.env
        manifest, plan, run = PostgresBatchStore(env.engine).context(env.id)
        assert manifest == env.manifest and run == env.run
        assert tuple(task.input.snapshot.issue_id for task in plan.ordered_tasks) == (
            "LLM-101",
            "LLM-103",
        )
        records = TrustedTestRecords(env.id, pilot.evidence())
        assert_rejected(pilot, records, "approved task order")
        assert records.evidence_reads == 0


@pytest.mark.parametrize("case", ("revoked", "superseded"))
def test_current_approval_must_survive_before_reserving(complete_pilot: Pilot, case: str) -> None:
    env = complete_pilot.env
    records = TrustedTestRecords(env.id, complete_pilot.evidence())
    if case == "revoked":
        env.auth.revoke(env.manifest.approval_id)
    else:
        env.auth.approve_manifest(
            env.manifest.model_copy(
                update={"revision": env.manifest.revision + 1, "approval_id": uuid4()}
            )
        )
    assert_rejected(complete_pilot, records, "current (unrevoked|exact)")
    assert records.evidence_reads == 0


@pytest.mark.parametrize(
    ("case", "message"),
    [
        ("missing", "trusted whole-batch"),
        ("stale_review", "fresh independent"),
        ("future_review", "fresh independent"),
        ("before_chain", "fresh independent"),
        ("failed_regression", "fresh independent"),
        ("stale_regression", "fresh independent"),
        ("same_principal", "fresh independent"),
        ("same_session", "fresh independent"),
        ("duplicate_id", "fresh independent"),
        ("last_task_only", "fresh independent"),
        ("wrong_diff", "fresh independent"),
        ("wrong_develop", "fresh independent"),
        ("changed_generation", "fresh independent"),
        ("stale_refs", "exact owned refs"),
        ("changed_approval", "exact owned refs"),
        ("receipt_substitution", "exact owned refs"),
        ("receipt_reorder", "exact owned refs"),
        ("invalid_artifact", "invalid trusted"),
        ("stale_permit", "permission to open"),
        ("future_permit", "permission to open"),
        ("wrong_permit_scope", "permission to open"),
        ("wrong_action", "invalid trusted"),
    ],
)
def test_inadequate_batch_evidence_cannot_reserve(
    complete_pilot: Pilot, case: str, message: str
) -> None:
    env = complete_pilot.env
    evidence = complete_pilot.evidence()
    scope, permit, review, regression = (
        evidence.scope,
        evidence.permit,
        evidence.review,
        evidence.regression,
    )
    now = env.auth.current_time()
    earlier, later = now - timedelta(minutes=10), now + timedelta(minutes=10)
    changes: dict[str, Any]
    match case:
        case "missing":
            assert_rejected(complete_pilot, None, message)
            assert_rejected(complete_pilot, TrustedTestRecords(env.id, None), message)
            return
        case "stale_review":
            changes = {"review": review.model_copy(update={"expires_at": earlier})}
        case "future_review":
            changes = {"review": review.model_copy(update={"observed_at": later})}
        case "before_chain":
            changes = {"review": review.model_copy(update={"completed_at": earlier})}
        case "failed_regression":
            changes = {"regression": regression.model_copy(update={"verdict": "FAIL"})}
        case "stale_regression":
            changes = {"regression": regression.model_copy(update={"expires_at": earlier})}
        case "same_principal" | "same_session":
            key = "principal_id" if case == "same_principal" else "session_id"
            identity = review.identity.model_copy(update={key: getattr(scope.contributors[0], key)})
            changes = {"review": review.model_copy(update={"identity": identity})}
        case "duplicate_id":
            changes = {"review": review.model_copy(update={"evidence_id": regression.evidence_id})}
        case "last_task_only":
            last = scope.binding.model_copy(
                update={
                    "task_ids": scope.binding.task_ids[-1:],
                    "receipts": scope.binding.receipts[-1:],
                }
            )
            task_scope = scope.model_copy(update={"binding": last})
            changes = {"review": review.model_copy(update={"scope_sha256": task_scope.digest})}
        case "wrong_diff":
            changes = {"scope": scope.model_copy(update={"full_diff_sha256": "f" * 64})}
        case "wrong_develop":
            changes = {"scope": scope.model_copy(update={"develop_base_sha": "f" * 40})}
        case "changed_generation":
            changes = {
                "scope": scope.model_copy(update={"source_generation": "moved-and-recreated"})
            }
        case "stale_refs":
            changes = {"refs_expires_at": earlier}
        case "changed_approval":
            binding = scope.binding.model_copy(update={"approval_id": uuid4()})
            changes = {"scope": scope.model_copy(update={"binding": binding})}
        case "receipt_substitution":
            first, second = scope.binding.receipts
            binding = scope.binding.model_copy(
                update={"receipts": (first, second.model_copy(update={"receipt_sha256": "f" * 64}))}
            )
            changes = {"scope": scope.model_copy(update={"binding": binding})}
        case "receipt_reorder":
            binding = scope.binding.model_copy(update={"receipts": scope.binding.receipts[::-1]})
            changes = {"scope": scope.model_copy(update={"binding": binding})}
        case "invalid_artifact":
            changes = {"review": review.model_copy(update={"artifact_sha256": ""})}
        case "stale_permit":
            changes = {"permit": permit.model_copy(update={"expires_at": earlier})}
        case "future_permit":
            changes = {"permit": permit.model_copy(update={"valid_from": later})}
        case "wrong_permit_scope":
            changes = {"permit": permit.model_copy(update={"scope_sha256": "f" * 64})}
        case "wrong_action":
            changes = {"permit": permit.model_copy(update={"action": "squash"})}
        case _:
            pytest.fail(f"unexpected test case {case}")
    records = TrustedTestRecords(env.id, evidence.model_copy(update=changes))
    assert_rejected(complete_pilot, records, message)
    assert records.evidence_reads == 1


@pytest.mark.parametrize("case", ("queued", "unresolved", "stopped_unbound", "retained"))
def test_outstanding_work_blocks_reservation_despite_complete_receipts(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, case: str
) -> None:
    with pilot_batch(queue_engine, monkeypatch, tmp_path, count=1) as pilot:
        env = pilot.env
        env.select("LLM-101")
        if case == "queued":
            permission = env.manifest.tasks[0]
            PostgresJobQueue(env.engine).enqueue(
                spec(
                    issue_id="LLM-101",
                    batch_id=env.id,
                    manifest_revision=env.manifest.revision,
                    manifest_hash=env.manifest.digest,
                    policy_revision=env.manifest.policy_revision,
                    scope_hash=permission.scope_hash,
                    base_sha=env.run.head_sha,
                    role="DEV",
                )
            )
        else:
            context = env.packet_context()
            leases = PostgresLeaseStore(env.engine)
            identity = context.claim.attempt.identity
            leases.require_reconciliation(identity, "control_restart")
            if case != "unresolved":
                proof_id = uuid4()
                leases.reconcile(
                    identity, proof_id, "interrupted", verifier=Verifier(env.engine, proof_id)
                )
                if case == "retained":
                    env.run = env.store.record_failure(env.id, env.run.version, uuid4())
                    assert env.run.unbound_claim is not None
                    assert_rejected(pilot, TrustedTestRecords(env.id, None), "approved task order")
                    return
        pilot.complete("LLM-101", already_selected=True)
        records = TrustedTestRecords(env.id, pilot.evidence())
        message = "execution claim" if case == "stopped_unbound" else "outstanding job"
        assert_rejected(pilot, records, message)
        assert records.evidence_reads == 0


def test_synced_failed_task_can_never_open_final_pr(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    with pilot_batch(queue_engine, monkeypatch, tmp_path) as pilot:
        pilot.complete("LLM-101")
        env = pilot.env
        env.select("LLM-103")
        intent = env.intent()
        lifecycle = PostgresLifecycleStore(env.engine)
        lifecycle.quarantine_preparation(intent.lease_identity.attempt_id)
        leases = PostgresLeaseStore(env.engine)
        leases.require_reconciliation(intent.lease_identity, "control_restart")
        proof_id = uuid4()
        leases.reconcile(
            intent.lease_identity, proof_id, "interrupted", verifier=Verifier(env.engine, proof_id)
        )
        lifecycle.resolve_preparation(intent.lease_identity.attempt_id)
        env.run = env.store.record_failure(env.id, env.run.version, intent.lifecycle_id)
        assert env.run.sync_pending == "LLM-103"
        env.run = env.store.acknowledge_sync(env.id, env.run.version, "LLM-103")
        assert env.run.failures[0].issue_id == "LLM-103" and env.run.sync_pending is None
        records = TrustedTestRecords(env.id, pilot.evidence())
        assert_rejected(pilot, records, "approved task order")
        assert records.evidence_reads == 0


@pytest.mark.parametrize("case", ("missing", "miskeyed", "foreign", "gap"))
def test_new_entry_rejects_malformed_durable_receipt_chains(
    complete_pilot: Pilot, case: str
) -> None:
    env = complete_pilot.env
    last = complete_pilot.receipts[-1]
    assert last.merge is not None
    original = complete_pilot.evidence()
    payload = last.model_dump(mode="json")
    if case == "miskeyed":
        payload["plan"]["operation_id"] = payload["merge"]["operation_id"] = str(uuid4())
    elif case == "foreign":
        payload["plan"]["policy_pin"]["batch_id"] = str(uuid4())
    else:
        payload["merge"]["merge_parent"] = "f" * 40
    with env.engine.begin() as c:
        assert c.scalar(text("SELECT current_database()")) == "orchestrator_test"
        target = integrations.c.operation_id == last.plan.operation_id
        if case == "missing":
            c.execute(
                text(
                    "ALTER TABLE orchestration.source_integrations "
                    "DISABLE TRIGGER no_history_delete"
                )
            )
            c.execute(delete(integrations).where(target))
            c.execute(
                text(
                    "ALTER TABLE orchestration.source_integrations ENABLE TRIGGER no_history_delete"
                )
            )
        else:
            c.execute(
                text(
                    "ALTER TABLE orchestration.source_integrations "
                    "DISABLE TRIGGER integration_guard"
                )
            )
            c.execute(update(integrations).where(target).values(payload=payload))
            c.execute(
                text(
                    "ALTER TABLE orchestration.source_integrations ENABLE TRIGGER integration_guard"
                )
            )
    assert_rejected(
        complete_pilot,
        TrustedTestRecords(env.id, original),
        "missing trusted integration receipt" if case == "missing" else "invalid completed batch",
    )


def test_two_connections_race_once_and_restarts_only_lookup(complete_pilot: Pilot) -> None:
    env = complete_pilot.env
    race_db = create_engine(env.engine.url, poolclass=NullPool)
    barrier = Barrier(2)
    backend_ids: list[int] = []

    def synchronize(c: Connection) -> None:
        pid = c.scalar(text("SELECT pg_backend_pid()"))
        assert isinstance(pid, int)
        backend_ids.append(pid)
        barrier.wait(timeout=10)

    event.listen(race_db, "begin", synchronize)
    try:
        records = TrustedTestRecords(env.id, complete_pilot.evidence())
        with ThreadPoolExecutor(max_workers=2) as pool:
            calls = [
                pool.submit(
                    PostgresBatchStore(race_db, pr_records=records).reserve_final_pr,
                    env.id,
                    env.run.version,
                )
                for _ in range(2)
            ]
            decisions = [call.result(timeout=15) for call in calls]
        assert len(set(backend_ids)) == 2 and records.evidence_reads == 1
        assert decisions.count(BatchPRLookup(env.id, "already_reserved")) == 1
        assert sum(isinstance(entry, BatchPRSendDecision) for entry in decisions) == 1
        # The winning caller's successful reply was lost. Don't consume it.
        del decisions, calls
        event.remove(race_db, "begin", synchronize)
        with race_db.begin() as fresh:
            assert (
                fresh.scalar(
                    select(batch_runs.c.version)
                    .where(batch_runs.c.batch_id == env.id)
                    .with_for_update(nowait=True)
                )
                == env.run.version + 1
            )
            assert (
                fresh.scalar(
                    text("SELECT pg_try_advisory_xact_lock(:key)"), {"key": env.id.int % (2**63)}
                )
                is True
            )
        first = PostgresBatchStore(race_db)
        second = PostgresBatchStore(race_db)
        lookup = first.lookup_final_pr(env.id)
        assert lookup is not None and second.lookup_final_pr(env.id) == lookup
        assert first.reserve_final_pr(env.id, env.run.version) == BatchPRLookup(
            env.id, "already_reserved"
        )
        request, confirmation = lookup
        assert confirmation is None
        row, events = journal(complete_pilot, race_db)
        assert row["version"] == request.journal_version == env.run.version + 1
        assert len(events) == env.run.version + 1
        assert [item["event_id"] for item in events if "final_pr_request" in item["payload"]] == [
            request.operation_id
        ]
    finally:
        race_db.dispose()


def test_server_commit_without_acknowledgment_returns_lookup_only(
    complete_pilot: Pilot, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = complete_pilot.env
    records = TrustedTestRecords(env.id, complete_pilot.evidence())

    @contextmanager
    def missing_ack(engine: Engine) -> Iterator[Connection]:
        with queue_transaction(engine) as c:
            yield c
        raise QueueUnavailable("simulated lost successful PostgreSQL acknowledgement")

    with monkeypatch.context() as patch:
        patch.setattr(batch_module, "queue_transaction", missing_ack)
        store = PostgresBatchStore(env.engine, pr_records=records)
        assert store.reserve_final_pr(env.id, env.run.version) == BatchPRLookup(
            env.id, "commit_unknown"
        )
    first = PostgresBatchStore(env.engine)
    second = PostgresBatchStore(env.engine)
    lookup = first.lookup_final_pr(env.id)
    assert lookup is not None and second.lookup_final_pr(env.id) == lookup
    assert second.reserve_final_pr(env.id, env.run.version) == BatchPRLookup(
        env.id, "already_reserved"
    )
    run, events = journal(complete_pilot)
    assert run["version"] == len(events) == env.run.version + 1
    assert sum("final_pr_request" in item["payload"] for item in events) == 1


@pytest.mark.parametrize("case", ("foreign_operation", "wrong_digest", "wrong_proof_id", "future"))
def test_confirmation_verifier_cannot_attach_mismatched_proof(
    complete_pilot: Pilot, case: str
) -> None:
    store, records, request = reserve(complete_pilot)
    initial = journal(complete_pilot)
    proof = verified_proof(complete_pilot, request)
    original_id = proof.proof_id
    updates: dict[str, dict[str, Any]] = {
        "foreign_operation": {"operation_id": uuid4()},
        "wrong_digest": {"request_digest": "f" * 64},
        "wrong_proof_id": {"proof_id": uuid4()},
        "future": {"observed_at": proof.observed_at + timedelta(minutes=5)},
    }
    records.proofs[original_id] = proof.model_copy(update=updates[case])
    with pytest.raises(BatchRejected, match="does not bind"):
        store.confirm_final_pr(complete_pilot.env.id, original_id)
    assert journal(complete_pilot) == initial


def advance_sql(
    c: Connection, pilot: Pilot, version: int, payload: dict[str, Any], *, event_id: UUID | None
) -> None:
    batch_id = pilot.env.id
    payload["version"] = version + 1
    c.execute(
        update(batch_runs)
        .where(batch_runs.c.batch_id == batch_id, batch_runs.c.version == version)
        .values(version=version + 1, payload=payload)
    )
    if event_id is not None:
        c.execute(
            insert(batch_events).values(
                event_id=event_id, batch_id=batch_id, version=version + 1, payload=payload
            )
        )


@pytest.mark.parametrize(
    "case",
    (
        "omit_completed",
        "null_completed",
        "remove_completed",
        "replace_completed",
        "order_completed",
        "omit_operations",
        "null_operations",
        "order_operations",
        "null_failures",
    ),
)
def test_postgres_rejects_rewrites_of_ordered_batch_history(
    complete_pilot: Pilot, case: str
) -> None:
    before = journal(complete_pilot)
    row, _ = journal(complete_pilot)
    payload = row["payload"]
    action, key = case.split("_", maxsplit=1)
    if action == "omit":
        del payload[key]
    elif action == "null":
        payload[key] = None
    elif action == "remove":
        payload[key].pop()
    elif action == "replace":
        payload[key][0] = "LLM-999"
    else:
        payload[key].reverse()
    message = (
        "histories must be ordered"
        if action in {"omit", "order"} or key == "failures"
        else "histories must be ordered|batch identity/version/budget/history invariant"
    )
    with pytest.raises(DBAPIError, match=message):
        with complete_pilot.env.engine.begin() as c:
            advance_sql(c, complete_pilot, row["version"], payload, event_id=uuid4())
    assert journal(complete_pilot) == before


@pytest.mark.parametrize(
    "case",
    (
        "drop_request",
        "null_request",
        "replace_request",
        "order_receipts",
        "null_confirmation",
        "fake_confirmation",
        "drop_confirmation",
        "clear_confirmation",
        "replace_confirmation",
        "orphan_event",
    ),
)
def test_postgres_protects_request_and_confirmation_with_matching_events(
    complete_pilot: Pilot, case: str
) -> None:
    store, records, request = reserve(complete_pilot)
    env = complete_pilot.env
    proof = verified_proof(complete_pilot, request)
    if case in {"drop_confirmation", "clear_confirmation", "replace_confirmation"}:
        records.proofs[proof.proof_id] = proof
        store.confirm_final_pr(env.id, proof.proof_id)
    before = journal(complete_pilot)
    row, _ = journal(complete_pilot)
    payload = row["payload"]
    match case:
        case "drop_request":
            del payload["final_pr_request"]
        case "null_request":
            payload["final_pr_request"] = None
        case "replace_request":
            payload["final_pr_request"]["evidence"]["scope"]["source_ref"] = "refs/heads/fake"
        case "order_receipts":
            payload["final_pr_request"]["evidence"]["scope"]["binding"]["receipts"].reverse()
        case "null_confirmation" | "clear_confirmation":
            payload["final_pr_confirmation"] = None
        case "fake_confirmation":
            payload["final_pr_confirmation"] = proof.model_copy(
                update={"request_digest": "f" * 64}
            ).model_dump(mode="json")
        case "drop_confirmation":
            del payload["final_pr_confirmation"]
        case "replace_confirmation":
            payload["final_pr_confirmation"]["pr_number"] += 1
        case "orphan_event":
            del payload["final_pr_request"]
            with pytest.raises(DBAPIError, match="must match its journal transition"):
                with env.engine.begin() as c:
                    c.execute(
                        insert(batch_events).values(
                            event_id=uuid4(),
                            batch_id=env.id,
                            version=row["version"] + 1,
                            payload=payload,
                        )
                    )
            assert journal(complete_pilot) == before
            return
    with pytest.raises(DBAPIError, match="immutable and confirmation is one-way"):
        with env.engine.begin() as c:
            advance_sql(c, complete_pilot, row["version"], payload, event_id=proof.proof_id)
    assert journal(complete_pilot) == before


def test_postgres_requires_same_transaction_exact_reservation_event(complete_pilot: Pilot) -> None:
    env = complete_pilot.env
    before = journal(complete_pilot)
    row, _ = journal(complete_pilot)
    evidence = complete_pilot.evidence()
    request = BatchPRRequest.reserve(evidence, env.run.version + 1, env.auth.current_time())
    payload = row["payload"]
    payload["final_pr_request"] = request.model_dump(mode="json")
    with pytest.raises(DBAPIError, match="requires its exact journal event"):
        with env.engine.begin() as c:
            advance_sql(c, complete_pilot, row["version"], payload, event_id=None)
    with pytest.raises(DBAPIError, match="must match its journal transition"):
        with env.engine.begin() as c:
            advance_sql(c, complete_pilot, row["version"], payload, event_id=uuid4())
    assert journal(complete_pilot) == before
    assert PostgresBatchStore(env.engine).lookup_final_pr(env.id) is None


def serialized_history(engine: Engine) -> tuple[list[tuple[Any, ...]], ...]:
    with engine.connect() as c:
        return tuple(
            [tuple(row) for row in c.execute(query)]
            for query in (
                select(batch_runs.c.version, batch_runs.c.payload.cast(Text)).order_by(
                    batch_runs.c.version
                ),
                select(batch_events.c.version, batch_events.c.payload.cast(Text)).order_by(
                    batch_events.c.version
                ),
                select(manifests.c.manifest_hash, manifests.c.payload.cast(Text)).order_by(
                    manifests.c.revision
                ),
            )
        )


def test_populated_upgrade_preserves_legacy_bytes_and_final_history_blocks_downgrade(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = Config("alembic.ini")
    legacy_head = "0068_verified_quota_retry"
    command.downgrade(config, legacy_head)
    with pilot_batch(queue_engine, monkeypatch, tmp_path, content_rule=None, count=1) as pilot:
        pilot.complete("LLM-101")
        before = serialized_history(queue_engine)
        assert all(before)
        command.upgrade(config, "head")
        command.check(config)
        assert serialized_history(queue_engine) == before
        command.downgrade(config, legacy_head)
        assert serialized_history(queue_engine) == before
        command.upgrade(config, "head")
        store, records, request = reserve(pilot)
        proof = verified_proof(pilot, request)
        records.proofs[proof.proof_id] = proof
        store.confirm_final_pr(pilot.env.id, proof.proof_id)
        confirmed = serialized_history(queue_engine)
        with pytest.raises(DBAPIError, match="final batch PR history must be preserved"):
            command.downgrade(config, legacy_head)
        assert serialized_history(queue_engine) == confirmed
        command.check(config)


def await_batch_write_wait(c: Connection, table: str) -> None:
    deadline = time.monotonic() + 1.8
    while time.monotonic() < deadline:
        if c.scalar(
            text("""
            SELECT EXISTS (
              SELECT 1 FROM pg_locks
              WHERE pid <> pg_backend_pid() AND NOT granted
                AND relation = CAST(:relation AS regclass) AND mode = 'RowExclusiveLock'
            )
            """),
            {"relation": f"orchestration.{table}"},
        ):
            return
        time.sleep(0.01)
    pytest.fail(f"the writer never reached the blocked {table} write")


@pytest.mark.parametrize("table", ("supervisor_batches", "supervisor_batch_events"))
@pytest.mark.parametrize("window", ("refs", "review", "regression", "permit", "current"))
def test_reservation_rechecks_each_window_after_real_table_wait(
    complete_pilot: Pilot, table: str, window: str
) -> None:
    env = complete_pilot.env
    before = journal(complete_pilot)
    cutoffs: list[datetime] = []

    class ShortWindow(TrustedTestRecords):
        def current_evidence(self, c: Connection, batch_id: UUID) -> BatchPREvidence:
            evidence = super().current_evidence(c, batch_id)
            assert evidence is not None
            cutoff = database_now(c) + timedelta(milliseconds=450)
            cutoffs.append(cutoff)
            if window == "refs":
                return evidence.model_copy(update={"refs_expires_at": cutoff})
            if window == "current":
                return evidence
            check = getattr(evidence, window)
            return evidence.model_copy(
                update={window: check.model_copy(update={"expires_at": cutoff})}
            )

    store = PostgresBatchStore(
        env.engine, pr_records=ShortWindow(env.id, complete_pilot.evidence())
    )
    with ThreadPoolExecutor(max_workers=1) as pool:
        with env.engine.begin() as blocker:
            blocker.execute(text(f"LOCK TABLE orchestration.{table} IN SHARE MODE"))
            future = pool.submit(store.reserve_final_pr, env.id, env.run.version)
            await_batch_write_wait(blocker, table)
            assert len(cutoffs) == 1
            if window != "current":
                wait = (cutoffs[0] - database_now(blocker)).total_seconds()
                time.sleep(max(wait, 0) + 0.02)
        if window == "current":
            decision = future.result(timeout=5)
            assert isinstance(decision, BatchPRSendDecision) and decision.take() is not None
            assert len(journal(complete_pilot)[1]) == len(before[1]) + 1
        else:
            with pytest.raises(BatchRejected, match="expired while writing"):
                future.result(timeout=5)
            assert journal(complete_pilot) == before
            assert store.lookup_final_pr(env.id) is None


@pytest.mark.parametrize("table", ("supervisor_batches", "supervisor_batch_events"))
def test_confirmation_rechecks_approval_after_real_table_wait(
    complete_pilot: Pilot, monkeypatch: pytest.MonkeyPatch, table: str
) -> None:
    env = complete_pilot.env
    store, records, request = reserve(complete_pilot)
    proof = verified_proof(complete_pilot, request)
    records.proofs[proof.proof_id] = proof
    before = journal(complete_pilot)
    # Advance only the application clock's origin to exercise the stored approval deadline.
    # Both samples still advance with PostgreSQL time during the actual lock wait.
    deadline = env.auth.current_time() + timedelta(milliseconds=850)
    offset = env.manifest.expires_at - deadline
    seen: list[datetime] = []

    def adjusted_db_clock(c: Connection) -> datetime:
        current = database_now(c) + offset
        seen.append(current)
        return current

    monkeypatch.setattr(batch_module, "database_now", adjusted_db_clock)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with env.engine.begin() as blocker:
            blocker.execute(text(f"LOCK TABLE orchestration.{table} IN SHARE MODE"))
            future = pool.submit(store.confirm_final_pr, env.id, proof.proof_id)
            await_batch_write_wait(blocker, table)
            assert len(seen) == 1 and seen[0] < env.manifest.expires_at
            wait = (deadline - database_now(blocker)).total_seconds()
            time.sleep(max(wait, 0) + 0.02)
        with pytest.raises(BatchRejected, match="confirmation authority expired while writing"):
            future.result(timeout=5)
    assert seen[-1] >= env.manifest.expires_at
    assert journal(complete_pilot) == before
    assert store.lookup_final_pr(env.id) == (request, None)


def same_batch_job(pilot: Pilot, batch_id: UUID | None = None) -> JobSpec:
    env = pilot.env
    return spec(
        issue_id="LLM-101",
        batch_id=batch_id or env.id,
        manifest_revision=env.manifest.revision,
        manifest_hash=env.manifest.digest,
        policy_revision=env.manifest.policy_revision,
        scope_hash=env.manifest.tasks[0].scope_hash,
        base_sha=env.run.head_sha,
        role="DEV",
    )


def test_queue_commit_first_forces_reservation_to_observe_outstanding_work(
    complete_pilot: Pilot,
) -> None:
    env = complete_pilot.env
    before = journal(complete_pilot)
    records = TrustedTestRecords(env.id, complete_pilot.evidence())
    store = PostgresBatchStore(env.engine, pr_records=records)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with env.engine.begin() as writer:
            row = PostgresJobQueue.enqueue_in_transaction(writer, same_batch_job(complete_pilot))
            future = pool.submit(store.reserve_final_pr, env.id, env.run.version)
            deadline = time.monotonic() + 1.8
            while time.monotonic() < deadline:
                if writer.scalar(
                    text("""
                    SELECT EXISTS (
                      SELECT 1 FROM pg_locks
                      WHERE locktype = 'advisory' AND mode = 'ExclusiveLock'
                        AND NOT granted AND pid <> pg_backend_pid()
                    )
                """)
                ):
                    break
                time.sleep(0.01)
            else:
                pytest.fail("the reservation did not wait for the queue transaction")
        with pytest.raises(BatchRejected, match="outstanding job"):
            future.result(timeout=5)
    assert PostgresJobQueue(env.engine).get_job(row.job_id) == row
    assert journal(complete_pilot) == before and not records.evidence_reads


def test_committed_reservation_blocks_direct_work_and_preserves_safe_queue_replay(
    complete_pilot: Pilot,
) -> None:
    env = complete_pilot.env
    queue = PostgresJobQueue(env.engine)
    request = same_batch_job(complete_pilot)
    original = queue.enqueue(request)
    with env.engine.begin() as c:
        c.execute(update(jobs).where(jobs.c.job_id == original.job_id).values(state="cancelled"))
    _, _, reserved = reserve(complete_pilot)
    before = journal(complete_pilot)
    with pytest.raises(DBAPIError, match="precludes outstanding work"):
        queue.enqueue(same_batch_job(complete_pilot))
    with pytest.raises(DBAPIError, match="precludes outstanding work"):
        with env.engine.begin() as c:
            c.execute(update(jobs).where(jobs.c.job_id == original.job_id).values(state="queued"))
    replay = queue.enqueue(request)
    assert replay.job_id == original.job_id and replay.state == "cancelled"
    unrelated = queue.enqueue(same_batch_job(complete_pilot, batch_id=uuid4()))
    claim = queue.claim("fixture", uuid4())
    assert claim is not None and claim.job.job_id == unrelated.job_id
    assert journal(complete_pilot) == before
    assert PostgresBatchStore(env.engine).lookup_final_pr(env.id) == (reserved, None)


@pytest.mark.parametrize("table", ("supervisor_batches", "supervisor_batch_events"))
def test_reservation_first_blocks_queue_during_both_projection_writes(
    complete_pilot: Pilot, table: str
) -> None:
    env = complete_pilot.env
    store = PostgresBatchStore(
        env.engine, pr_records=TrustedTestRecords(env.id, complete_pilot.evidence())
    )
    with ThreadPoolExecutor(max_workers=1) as pool:
        with env.engine.begin() as blocker:
            blocker.execute(text(f"LOCK TABLE orchestration.{table} IN SHARE MODE"))
            future = pool.submit(store.reserve_final_pr, env.id, env.run.version)
            await_batch_write_wait(blocker, table)
            with pytest.raises(DBAPIError, match="lock timeout"):
                with env.engine.begin() as writer:
                    writer.execute(text("SET LOCAL lock_timeout = '300ms'"))
                    PostgresJobQueue.enqueue_in_transaction(writer, same_batch_job(complete_pilot))
        decision = future.result(timeout=5)
    assert isinstance(decision, BatchPRSendDecision) and decision.take() is not None
    with env.engine.connect() as c:
        assert c.scalar(select(jobs.c.job_id).where(jobs.c.batch_id == env.id)) is None


def test_synchronization_acknowledgment_requires_its_event(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    with pilot_batch(queue_engine, monkeypatch, tmp_path, count=1) as pilot:
        pilot.complete("LLM-101", sync=False)
        row, events = journal(pilot)
        payload = deepcopy(row["payload"])
        payload["sync_pending"] = None
        with pytest.raises(DBAPIError, match="requires its exact journal event"):
            with queue_engine.begin() as c:
                advance_sql(c, pilot, row["version"], payload, event_id=None)
        assert journal(pilot) == (row, events)


@pytest.mark.parametrize("count", (1, 2))
def test_legacy_missing_acknowledgment_cannot_reserve_after_upgrade(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, count: int
) -> None:
    config = Config("alembic.ini")
    command.downgrade(config, "0068_verified_quota_retry")
    try:
        with pilot_batch(queue_engine, monkeypatch, tmp_path, count=count) as pilot:
            env = pilot.env
            pilot.complete("LLM-101", sync=False)
            row, _ = journal(pilot)
            payload = row["payload"]
            payload["sync_pending"] = None
            with queue_engine.begin() as c:
                advance_sql(c, pilot, row["version"], payload, event_id=None)
            env.run = env.store.get(env.id)
            if count == 2:
                pilot.complete("LLM-103")
            before = serialized_history(queue_engine)
            command.upgrade(config, "head")
            assert serialized_history(queue_engine) == before
            records = TrustedTestRecords(env.id, pilot.evidence())
            assert_rejected(pilot, records, "batch (synchronization journal|journal lacks)")
            assert not records.evidence_reads
    finally:
        command.upgrade(config, "head")


def rehash_sql_request(request: dict[str, Any]) -> None:
    evidence = request["evidence"]
    scope_hash = content_hash(evidence["scope"])
    for name in ("regression", "review", "permit"):
        evidence[name]["scope_sha256"] = scope_hash
    request["evidence_digest"] = content_hash(
        {key: value for key, value in request.items() if key != "evidence_digest"}
    )


@pytest.mark.parametrize(
    "case",
    (
        "false_receipt_digest",
        "foreign_approval",
        "wrong_policy_hash",
        "failed_review",
        "incomplete_identity",
        "dependent_reviewer",
        "naive_reservation_time",
        "decimal_version",
        "scope_digest_mismatch",
        "event_type_drift",
        "canonical_unicode",
    ),
)
def test_database_checks_nested_evidence_and_canonical_snapshot(
    complete_pilot: Pilot, case: str
) -> None:
    env = complete_pilot.env
    row, events = journal(complete_pilot)
    payload = deepcopy(row["payload"])
    original = BatchPRRequest.reserve(
        complete_pilot.evidence(), env.run.version + 1, env.auth.current_time()
    )
    request = payload["final_pr_request"] = original.model_dump(mode="json")
    evidence = request["evidence"]
    scope = evidence["scope"]
    binding = scope["binding"]
    match case:
        case "false_receipt_digest":
            binding["receipts"][0]["receipt_sha256"] = "f" * 64
        case "foreign_approval":
            binding["approval_id"] = str(uuid4())
        case "wrong_policy_hash":
            binding["policy"]["policy_hash"] = "f" * 64
        case "failed_review":
            evidence["review"]["verdict"] = "FAIL"
        case "incomplete_identity":
            del evidence["review"]["identity"]["session_id"]
        case "dependent_reviewer":
            evidence["review"]["identity"]["principal_id"] = scope["contributors"][0][
                "principal_id"
            ]
        case "naive_reservation_time":
            request["reserved_at"] = original.reserved_at.replace(tzinfo=None).isoformat()
        case "decimal_version":
            request["journal_version"] = float(request["journal_version"])
        case "canonical_unicode":
            scope["source_ownership_ref"] = 'Контрол/Café 🚀 "ref"\n\x7f'
    rehash_sql_request(request)
    if case == "scope_digest_mismatch":
        evidence["review"]["scope_sha256"] = "0" * 64
        request["evidence_digest"] = content_hash(
            {key: value for key, value in request.items() if key != "evidence_digest"}
        )
    if case == "canonical_unicode":
        with env.engine.begin() as writer:
            advance_sql(
                writer, complete_pilot, env.run.version, payload, event_id=original.operation_id
            )
        stored = PostgresBatchStore(env.engine).lookup_final_pr(env.id)
        assert stored == (BatchPRRequest.model_validate(request), None)
        assert len(journal(complete_pilot)[1]) == len(events) + 1
        return
    with pytest.raises(DBAPIError, match="final PR reservation must|batch event must match"):
        with env.engine.begin() as writer:
            with_event = original.operation_id if case != "event_type_drift" else None
            advance_sql(writer, complete_pilot, env.run.version, payload, event_id=with_event)
            if case == "event_type_drift":
                altered = deepcopy(payload)
                altered["final_pr_request"]["journal_version"] = float(original.journal_version)
                writer.execute(
                    insert(batch_events).values(
                        event_id=original.operation_id,
                        batch_id=env.id,
                        version=original.journal_version,
                        payload=altered,
                    )
                )
    assert journal(complete_pilot) == (row, events)
    assert PostgresBatchStore(env.engine).lookup_final_pr(env.id) is None


@pytest.mark.parametrize("case", ("numeric_hash", "naive_time", "future_time", "decimal_request"))
def test_postgres_rejects_malformed_confirmation_with_its_correct_event_id(
    complete_pilot: Pilot, case: str
) -> None:
    env = complete_pilot.env
    _, _, request = reserve(complete_pilot)
    row, events = journal(complete_pilot)
    payload = deepcopy(row["payload"])
    proof = verified_proof(complete_pilot, request)
    confirmation = payload["final_pr_confirmation"] = proof.model_dump(mode="json")
    if case == "numeric_hash":
        confirmation["proof_sha256"] = int(confirmation["proof_sha256"])
    elif case == "naive_time":
        confirmation["observed_at"] = proof.observed_at.replace(tzinfo=None).isoformat()
    elif case == "future_time":
        confirmation["observed_at"] = (proof.observed_at + timedelta(days=1)).isoformat()
    else:
        payload["final_pr_request"]["journal_version"] = float(request.journal_version)
    with pytest.raises(DBAPIError, match="immutable and confirmation is one-way"):
        with env.engine.begin() as writer:
            advance_sql(writer, complete_pilot, row["version"], payload, event_id=proof.proof_id)
    assert journal(complete_pilot) == (row, events)
    assert PostgresBatchStore(env.engine).lookup_final_pr(env.id) == (request, None)


def test_decision_is_consumed_once_across_threads_and_lookup_cannot_issue_it(
    complete_pilot: Pilot,
) -> None:
    env = complete_pilot.env
    records = TrustedTestRecords(env.id, complete_pilot.evidence())
    store = PostgresBatchStore(env.engine, pr_records=records)
    decision = store.reserve_final_pr(env.id, env.run.version)
    assert isinstance(decision, BatchPRSendDecision)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: decision.take(), range(16)))
    issued = [request for request in results if request is not None]
    assert len(issued) == 1
    request = issued[0]
    lookup = PostgresBatchStore(env.engine).lookup_final_pr(env.id)
    assert lookup == (request, None)
    with pytest.raises(TypeError, match="acknowledged first reservation"):
        BatchPRSendDecision(lookup[0])
    proof = verified_proof(complete_pilot, request)
    records.proofs[proof.proof_id] = proof
    assert store.confirm_final_pr(env.id, proof.proof_id) == proof
    assert store.confirm_final_pr(env.id, proof.proof_id) == proof
    confirmed = PostgresBatchStore(env.engine).lookup_final_pr(env.id)
    assert confirmed == (request, proof)
    with pytest.raises(TypeError, match="acknowledged first reservation"):
        BatchPRSendDecision(confirmed[0])


def test_stale_repeatable_read_queue_writer_cannot_miss_committed_request(
    complete_pilot: Pilot,
) -> None:
    env = complete_pilot.env
    with env.engine.connect().execution_options(isolation_level="REPEATABLE READ") as writer:
        with pytest.raises(DBAPIError) as rejected, writer.begin():
            assert (
                writer.scalar(select(batch_runs.c.version).where(batch_runs.c.batch_id == env.id))
                == env.run.version
            )
            _, _, request = reserve(complete_pilot)
            PostgresJobQueue.enqueue_in_transaction(writer, same_batch_job(complete_pilot))
        assert getattr(rejected.value.orig, "sqlstate", None) == "40001"
    assert PostgresBatchStore(env.engine).lookup_final_pr(env.id) == (request, None)
    with env.engine.connect() as observer:
        assert observer.scalar(select(jobs.c.job_id).where(jobs.c.batch_id == env.id)) is None


def test_database_derives_the_existing_operation_id_convention(queue_engine: Engine) -> None:
    batches = (
        UUID(int=0),
        UUID(int=(1 << 128) - 1),
        UUID("8badf00d-1234-5678-90ab-fedcba987654"),
        UUID("00112233-4455-6677-8899-aabbccddeeff"),
    )
    with queue_engine.connect() as observer:
        for batch_id in batches:
            expected = uuid5(batch_id, "orchestrator:final-batch-pr")
            assert (
                observer.scalar(
                    text("SELECT orchestration.batch_pr_operation_id(CAST(:batch_id AS uuid))"),
                    {"batch_id": str(batch_id)},
                )
                == expected
            )


@pytest.mark.parametrize("case", ("foreign_batch_id", "other_operation_name", "omitted_generation"))
def test_first_request_rejects_noncanonical_identity_and_generation(
    complete_pilot: Pilot, case: str
) -> None:
    env = complete_pilot.env
    row, events = journal(complete_pilot)
    before = serialized_history(env.engine)
    payload = deepcopy(row["payload"])
    original = BatchPRRequest.reserve(
        complete_pilot.evidence(generation=None), env.run.version + 1, env.auth.current_time()
    )
    request = payload["final_pr_request"] = original.model_dump(mode="json")
    event_id = original.operation_id
    if case == "omitted_generation":
        del request["evidence"]["scope"]["source_generation"]
        with pytest.raises(ValidationError, match="source_generation"):
            BatchPRScope.model_validate(request["evidence"]["scope"])
        message = "must bind the unchanged settled batch"
    else:
        event_id = (
            uuid5(UUID(int=env.id.int ^ 1), "orchestrator:final-batch-pr")
            if case == "foreign_batch_id"
            else uuid5(env.id, "orchestrator:other-operation")
        )
        request["operation_id"] = str(event_id)
        message = "final PR operation ID must match its batch"
    rehash_sql_request(request)
    with pytest.raises(DBAPIError, match=message):
        with env.engine.begin() as writer:
            advance_sql(writer, complete_pilot, row["version"], payload, event_id=event_id)

    assert serialized_history(env.engine) == before
    assert journal(complete_pilot) == (row, events)
    assert PostgresBatchStore(env.engine).lookup_final_pr(env.id) is None


@pytest.mark.parametrize("generation", (None, "source-incarnation-2"))
def test_canonical_generation_and_digest_survive_sql_write_and_fresh_lookup(
    complete_pilot: Pilot, generation: str | None
) -> None:
    env = complete_pilot.env
    row, events = journal(complete_pilot)
    evidence = complete_pilot.evidence(generation=generation)
    original = BatchPRRequest.reserve(evidence, env.run.version + 1, env.auth.current_time())
    assert original.operation_id == uuid5(env.id, "orchestrator:final-batch-pr")
    payload = deepcopy(row["payload"])
    request = payload["final_pr_request"] = original.model_dump(mode="json")
    assert request["evidence"]["scope"]["source_generation"] == generation
    with env.engine.begin() as writer:
        advance_sql(writer, complete_pilot, row["version"], payload, event_id=original.operation_id)
    fresh = PostgresBatchStore(env.engine)
    recovered = fresh.lookup_final_pr(env.id)
    assert recovered == (original, None)
    assert recovered[0].evidence_digest == request["evidence_digest"]
    assert recovered[0].evidence.scope.digest == evidence.scope.digest
    assert fresh.reserve_final_pr(env.id, env.run.version) == BatchPRLookup(
        env.id, "already_reserved"
    )
    new_row, new_events = journal(complete_pilot)
    assert new_row["payload"] == new_events[-1]["payload"] == payload
    assert new_events[:-1] == events
