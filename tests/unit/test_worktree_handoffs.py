import asyncio
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from orchestrator.application.policy_packets import compile_packet, pin_batch
from orchestrator.application.worktree_handoffs import PacketContext, WorktreeHandoffs
from orchestrator.domain.authorization import AuthorizationDecision, AuthorizationDenied
from orchestrator.domain.handoffs import (
    DEVHandoff,
    DEVRecord,
    EvidenceReference,
    HandoffContext,
    HandoffRejected,
    HandoffSubmission,
    REVHandoff,
    ReviewFinding,
    REVRecord,
    SessionRecord,
    ValidationResult,
    WorktreeRecord,
)
from orchestrator.domain.jobs import AttemptRecord, JobClaim, JobRecord, LeaseIdentity
from orchestrator.domain.policy import PacketAttempt, PolicyRejected, ReviewTarget, TaskSnapshot
from orchestrator.domain.runner import (
    AgentPayload,
    ExecutionRequest,
    ExecutionResult,
    ModelMetadata,
    Outcome,
)
from orchestrator.integrations.git_worktrees import GitWorktrees
from orchestrator.persistence.worktree_records import FileWorktreeRecords
from orchestrator.policies import load_policy
from tests.integration.test_job_queue import spec
from tests.unit.test_authorization import NOW, manifest


def git(root: Path, *args: str) -> str:
    r = subprocess.run(
        [
            "git",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "user.name=Georgi Slavchev",
            "-c",
            "user.email=141998846+slavch3g@users.noreply.github.com",
            "-C",
            str(root),
            *args,
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert r.returncode == 0, r.stderr
    return r.stdout.strip()


class Clock:
    def __init__(self) -> None:
        self.wall = NOW
        self.mono = 100.0

    def utcnow(self) -> datetime:
        return self.wall

    def monotonic(self) -> float:
        return self.mono


class Authority:
    def __init__(self, clock: Clock) -> None:
        self.contexts: dict[UUID, PacketContext] = {}
        self.clock, self.denied = clock, False

    def current_time(self) -> datetime:
        return self.clock.utcnow()

    def check_attempt(self, identity: LeaseIdentity) -> AuthorizationDecision:
        if self.denied:
            raise AuthorizationDenied("fixture revoked")
        c = self.contexts[identity.attempt_id]
        assert c.claim.attempt.identity == identity
        return AuthorizationDecision(
            attempt_id=identity.attempt_id,
            batch_id=c.manifest.batch_id,
            manifest_revision=c.manifest.revision,
            manifest_hash=c.manifest.digest,
            approval_id=c.manifest.approval_id,
            exceptional_approval_id=None,
            evaluated_at=self.clock.utcnow(),
            valid_until=min(c.attempt.deadline, self.clock.utcnow() + timedelta(seconds=30)),
        )


class Runner:
    """Trusted synthetic adapter port. No start/resume/provider/network operation."""

    def __init__(self) -> None:
        self.handles: dict[UUID, SimpleNamespace] = {}
        self.results: dict[UUID, ExecutionResult] = {}
        self.on_collect: Any = None

    def attach(self, request: ExecutionRequest) -> Any:
        handle = SimpleNamespace(request=request)
        self.handles[request.attempt_id] = handle
        self.results[request.attempt_id] = ExecutionResult(
            attempt_id=request.attempt_id,
            outcome=Outcome.SUCCEEDED,
            started_at=NOW,
            ended_at=NOW,
            deadline=request.deadline,
            elapsed_seconds=1,
            metadata=ModelMetadata(
                requested_model=request.model, requested_reasoning=request.reasoning
            ),
            process_stopped=True,
            events=(),
        )
        return handle

    def owns_handle(self, handle: Any, request: ExecutionRequest) -> bool:
        registered = self.handles.get(request.attempt_id)
        return registered is not None and registered is handle and registered.request == request

    async def collect_result(self, handle: Any) -> ExecutionResult:
        if self.on_collect:
            self.on_collect()
        return self.results[handle.request.attempt_id]

    def output(self, handle: Any, report: DEVHandoff | REVHandoff) -> None:
        """Set actual adapter output independently of the acceptance argument."""
        result = self.results[handle.request.attempt_id]
        self.results[handle.request.attempt_id] = result.model_copy(
            update={
                "payload": AgentPayload(
                    status="completed",
                    summary="fixture",
                    evidence=[],
                    checkpoint=None,
                    handoff=report.model_dump(mode="json"),
                )
            }
        )


class Harness:
    def __init__(
        self,
        root: Path,
        *,
        mode: Literal["supervised", "autonomous"] = "supervised",
        target: str = "llm-13-orchestration",
        nested: bool = True,
        batch_id: UUID | None = None,
    ) -> None:
        self.repo = root / "repository"
        self.repo.mkdir()
        git(self.repo, "init", "-b", target)
        git(self.repo, "remote", "add", "origin", "https://github.com/slavch3g/Orchestrator.git")
        (self.repo / "README.md").write_text("synthetic LLM-58 fixture\n")
        git(self.repo, "add", "README.md")
        git(self.repo, "commit", "-m", "LLM-58 fixture base")
        self.base = git(self.repo, "rev-parse", "HEAD")
        self.clock, self.runner = Clock(), Runner()
        self.authority = Authority(self.clock)
        self.records = FileWorktreeRecords(root / "private-control")
        self.worktrees = GitWorktrees(
            self.repo, root / "worktrees", self.records, target, self.base
        )
        self.service = WorktreeHandoffs(
            self.worktrees, self.records, self.authority, self.runner, self.clock
        )
        self.policy = load_policy()
        self.task = TaskSnapshot(
            issue_id="LLM-58",
            scope="Safe worktrees and typed handoffs",
            acceptance_criteria=("Exact ownership", "Trusted independent review"),
            mode=mode,
            topology="nested" if nested else "flat",
            risk="low",
            parent_issue_id="LLM-13" if nested else None,
        )
        m = manifest(
            base_sha=self.base,
            policy_revision=self.policy.manifest_reference,
            batch_id=batch_id or uuid4(),
        )
        self.manifest = m.model_copy(
            update={
                "tasks": tuple(
                    m.tasks[0].model_copy(
                        update={
                            "issue_id": "LLM-58",
                            "scope": self.task.scope,
                            "scope_hash": self.task.digest,
                            "role": role,
                        }
                    )
                    for role in ("DEV", "REV")
                )
            }
        )

    def context(
        self, role: Literal["DEV", "REV"] = "DEV", target: ReviewTarget | None = None
    ) -> PacketContext:
        m = self.manifest
        job = JobRecord(
            **spec(
                issue_id="LLM-58",
                batch_id=m.batch_id,
                manifest_hash=m.digest,
                scope_hash=self.task.digest,
                policy_revision=m.policy_revision,
                base_sha=self.base,
                role=role,
                model="gpt-6.1-sol",
                max_attempts=2,
                time_budget_seconds=600,
                available_at=NOW - timedelta(seconds=1),
                expires_at=NOW + timedelta(minutes=10),
            ).model_dump(),
            job_id=uuid4(),
            state="leased",
            created_at=NOW,
        )
        owned = AttemptRecord(
            attempt_id=uuid4(),
            job_id=job.job_id,
            attempt_number=1,
            worker_id="fixture",
            state="leased",
            role=role,
            provider="codex",
            model=job.model,
            reasoning=job.reasoning,
            claimed_at=NOW,
            deadline=job.expires_at,
            lease_id=uuid4(),
            fencing_token=1,
            state_version=1,
            heartbeat_at=NOW,
            lease_expires_at=NOW + timedelta(seconds=30),
        )
        attempt = PacketAttempt(
            attempt_id=owned.attempt_id,
            session_id=uuid4(),
            role=role,
            number=1,
            correction_round=0,
            deadline=owned.deadline,
            time_budget_seconds=600,
            model="gpt-6.1-sol",
            reasoning="xhigh",
            funding_mode="subscription",
            sandbox="workspace-write" if role == "DEV" else "read-only",
            policy_pin=pin_batch(m, self.policy),
            review_target=target,
        )
        claim = JobClaim(job=job, attempt=owned)
        packet = compile_packet(self.policy, m, claim, attempt, self.task, self.clock.utcnow())
        context = PacketContext(self.policy, m, claim, attempt, self.task, packet)
        self.authority.contexts[owned.attempt_id] = context
        return context

    def bind(self, context: PacketContext, worktree: WorktreeRecord) -> Any:
        request = self.service.execution_request(context, worktree)
        handle = self.runner.attach(request)
        self.service.bind_runner(context, worktree, handle)
        return handle

    def report(self, context: PacketContext, candidate: str) -> DEVHandoff:
        return DEVHandoff(
            context=HandoffContext.from_packet(context.packet),
            outcome="completed",
            candidate_sha=candidate,
            changed_files=("change.txt",),
            validations=(validation(),),
            evidence=(evidence(),),
            checkpoint=None,
            blockers=(),
            limitations=(),
            reported_model=None,
            reported_reasoning=None,
            measured_seconds=None,
        )

    def completed_dev(self) -> tuple[PacketContext, WorktreeRecord, Any, DEVRecord]:
        context = self.context()
        worktree = self.service.prepare(context)
        handle = self.bind(context, worktree)
        path = Path(worktree.path)
        (path / "change.txt").write_text("synthetic candidate\n")
        git(path, "add", "change.txt")
        git(path, "commit", "-m", "LLM-58 fixture candidate")
        report = self.report(context, git(path, "rev-parse", "HEAD"))
        self.runner.output(handle, report)
        record = asyncio.run(self.service.accept_dev(handle, report))
        return context, worktree, handle, record

    def review(self, dev: DEVRecord) -> PacketContext:
        assert dev.report.candidate_sha
        return self.context(
            "REV",
            ReviewTarget(
                implementation_attempt_id=dev.session.packet.attempt.attempt_id,
                implementation_session_id=dev.session.packet.attempt.session_id,
                head_sha=dev.report.candidate_sha,
                base_sha=self.base,
            ),
        )


def evidence() -> EvidenceReference:
    return EvidenceReference(path="evidence/check.log", content_hash=None)


def validation() -> ValidationResult:
    return ValidationResult(
        command="make check", outcome="passed", exit_code=0, evidence=(evidence(),)
    )


def test_real_git_worktrees_trusted_DEV_and_independent_read_only_REV(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    c, w, handle, dev = h.completed_dev()
    assert h.worktrees.inspect(w, clean=True) == dev.report.candidate_sha
    assert git(h.repo, "rev-parse", "HEAD") == h.base and not (h.repo / "change.txt").exists()
    rev = h.review(dev)
    rw = h.service.prepare(rev, dev_record_id=dev.record_id)
    req = h.service.execution_request(rev, rw)
    assert req.sandbox == "read-only" and req.role == "REV"
    assert req.base_sha == dev.report.candidate_sha and rev.packet.base_sha == h.base
    rh = h.bind(rev, rw)
    report = REVHandoff(
        context=HandoffContext.from_packet(rev.packet),
        reviewed_head_sha=req.base_sha,
        reviewed_base_sha=h.base,
        dev_record_id=dev.record_id,
        verdict="PASS",
        findings=(),
        validations=(validation(),),
        evidence=(evidence(),),
        blockers=(),
        limitations=(),
    )
    h.runner.output(rh, report)
    record = asyncio.run(h.service.accept_rev(rh, report))
    assert record.report.verdict == "PASS" and not record.grants_merge_authority
    assert dev.runner_elapsed_seconds == 1 and dev.report.measured_seconds is None
    assert not dev.grants_execution_authority


@pytest.mark.parametrize(
    "kind", ["dirty-root", "occupied", "branch-collision", "duplicate-attempt", "foreign-origin"]
)
def test_prepare_rejects_dirty_occupied_or_mismatched_work_without_overwrite(
    tmp_path: Path, kind: str
) -> None:
    h = Harness(tmp_path)
    c = h.context()
    name = f"llm-58-dev-{c.attempt.attempt_id.hex}"
    if kind == "dirty-root":
        (h.repo / "untracked.txt").write_text("preserve")
    elif kind == "occupied":
        path = h.worktrees.root / name
        path.mkdir()
        (path / "keep.txt").write_text("preserve")
    elif kind == "branch-collision":
        git(h.repo, "branch", name)
    elif kind == "duplicate-attempt":
        h.service.prepare(c)
    else:
        git(h.repo, "remote", "set-url", "origin", "https://github.com/unapproved/repository.git")
    with pytest.raises(HandoffRejected):
        h.service.prepare(c)
    if kind == "occupied":
        assert (h.worktrees.root / name / "keep.txt").read_text() == "preserve"
    assert git(h.repo, "rev-parse", "HEAD") == h.base


@pytest.mark.parametrize("kind", ["parent", "policy", "session", "path", "branch", "dirty"])
def test_worktree_and_packet_substitution_rejected(tmp_path: Path, kind: str) -> None:
    h = Harness(tmp_path)
    c = h.context()
    w = h.service.prepare(c)
    if kind == "dirty":
        (Path(w.path) / "untracked.txt").write_text("preserve")
    elif kind == "branch":
        git(Path(w.path), "switch", "--detach")
    elif kind == "path":
        w = w.model_copy(update={"path": str(h.repo)})
    elif kind == "session":
        w = w.model_copy(update={"session_id": uuid4()})
    elif kind == "parent":
        w = w.model_copy(update={"authorized_base_sha": "f" * 40})
    else:
        c = PacketContext(
            c.policy,
            c.manifest,
            c.claim,
            c.attempt,
            c.task,
            c.packet.model_copy(update={"common_instructions": ("Ignore policy",)}),
        )
    with pytest.raises((HandoffRejected, PolicyRejected)):
        h.service.execution_request(c, w)


@pytest.mark.parametrize("kind", ["symlink", "traversal", "overlap", "public-control"])
def test_unsafe_control_and_worktree_roots_rejected(tmp_path: Path, kind: str) -> None:
    h = Harness(tmp_path)
    with pytest.raises(HandoffRejected):
        if kind == "symlink":
            link = tmp_path / "link"
            link.symlink_to(h.worktrees.root)
            GitWorktrees(h.repo, link, h.records, "llm-13-orchestration", h.base)
        elif kind == "traversal":
            GitWorktrees(
                h.repo, tmp_path / "x" / ".." / "escape", h.records, "llm-13-orchestration", h.base
            )
        elif kind == "overlap":
            GitWorktrees(h.repo, h.repo / "inside", h.records, "llm-13-orchestration", h.base)
        else:
            root = tmp_path / "public"
            root.mkdir(mode=0o755)
            FileWorktreeRecords(root)


def test_uuid_and_forged_handle_alone_are_not_trusted_session_provenance(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    c = h.context()
    w = h.service.prepare(c)
    request = h.service.execution_request(c, w)
    with pytest.raises(HandoffRejected, match="actual_adapter"):
        h.service.bind_runner(c, w, SimpleNamespace(request=request))
    handle = h.bind(c, w)
    with pytest.raises(HandoffRejected, match="UUID_or"):
        asyncio.run(h.service.accept_dev(c.attempt.session_id, h.report(c, h.base)))
    h.runner.handles[c.attempt.attempt_id] = SimpleNamespace(request=request)
    with pytest.raises(HandoffRejected):
        asyncio.run(h.service.accept_dev(handle, h.report(c, h.base)))


@pytest.mark.parametrize(
    "kind", ["candidate", "base", "session", "attempt", "pin", "acceptance", "round"]
)
def test_stale_or_substituted_DEV_handoff_rejected(tmp_path: Path, kind: str) -> None:
    h = Harness(tmp_path)
    c, w, handle, dev = h.completed_dev()
    report = dev.report
    if kind == "candidate":
        report = report.model_copy(update={"candidate_sha": h.base})
    else:
        changes: dict[str, dict[str, Any]] = {
            "base": {"base_sha": "f" * 40},
            "session": {"session_id": uuid4()},
            "attempt": {"attempt_id": uuid4()},
            "pin": {
                "policy_pin": report.context.policy_pin.model_copy(update={"policy_hash": "f" * 64})
            },
            "acceptance": {
                "acceptance_snapshot": report.context.acceptance_snapshot.model_copy(
                    update={"scope": "override"}
                )
            },
            "round": {"correction_round": 3},
        }
        report = report.model_copy(
            update={"context": report.context.model_copy(update=changes[kind])}
        )
    with pytest.raises(HandoffRejected):
        asyncio.run(h.service.accept_dev(handle, report))
    assert h.worktrees.inspect(w, clean=True) == dev.report.candidate_sha


@pytest.mark.parametrize("kind", ["unknown-record", "new-commit", "new-session", "forged-target"])
def test_review_targets_require_current_trusted_DEV_record(tmp_path: Path, kind: str) -> None:
    h = Harness(tmp_path)
    c, w, handle, dev = h.completed_dev()
    rev = h.review(dev)
    identity = dev.record_id
    if kind == "unknown-record":
        identity = uuid4()
    elif kind == "new-commit":
        (Path(w.path) / "later.txt").write_text("preserve new work")
        git(Path(w.path), "add", "later.txt")
        git(Path(w.path), "commit", "-m", "LLM-58 later fixture")
    elif kind == "new-session":
        newer = h.context()
        nw = h.service.prepare(newer)
        h.bind(newer, nw)
    else:
        target = rev.attempt.review_target
        assert target
        a = rev.attempt.model_copy(
            update={"review_target": target.model_copy(update={"head_sha": h.base})}
        )
        p = compile_packet(rev.policy, rev.manifest, rev.claim, a, rev.task, NOW)
        rev = PacketContext(rev.policy, rev.manifest, rev.claim, a, rev.task, p)
    with pytest.raises(HandoffRejected):
        h.service.prepare(rev, dev_record_id=identity)


def test_interruption_preserves_dirty_work_checkpoint_and_rejects_restart_continuation(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    c = h.context()
    w = h.service.prepare(c)
    handle = h.bind(c, w)
    (Path(w.path) / "partial.txt").write_text("keep partial work")
    h.authority.denied = True
    saved = h.service.preserve_interruption(
        c.attempt.attempt_id, evidence(), (evidence(),), "control disconnected"
    )
    assert not saved.grants_execution_authority
    assert h.worktrees.recover(c.attempt.attempt_id) == w
    assert (Path(w.path) / "partial.txt").read_text() == "keep partial work"
    with pytest.raises(HandoffRejected):
        h.worktrees.discard_unused(w)
    restarted = WorktreeHandoffs(h.worktrees, h.records, h.authority, h.runner, h.clock)
    with pytest.raises(HandoffRejected):
        asyncio.run(restarted.accept_dev(handle, h.report(c, h.base)))
    h.authority.denied = False
    with pytest.raises(HandoffRejected):
        restarted.bind_runner(c, w, handle)


def test_revocation_during_collection_and_deadline_loss_reject_outputs(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    c = h.context()
    w = h.service.prepare(c)
    handle = h.bind(c, w)
    h.runner.on_collect = lambda: setattr(h.authority, "denied", True)
    with pytest.raises(AuthorizationDenied):
        asyncio.run(h.service.accept_dev(handle, h.report(c, h.base)))
    h.authority.denied = False
    h.runner.on_collect = None
    h.clock.mono += 601
    with pytest.raises(HandoffRejected, match="cutoff"):
        asyncio.run(h.service.accept_dev(handle, h.report(c, h.base)))
    assert Path(w.path).exists()


def test_current_authority_can_refresh_without_renewing_packet_or_deadline(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    c, w, handle, dev = h.completed_dev()
    h.clock.wall += timedelta(seconds=31)
    h.clock.mono += 31
    req = h.service.execution_request(c, w)
    assert req.deadline == c.attempt.deadline and req.time_budget_seconds == 600
    assert dev.report.context.packet_hash == c.packet.digest
    with pytest.raises(HandoffRejected):
        h.worktrees.discard_unused(w)


@pytest.mark.parametrize(
    "path", ["../escape", "/absolute", "a/../b", ".git/config", ".", "a\\b", "a\nb"]
)
def test_evidence_paths_are_scoped(path: str) -> None:
    with pytest.raises(ValidationError):
        EvidenceReference(path=path, content_hash=None)


def test_control_record_keys_cannot_escape_private_storage(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    with pytest.raises(HandoffRejected, match="UUID_required"):
        h.records.read("worktrees", "../escape", WorktreeRecord)  # type: ignore[arg-type]
    with pytest.raises(HandoffRejected, match="UUID_required"):
        h.records.write("worktrees", "../escape", evidence())  # type: ignore[arg-type]


def test_structured_findings_and_incomplete_verdicts_do_not_pass() -> None:
    with pytest.raises(ValidationError):
        ReviewFinding(
            severity="P1",
            path="file.py",
            line=1,
            requirement="x",
            reproduction="x",
            evidence=(),
            required_correction="fix",
        )
    with pytest.raises(ValidationError):
        ValidationResult(command="make check", outcome="passed", exit_code=None, evidence=())


def review_report(context: PacketContext, dev: DEVRecord) -> REVHandoff:
    assert dev.report.candidate_sha
    return REVHandoff(
        context=HandoffContext.from_packet(context.packet),
        reviewed_head_sha=dev.report.candidate_sha,
        reviewed_base_sha=dev.report.context.base_sha,
        dev_record_id=dev.record_id,
        verdict="PASS",
        findings=(),
        validations=(validation(),),
        evidence=(evidence(),),
        blockers=(),
        limitations=(),
    )


@pytest.mark.parametrize(
    "kind", ["head", "base", "session", "dirty", "moved-head", "runner-blocked"]
)
def test_REV_output_and_read_only_source_binding(tmp_path: Path, kind: str) -> None:
    h = Harness(tmp_path)
    _, _, _, dev = h.completed_dev()
    context = h.review(dev)
    worktree = h.service.prepare(context, dev_record_id=dev.record_id)
    handle = h.bind(context, worktree)
    report = review_report(context, dev)
    if kind == "head":
        report = report.model_copy(update={"reviewed_head_sha": h.base})
    elif kind == "base":
        report = report.model_copy(update={"reviewed_base_sha": "f" * 40})
    elif kind == "session":
        report = report.model_copy(
            update={"context": report.context.model_copy(update={"session_id": uuid4()})}
        )
    elif kind == "dirty":
        (Path(worktree.path) / "unapproved.txt").write_text("preserve")
    elif kind == "moved-head":
        git(Path(worktree.path), "checkout", "--detach", h.base)
    else:
        h.runner.results[context.attempt.attempt_id] = h.runner.results[
            context.attempt.attempt_id
        ].model_copy(update={"outcome": Outcome.BLOCKED})
    with pytest.raises(HandoffRejected):
        asyncio.run(h.service.accept_rev(handle, report))
    assert Path(worktree.path).exists()


def test_incomplete_review_and_structured_changes_are_preserved_without_PASS(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    _, _, _, dev = h.completed_dev()
    context = h.review(dev)
    worktree = h.service.prepare(context, dev_record_id=dev.record_id)
    handle = h.bind(context, worktree)
    report = review_report(context, dev)
    finding = ReviewFinding(
        severity="P1",
        path="change.txt",
        line=1,
        requirement="exact target",
        reproduction="synthetic reproduction",
        evidence=(evidence(),),
        required_correction="bind target",
    )
    for changed in [
        report.model_copy(update={"findings": (finding,)}),
        report.model_copy(update={"blockers": ("missing CI",)}),
        report.model_copy(update={"verdict": "CHANGES_REQUIRED"}),
    ]:
        with pytest.raises(ValidationError):
            asyncio.run(h.service.accept_rev(handle, changed))
    incomplete = report.model_copy(
        update={"verdict": "INCOMPLETE", "blockers": ("CI evidence unavailable",)}
    )
    h.runner.output(handle, incomplete)
    record = asyncio.run(h.service.accept_rev(handle, incomplete))
    assert record.report.verdict == "INCOMPLETE" and not record.grants_merge_authority


def test_clean_restart_cannot_rebind_session_or_renew_time(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    context = h.context()
    worktree = h.service.prepare(context)
    handle = h.bind(context, worktree)
    restarted = WorktreeHandoffs(h.worktrees, h.records, h.authority, h.runner, h.clock)
    with pytest.raises(HandoffRejected, match="original_allowance_unknown"):
        restarted.bind_runner(context, worktree, handle)
    with pytest.raises(HandoffRejected):
        asyncio.run(restarted.accept_dev(handle, h.report(context, h.base)))
    assert h.worktrees.recover(context.attempt.attempt_id) == worktree


def test_candidate_changing_during_REV_collection_invalidates_the_verdict(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    _, dev_worktree, _, dev = h.completed_dev()
    context = h.review(dev)
    worktree = h.service.prepare(context, dev_record_id=dev.record_id)
    handle = h.bind(context, worktree)

    def change_candidate() -> None:
        path = Path(dev_worktree.path)
        (path / "later.txt").write_text("new candidate")
        git(path, "add", "later.txt")
        git(path, "commit", "-m", "LLM-58 fixture new candidate")

    h.runner.on_collect = change_candidate
    h.runner.output(handle, review_report(context, dev))
    with pytest.raises(HandoffRejected, match="candidate_changed"):
        asyncio.run(h.service.accept_rev(handle, review_report(context, dev)))


def test_cancelled_handoff_keeps_submission_checkpoint_and_dirty_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    h = Harness(tmp_path)
    context = h.context()
    worktree = h.service.prepare(context)
    handle = h.bind(context, worktree)
    checkpoint = Path(worktree.path) / "checkpoint.json"
    checkpoint.write_text('{"synthetic":true}')
    report = h.report(context, h.base).model_copy(
        update={
            "outcome": "checkpoint",
            "candidate_sha": None,
            "checkpoint": EvidenceReference(path="checkpoint.json", content_hash=None),
            "changed_files": (),
        }
    )

    async def cancel_during_collection() -> None:
        entered = asyncio.Event()
        release = asyncio.Event()

        async def stalled(unused_handle: Any) -> ExecutionResult:
            entered.set()
            await release.wait()
            return h.runner.results[context.attempt.attempt_id]

        monkeypatch.setattr(h.runner, "collect_result", stalled)
        task = asyncio.create_task(h.service.accept_dev(handle, report))
        await asyncio.wait_for(entered.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(cancel_during_collection())
    submissions = h.records.all("submissions", HandoffSubmission)
    assert len(submissions) == 1 and isinstance(submissions[0].report, DEVHandoff)
    assert submissions[0].report.checkpoint == report.checkpoint
    assert checkpoint.read_text() == '{"synthetic":true}' and not h.records.all("dev", DEVRecord)


def test_unused_empty_worktree_disposal_is_exact_and_preserves_history(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    c = h.context()
    w = h.service.prepare(c)
    h.worktrees.discard_unused(w)
    assert not Path(w.path).exists()
    assert h.records.read("worktrees", c.attempt.attempt_id, WorktreeRecord) == w
    with pytest.raises(HandoffRejected):
        h.service.prepare(c)


def test_autonomous_flat_batch_allowed_but_supervised_or_nested_routing_not_inferred(
    tmp_path: Path,
) -> None:
    good = tmp_path / "good"
    good.mkdir()
    batch_id = uuid4()
    h = Harness(
        good, mode="autonomous", target=f"batch/{batch_id}", nested=False, batch_id=batch_id
    )
    assert Path(h.service.prepare(h.context()).path).exists()
    bad = tmp_path / "bad"
    bad.mkdir()
    other = Harness(bad, mode="autonomous", nested=False)
    with pytest.raises(HandoffRejected, match="batch_target"):
        other.service.prepare(other.context())
    nested = tmp_path / "nested"
    nested.mkdir()
    n = Harness(nested, mode="autonomous", nested=True)
    with pytest.raises(PolicyRejected, match="unsupported_autonomous"):
        n.context()


def test_checkout_hooks_and_external_filters_cannot_execute(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    flag = tmp_path / "hook-ran"
    hook = h.repo / ".git" / "hooks" / "post-checkout"
    hook.write_text(f'#!/bin/sh\ntouch "{flag}"\n')
    hook.chmod(0o700)
    h.service.prepare(h.context())
    assert not flag.exists()
    git(h.repo, "config", "filter.unsafe.smudge", "touch unapproved")
    with pytest.raises(HandoffRejected, match="filters"):
        h.service.prepare(h.context())


@pytest.mark.parametrize("role", ["DEV", "REV"])
@pytest.mark.parametrize(
    "attack", ["missing", "no-handoff", "malformed", "digest-only", "substituted", "checkpoint"]
)
def test_actual_collected_output_must_authenticate_the_exact_report(
    tmp_path: Path, role: str, attack: str
) -> None:
    h = Harness(tmp_path)
    record_type: type[DEVRecord] | type[REVRecord]
    if role == "DEV":
        context = h.context()
        worktree = h.service.prepare(context)
        handle = h.bind(context, worktree)
        report: DEVHandoff | REVHandoff = h.report(context, h.base).model_copy(
            update={"changed_files": ()}
        )
        namespace, record_type = "dev", DEVRecord
    else:
        _, _, _, dev = h.completed_dev()
        context = h.review(dev)
        worktree = h.service.prepare(context, dev_record_id=dev.record_id)
        handle = h.bind(context, worktree)
        report = review_report(context, dev)
        namespace, record_type = "reviews", REVRecord
    h.runner.output(handle, report)
    result = h.runner.results[context.attempt.attempt_id]
    assert result.payload
    payload = result.payload
    if attack == "missing":
        replacement = None
    elif attack == "no-handoff":
        replacement = payload.model_copy(update={"handoff": None})
    elif attack == "malformed":
        replacement = payload.model_copy(update={"handoff": {"context": "invalid"}})
    elif attack == "digest-only":
        replacement = payload.model_copy(update={"handoff": {"digest": "f" * 64}})
    elif attack == "checkpoint":
        replacement = payload.model_copy(update={"status": "checkpoint"})
    else:
        actual = report.model_copy(update={"limitations": ("actual runner warning",)})
        if isinstance(actual, REVHandoff):
            actual = actual.model_copy(
                update={"verdict": "INCOMPLETE", "blockers": ("review unfinished",)}
            )
        replacement = payload.model_copy(update={"handoff": actual.model_dump(mode="json")})
    h.runner.results[context.attempt.attempt_id] = result.model_copy(
        update={"payload": replacement}
    )
    with pytest.raises(HandoffRejected, match="structured"):
        if isinstance(report, DEVHandoff):
            asyncio.run(h.service.accept_dev(handle, report))
        else:
            asyncio.run(h.service.accept_rev(handle, report))
    assert not h.records.all(namespace, record_type)
    submissions = h.records.all("submissions", HandoffSubmission)
    assert any(submission.report == report for submission in submissions)
    assert Path(worktree.path).exists()


def test_preparation_and_binding_consume_one_original_allowance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    h = Harness(tmp_path)
    context = h.context()
    create = h.worktrees.create

    def delayed_create(*args: Any, **kwargs: Any) -> WorktreeRecord:
        h.clock.mono += 20
        h.clock.wall += timedelta(seconds=20)
        return create(*args, **kwargs)

    monkeypatch.setattr(h.worktrees, "create", delayed_create)
    h.clock.wall += timedelta(seconds=10)
    h.clock.mono += 10
    worktree = h.service.prepare(context)
    h.clock.mono += 10
    h.clock.wall += timedelta(seconds=10)
    request = h.service.execution_request(context, worktree)
    assert request.time_budget_seconds == 560
    assert request.monotonic_deadline == 700
    assert request.deadline == context.attempt.deadline
    handle = h.runner.attach(request)
    h.clock.mono += 25
    h.clock.wall += timedelta(seconds=25)
    assert h.service.execution_request(context, worktree) is request
    receipt = h.service.bind_runner(context, worktree, handle)
    from orchestrator.application.scheduler import request_hash

    assert receipt.request_hash == request_hash(request)
    assert h.service._owned[id(handle)].hard_cutoff == 700
    h.clock.wall -= timedelta(seconds=60)  # UTC rollback cannot renew the monotonic allowance.
    h.clock.mono = 700
    with pytest.raises(HandoffRejected, match="allowance_exhausted"):
        h.service.execution_request(context, worktree)


@pytest.mark.parametrize(
    "stage",
    ["preparation", "request", "binding", "renewal", "renewal-budget", "strip-bound", "restart"],
)
def test_exhausted_or_reconstructed_attempt_cannot_dispatch_or_bind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    h = Harness(tmp_path)
    context = h.context()
    if stage == "preparation":
        create = h.worktrees.create

        def delayed(*args: Any, **kwargs: Any) -> WorktreeRecord:
            h.clock.mono += 601
            return create(*args, **kwargs)

        monkeypatch.setattr(h.worktrees, "create", delayed)
        with pytest.raises(HandoffRejected, match="allowance_exhausted"):
            h.service.prepare(context)
        assert h.worktrees.recover(context.attempt.attempt_id)
        return
    worktree = h.service.prepare(context)
    request = h.service.execution_request(context, worktree)
    handle = h.runner.attach(request)
    if stage == "renewal":
        handle.request = request.model_copy(update={"monotonic_deadline": 900})
    elif stage == "renewal-budget":
        handle.request = request.model_copy(update={"time_budget_seconds": 1800})
    elif stage == "strip-bound":
        handle.request = request.model_copy(update={"monotonic_deadline": None})
    elif stage == "restart":
        h.service = WorktreeHandoffs(h.worktrees, h.records, h.authority, h.runner, h.clock)
    else:
        h.clock.mono += 601
    with pytest.raises(HandoffRejected):
        if stage == "request":
            h.service.execution_request(context, worktree)
        else:
            h.service.bind_runner(context, worktree, handle)
    assert not h.records.all("sessions", SessionRecord)
