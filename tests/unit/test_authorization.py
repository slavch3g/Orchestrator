from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError

from orchestrator.application.authorization import evaluate_authorization
from orchestrator.domain.authorization import (
    ApprovedManifest,
    AuthorizationDenied,
    ExceptionalApproval,
)
from orchestrator.domain.jobs import AttemptRecord, JobRecord
from orchestrator.policies import load_policy
from tests.integration.test_job_queue import spec

NOW = datetime(2026, 12, 10, 12, tzinfo=UTC)


def manifest(now: datetime = NOW, **changes: Any) -> ApprovedManifest:
    values: dict[str, Any] = dict(
        batch_id=uuid4(),
        revision=1,
        base_sha="c" * 40,
        policy_revision=load_policy().manifest_reference,
        routing_configuration_hash="a" * 64,
        not_before=now - timedelta(minutes=1),
        expires_at=now + timedelta(minutes=30),
        approval_id=uuid4(),
        approved_by="Georgi",
        approved_at=now - timedelta(seconds=10),
        tasks=[
            dict(
                issue_id="LLM-45",
                role="DEV",
                scope="Authorization gates only",
                scope_hash="b" * 64,
                models=[
                    dict(
                        model="gpt-6.1-sol",
                        efforts=["low", "medium", "high", "xhigh", "max", "ultra"],
                    )
                ],
                deadline=now + timedelta(minutes=20),
                max_attempts=2,
                time_budget_seconds=600,
            )
        ],
    )
    values.update(changes)
    return ApprovedManifest(**values)


def records(
    m: ApprovedManifest, now: datetime = NOW, **changes: Any
) -> tuple[JobRecord, AttemptRecord]:
    s = spec(
        batch_id=m.batch_id,
        manifest_revision=m.revision,
        manifest_hash=m.digest,
        issue_id="LLM-45",
        model="gpt-6.1-sol",
        available_at=now - timedelta(seconds=1),
        expires_at=now + timedelta(minutes=10),
        time_budget_seconds=600,
        max_attempts=2,
        policy_revision=m.policy_revision,
        **changes,
    )
    j = JobRecord(**s.model_dump(), job_id=uuid4(), state="leased", created_at=now)
    a = AttemptRecord(
        attempt_id=uuid4(),
        job_id=j.job_id,
        attempt_number=1,
        worker_id="worker",
        state="leased",
        role=j.role,
        provider=j.provider,
        model=j.model,
        reasoning=j.reasoning,
        claimed_at=now,
        deadline=j.expires_at,
        lease_id=uuid4(),
        fencing_token=1,
        state_version=1,
        heartbeat_at=now,
        lease_expires_at=now + timedelta(seconds=30),
    )
    return j, a


def exception(
    m: ApprovedManifest, j: JobRecord, a: AttemptRecord, now: datetime = NOW, **changes: Any
) -> ExceptionalApproval:
    v: dict[str, Any] = dict(
        approval_id=uuid4(),
        approved_by="Georgi",
        approved_at=now,
        batch_id=m.batch_id,
        manifest_revision=m.revision,
        manifest_hash=m.digest,
        attempt_id=a.attempt_id,
        attempt_number=a.attempt_number,
        issue_id=j.issue_id,
        role=j.role,
        scope_hash=j.scope_hash,
        model=j.model,
        reasoning=j.reasoning,
        not_before=now - timedelta(seconds=1),
        expires_at=j.expires_at,
        deadline=a.deadline,
        time_budget_seconds=j.time_budget_seconds,
    )
    v.update(changes)
    return ExceptionalApproval(**v)


def test_extra_high_needs_no_separate_model_approval() -> None:
    m = manifest()
    j, a = records(m)
    result = evaluate_authorization(m, j, a, NOW)
    assert result.exceptional_approval_id is None
    assert result.valid_until == a.lease_expires_at


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("issue_id", "LLM-450"),
        ("role", "SUP"),
        ("scope_hash", "e" * 64),
        ("model", "unknown-model"),
        ("reasoning", "unknown-tier"),
        ("manifest_revision", 2),
        ("manifest_hash", "d" * 64),
        ("batch_id", uuid4()),
        ("base_sha", "e" * 40),
        ("policy_revision", "future"),
        ("project_id", "other-project"),
        ("repository", "other/repository"),
        ("max_attempts", 3),
        ("time_budget_seconds", 601),
        ("available_at", NOW - timedelta(minutes=2)),
        ("expires_at", NOW + timedelta(minutes=21)),
    ],
)
def test_scope_and_runtime_changes_denied(field: str, value: object) -> None:
    m = manifest()
    j, a = records(m)
    j = j.model_copy(update={field: value})
    a = a.model_copy(update={field: value}) if field in {"role", "model", "reasoning"} else a
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(m, j, a, NOW)


@pytest.mark.parametrize("effort", ["max", "ultra"])
def test_exceptional_effort_requires_exact_approval_on_each_attempt(effort: str) -> None:
    m = manifest()
    j, a = records(m, reasoning=effort)
    with pytest.raises(AuthorizationDenied, match="exceptional_approval_required"):
        evaluate_authorization(m, j, a, NOW)
    e = exception(m, j, a)
    assert evaluate_authorization(m, j, a, NOW, e).exceptional_approval_id == e.approval_id
    retry = a.model_copy(update={"attempt_id": uuid4(), "attempt_number": 2})
    with pytest.raises(AuthorizationDenied, match="exceptional_binding"):
        evaluate_authorization(m, j, retry, NOW, e)
    assert evaluate_authorization(m, j, retry, NOW, exception(m, j, retry))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("attempt_id", uuid4()),
        ("attempt_number", 2),
        ("issue_id", "LLM-999"),
        ("role", "REV"),
        ("scope_hash", "f" * 64),
        ("reasoning", "ultra"),
        ("manifest_revision", 2),
        ("manifest_hash", "f" * 64),
        ("batch_id", uuid4()),
        ("approved_by", "SUP"),
        ("model", "unclassified"),
        ("approved_at", NOW + timedelta(seconds=1)),
        ("approved_at", NOW - timedelta(seconds=20)),
        ("deadline", NOW + timedelta(seconds=10)),
        ("time_budget_seconds", 1),
        ("expires_at", NOW),
        ("not_before", NOW + timedelta(seconds=1)),
    ],
)
def test_generic_previous_or_unbounded_exceptional_approval_rejected(
    field: str, value: object
) -> None:
    m = manifest()
    j, a = records(m, reasoning="max")
    e = exception(m, j, a)
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(m, j, a, NOW, e.model_copy(update={field: value}))


@pytest.mark.parametrize("now", [NOW - timedelta(minutes=2), NOW + timedelta(minutes=30)])
def test_batch_execution_window_boundaries(now: datetime) -> None:
    m = manifest()
    j, a = records(m)
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(m, j, a, now)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("attempt_number", 3),
        ("deadline", NOW),
        ("lease_expires_at", NOW),
        ("state", "reconciling"),
        ("job_id", uuid4()),
        ("model", "other"),
    ],
)
def test_attempt_deadline_retry_and_binding(field: str, value: object) -> None:
    m = manifest()
    j, a = records(m)
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(m, j, a.model_copy(update={field: value}), NOW)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("approved_by", "SUP"),
        ("revision", True),
        ("revision", 0),
        ("tasks", []),
        ("project_id", "other"),
        ("repository", "other"),
        ("expires_at", NOW),
    ],
)
def test_invalid_manifest_is_revalidated_at_runtime(field: str, value: object) -> None:
    m = manifest()
    j, a = records(m)
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(m.model_copy(update={field: value}), j, a, NOW)


def test_unknown_model_tier_cannot_be_classified_by_manifest() -> None:
    m = manifest().model_dump()
    m["tasks"][0]["models"][0]["model"] = "unknown-max-model"
    with pytest.raises(ValidationError):
        ApprovedManifest.model_validate(m)


def test_duplicate_tasks_or_models_rejected() -> None:
    m = manifest()
    data = m.model_dump()
    data["tasks"] = [data["tasks"][0]] * 2
    with pytest.raises(ValidationError):
        ApprovedManifest.model_validate(data)
    data = m.model_dump()
    data["tasks"][0]["models"] *= 2
    with pytest.raises(ValidationError):
        ApprovedManifest.model_validate(data)


def test_naive_clock_and_constructed_payload_rejected() -> None:
    m = manifest()
    j, a = records(m)
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(m, j, a, NOW.replace(tzinfo=None))
    invalid: dict[str, Any] = {"revision": 1}
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(ApprovedManifest.model_construct(**invalid), j, a, NOW)
