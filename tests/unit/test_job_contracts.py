from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError

from orchestrator.domain.jobs import JobSpec


@pytest.mark.parametrize(
    "change",
    [
        {"max_attempts": 0},
        {"max_attempts": 5},
        {"repository": "other/project"},
        {"project_id": str(uuid4())},
        {"time_budget_seconds": 1801},
        {"time_budget_seconds": 0},
        {"time_budget_seconds": float("nan")},
        {"manifest_revision": 0},
        {"manifest_hash": "unknown"},
        {"scope_hash": "missing"},
        {"expires_at": datetime.now(UTC) - timedelta(days=1)},
        {"available_at": datetime(2026, 1, 1)},
        {"provider": "paid-api"},
    ],
)
def test_invalid_scope_window_and_budget_rejected(change: dict[str, Any]) -> None:
    now = datetime.now(UTC)
    values: dict[str, Any] = dict(
        idempotency_key="synthetic",
        issue_id="LLM-43",
        batch_id=uuid4(),
        manifest_revision=1,
        manifest_hash="a" * 64,
        scope_hash="b" * 64,
        policy_revision="2",
        base_sha="c" * 40,
        role="DEV",
        model="synthetic",
        reasoning="xhigh",
        available_at=now,
        expires_at=now + timedelta(hours=1),
        time_budget_seconds=1800,
    )
    values.update(change)
    with pytest.raises(ValidationError):
        JobSpec(**values)
