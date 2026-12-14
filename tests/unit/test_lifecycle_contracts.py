from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import ValidationError

from orchestrator.domain.lifecycle import Lifecycle, correction
from tests.unit.test_worktree_handoffs import Harness


@pytest.mark.parametrize("round_number", [0, 1, 2, 3])
def test_failure_uses_one_bounded_counter_and_invalidates_evidence(
    tmp_path: Path, round_number: int
) -> None:
    h = Harness(tmp_path)
    _, _, _, dev = h.completed_dev()
    value = Lifecycle(
        lifecycle_id=uuid4(),
        version=1,
        phase="CORRECTION",
        corrections=round_number,
        session=dev.session,
        used_attempts=(dev.session.lease_identity.attempt_id,),
        reason="fixture",
    )
    failed = correction(value, "CI_or_DEV_or_REV_failure", approved_limit=3)
    assert failed.corrections == min(round_number + 1, 3)
    assert failed.phase == ("FAILED" if round_number == 3 else "CORRECTION")
    assert failed.ci is None and failed.rev_record_id is None
    with pytest.raises(ValidationError):
        Lifecycle.model_validate(value.model_copy(update={"corrections": 4}).model_dump())


def test_DEV_session_cannot_fabricate_validated_review(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    _, _, _, dev = h.completed_dev()
    with pytest.raises(ValidationError):
        Lifecycle(
            lifecycle_id=uuid4(),
            version=1,
            phase="VALIDATED",
            corrections=0,
            session=dev.session,
            used_attempts=(dev.session.lease_identity.attempt_id,),
            reason="fabricated PASS",
        )
