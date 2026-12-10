import os
import subprocess
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    ("head", "base", "allowed"),
    [
        ("llm-43-job-queue", "llm-11-scheduler", True),
        ("llm-43-job-queue", "develop", False),
        ("llm-43-job-queue", "batch/example", False),
        ("llm-44-unapproved", "llm-11-scheduler", False),
        ("llm-11-scheduler", "develop", True),
        ("standalone", "develop", True),
        ("batch/example", "develop", True),
        ("parent", "batch/example", True),
        ("standalone", "unexpected-target", False),
        ("develop", "main", True),
        ("llm-43-job-queue", "main", False),
        ("standalone", "main", False),
    ],
)
def test_ci_rejects_mismatched_nested_targets(head: str, base: str, allowed: bool) -> None:
    script = Path(__file__).parents[2] / ".github/scripts/validate-pr-route.sh"
    result = subprocess.run(
        ["bash", str(script)],
        env={**os.environ, "PR_HEAD": head, "PR_BASE": base},
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert (result.returncode == 0) == allowed
