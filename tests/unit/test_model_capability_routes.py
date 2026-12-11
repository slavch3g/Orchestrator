"""LLM-52's sole approved nested PR route, without mutating live PR bases."""

import os
import subprocess

import pytest


@pytest.mark.parametrize(
    ("head", "base", "accepted"),
    [
        ("llm-52-model-capabilities", "llm-17-model-routing", True),
        *[
            ("llm-52-model-capabilities", base, False)
            for base in ("develop", "main", "batch/test", "llm-11-scheduler", "llm-15-integrations")
        ],
        ("llm-53-unapproved-alias", "llm-17-model-routing", False),
        ("standalone", "llm-17-model-routing", False),
    ],
)
def test_model_child_route(head: str, base: str, accepted: bool) -> None:
    result = subprocess.run(
        ["sh", ".github/scripts/validate-pr-route.sh"],
        env=dict(os.environ, PR_HEAD=head, PR_BASE=base),
        capture_output=True,
        check=False,
    )
    assert (result.returncode == 0) is accepted
