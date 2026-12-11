import os
import subprocess

import pytest


@pytest.mark.parametrize(
    "head,base,accepted",
    [
        ("llm-53-quota-routing", "llm-17-model-routing", True),
        *[
            ("llm-53-quota-routing", base, False)
            for base in ("develop", "main", "batch/test", "llm-15-integrations", "llm-11-scheduler")
        ],
        ("unapproved", "llm-17-model-routing", False),
    ],
)
def test_model_routing_child_route(head: str, base: str, accepted: bool) -> None:
    result = subprocess.run(
        ["bash", ".github/scripts/validate-pr-route.sh"],
        env=dict(os.environ, PR_HEAD=head, PR_BASE=base),
        capture_output=True,
        check=False,
    )
    assert (result.returncode == 0) is accepted
