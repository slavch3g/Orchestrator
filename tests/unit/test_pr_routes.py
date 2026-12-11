import json
import os
import re
import subprocess
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    ("head", "base", "allowed"),
    [
        ("llm-54-linear-intake", "llm-15-integrations", True),
        ("llm-54-linear-intake", "develop", False),
        ("llm-54-linear-intake", "main", False),
        ("llm-54-linear-intake", "batch/example", False),
        ("llm-54-linear-intake", "llm-11-scheduler", False),
        ("llm-55-unapproved", "llm-15-integrations", False),
        ("llm-55-linear-sync", "llm-15-integrations", True),
        ("llm-55-linear-sync", "develop", False),
        ("llm-55-linear-sync", "main", False),
        ("llm-55-linear-sync", "batch/example", False),
        ("llm-55-linear-sync", "llm-11-scheduler", False),
        ("llm-57-unapproved", "llm-15-integrations", False),
        ("llm-57-github-operations", "llm-15-integrations", True),
        ("llm-57-github-operations", "develop", False),
        ("llm-57-github-operations", "main", False),
        ("llm-57-github-operations", "batch/example", False),
        ("llm-57-github-operations", "llm-11-scheduler", False),
        ("llm-59-hosted-control-plane", "llm-15-integrations", True),
        ("llm-59-hosted-control-plane", "develop", False),
        ("llm-59-hosted-control-plane", "main", False),
        ("llm-59-hosted-control-plane", "llm-11-scheduler", False),
        ("llm-59-hosted-control-plane", "batch/example", False),
        ("llm-59-unapproved", "llm-15-integrations", False),
        ("standalone", "llm-15-integrations", False),
        ("llm-15-integrations", "develop", True),
        ("standalone", "develop", True),
        ("batch/example", "develop", True),
        ("parent", "batch/example", True),
        ("develop", "main", True),
        ("standalone", "main", False),
        ("standalone", "unexpected", False),
    ],
)
def test_pr_routes(head: str, base: str, allowed: bool) -> None:
    script = Path(__file__).parents[2] / ".github/scripts/validate-pr-route.sh"
    result = subprocess.run(
        ["bash", str(script)],
        env={**os.environ, "PR_HEAD": head, "PR_BASE": base},
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert (result.returncode == 0) == allowed


def test_ci_runs_for_every_pr_target_and_base_edit() -> None:
    workflow = (Path(__file__).parents[2] / ".github/workflows/ci.yml").read_text()
    events = workflow.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
    match = re.search(r"(?m)^  pull_request:\n    types: (\[[^\n]+\])$", events)
    assert match
    assert set(json.loads(match[1])) == {"opened", "synchronize", "reopened", "edited"}
    assert "branches:" not in events.split("  pull_request:\n", 1)[1]
    assert "bash .github/scripts/validate-pr-route.sh" in workflow
    assert "contents: read" in workflow
