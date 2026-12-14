import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest


def configured_pr_activity_types() -> set[str]:
    workflow = (Path(__file__).parents[2] / ".github/workflows/ci.yml").read_text()
    events = workflow.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
    # The committed types value uses JSON flow syntax (a YAML subset), allowing
    # this focused trigger regression to use the standard library only.
    match = re.search(r"(?m)^  pull_request:\n    types: (\[[^\n]+\])$", events)
    assert match, "pull_request must declare explicit activity types"
    activity_types = json.loads(match[1])
    assert isinstance(activity_types, list) and all(
        isinstance(item, str) for item in activity_types
    )
    return set(activity_types)


def test_ci_preserves_default_pr_activities_and_includes_base_edits() -> None:
    assert configured_pr_activity_types() == {"opened", "synchronize", "reopened", "edited"}


def validate_route(head: str, base: str) -> subprocess.CompletedProcess[str]:
    script = Path(__file__).parents[2] / ".github/scripts/validate-pr-route.sh"
    return subprocess.run(
        ["bash", str(script)],
        env={**os.environ, "PR_HEAD": head, "PR_BASE": base},
        capture_output=True,
        text=True,
        timeout=5,
    )


@pytest.mark.parametrize(
    ("head", "base", "allowed"),
    [
        ("llm-43-job-queue", "llm-11-scheduler", True),
        ("llm-43-job-queue", "develop", False),
        ("llm-43-job-queue", "batch/example", False),
        ("llm-44-unapproved", "llm-11-scheduler", False),
        ("llm-44-leases", "llm-11-scheduler", True),
        ("llm-44-leases", "develop", False),
        ("llm-44-leases", "batch/example", False),
        ("llm-44-leases", "main", False),
        ("llm-45-authorization", "llm-11-scheduler", True),
        ("llm-45-authorization", "develop", False),
        ("llm-45-authorization", "batch/example", False),
        ("llm-45-authorization", "main", False),
        ("llm-46-quota-policy", "llm-11-scheduler", True),
        ("llm-46-quota-policy", "develop", False),
        ("llm-46-quota-policy", "batch/example", False),
        ("llm-46-quota-policy", "main", False),
        ("llm-47-credit-ledger", "llm-11-scheduler", True),
        ("llm-47-credit-ledger", "develop", False),
        ("llm-47-credit-ledger", "batch/example", False),
        ("llm-47-credit-ledger", "main", False),
        ("llm-48-unapproved", "llm-11-scheduler", False),
        ("llm-49-scheduler-integration", "llm-11-scheduler", True),
        ("llm-49-scheduler-integration", "develop", False),
        ("llm-49-scheduler-integration", "main", False),
        ("llm-49-scheduler-integration", "batch/example", False),
        ("llm-50-unapproved", "llm-11-scheduler", False),
        ("llm-48-provider-capability", "llm-11-scheduler", True),
        ("llm-48-provider-capability", "develop", False),
        ("llm-48-provider-capability", "main", False),
        ("llm-48-provider-capability", "batch/example", False),
        ("llm-11-scheduler", "develop", True),
        ("llm-13-orchestration", "develop", True),
        ("llm-13-orchestration", "batch/example", False),
        ("llm-13-orchestration", "main", False),
        ("llm-56-policy-packets", "llm-13-orchestration", True),
        ("llm-56-policy-packets", "develop", False),
        ("llm-56-policy-packets", "main", False),
        ("llm-56-policy-packets", "batch/example", False),
        ("llm-56-policy-packets", "llm-11-scheduler", False),
        ("llm-58-worktrees", "llm-13-orchestration", True),
        ("llm-58-worktrees", "develop", False),
        ("llm-58-worktrees", "main", False),
        ("llm-58-worktrees", "batch/example", False),
        ("llm-58-worktrees", "llm-11-scheduler", False),
        ("llm-61-lifecycle", "llm-13-orchestration", False),
        ("llm-61-correction-lifecycle", "llm-13-orchestration", True),
        ("llm-61-correction-lifecycle", "develop", False),
        ("llm-61-correction-lifecycle", "main", False),
        ("llm-61-correction-lifecycle", "batch/example", False),
        ("llm-64-integration-cleanup", "llm-13-orchestration", True),
        ("llm-64-integration-cleanup", "develop", False),
        ("llm-64-integration-cleanup", "main", False),
        ("llm-64-integration-cleanup", "batch/example", False),
        ("llm-13-integration-correction-a", "llm-13-orchestration", True),
        ("llm-13-integration-correction-a", "develop", False),
        ("llm-13-integration-correction-a", "main", False),
        ("llm-13-integration-correction-a", "batch/example", False),
        ("llm-13-integration-correction-b", "llm-13-orchestration", True),
        ("llm-13-ancestry-reconciliation", "llm-13-orchestration", True),
        ("llm-13-ancestry-reconciliation", "develop", False),
        ("llm-13-ancestry-reconciliation", "main", False),
        ("llm-13-ancestry-reconciliation", "batch/example", False),
        ("llm-13-ancestry-reconciliation", "llm-11-scheduler", False),
        ("llm-13-ancestry-reconciliation", "llm-15-integrations", False),
        ("llm-13-ancestry-reconciliation", "llm-17-model-routing", False),
        ("llm-13-ancestry-reconciliation", "unexpected-target", False),
        ("llm-13-ancestry-reconciliation-extra", "llm-13-orchestration", False),
        ("extra-llm-13-ancestry-reconciliation", "llm-13-orchestration", False),
        ("LLM-13-ancestry-reconciliation", "llm-13-orchestration", False),
        ("llm-13-ancestry-reconcile", "llm-13-orchestration", False),
        ("refs/heads/llm-13-ancestry-reconciliation", "llm-13-orchestration", False),
        ("llm-64-integration", "llm-13-orchestration", False),
        ("standalone", "llm-13-orchestration", False),
        ("llm-43-job-queue", "llm-13-orchestration", False),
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
    result = validate_route(head, base)
    assert (result.returncode == 0) == allowed


@pytest.mark.parametrize(
    ("base", "allowed"),
    [
        ("llm-11-scheduler", True),
        ("develop", False),
        ("batch/example", False),
        ("unexpected-target", False),
    ],
)
def test_edited_event_checks_current_route_even_with_identical_shas(
    base: str, allowed: bool
) -> None:
    event: dict[str, Any] = {
        "action": "edited",
        "pull_request": {
            "head": {"ref": "llm-43-job-queue", "sha": "a" * 40},
            "base": {"ref": base, "sha": "a" * 40},
        },
    }
    assert event["action"] in configured_pr_activity_types()
    # Model the workflow's github.head_ref/base_ref bindings using synthetic
    # payloads; the active PR's base is never changed for this regression.
    head = event["pull_request"]["head"]
    target = event["pull_request"]["base"]
    assert head["sha"] == target["sha"]
    result = validate_route(head["ref"], target["ref"])
    assert (result.returncode == 0) == allowed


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


@pytest.mark.parametrize(
    "base", ["main", "batch/example", "llm-11-scheduler", "llm-15-integrations"]
)
def test_final_llm15_parent_has_only_develop_as_upstream(base: str) -> None:
    assert validate_route("llm-15-integrations", base).returncode != 0


@pytest.mark.parametrize(
    ("head", "base", "allowed"),
    [
        ("llm-63-sup-manifest-planning", "llm-30-supervisor", True),
        ("llm-63-sup-manifest-planning", "develop", False),
        ("llm-63-sup-manifest-planning", "main", False),
        ("llm-63-sup-manifest-planning", "batch/example", False),
        ("llm-63-sup-manifest-planning", "llm-13-orchestration", False),
        ("llm-63-sup-manifest-planning-extra", "llm-30-supervisor", False),
        ("llm-66-batch-lifecycle", "llm-30-supervisor", True),
        ("llm-66-batch-lifecycle", "develop", False),
        ("llm-66-batch-lifecycle", "main", False),
        ("llm-66-batch-lifecycle", "batch/example", False),
        ("llm-68-monitoring", "llm-30-supervisor", True),
        ("llm-68-monitoring", "develop", False),
        ("llm-68-monitoring", "main", False),
        ("llm-68-monitoring", "batch/example", False),
        ("llm-68-monitoring", "llm-13-orchestration", False),
        ("llm-68-monitoring-extra", "llm-30-supervisor", False),
        ("refs/heads/llm-68-monitoring", "llm-30-supervisor", False),
        ("llm-95-batch-pr-intent", "llm-30-supervisor", True),
        ("llm-95-batch-pr-intent", "develop", False),
        ("llm-95-batch-pr-intent", "main", False),
        ("llm-95-batch-pr-intent", "batch/qa", False),
        ("llm-95-batch-pr-intent", "llm-11-scheduler", False),
        ("llm-95-batch-pr-intent", "llm-13-orchestration", False),
        ("llm-95-batch-pr-intent", "llm-15-integrations", False),
        ("llm-95-batch-pr-intent", "llm-17-model-routing", False),
        ("llm-95-batch-pr-intent", "llm-66-batch-lifecycle", False),
        ("llm-95-batch-pr-intent", "llm-30-supervisor-extra", False),
        ("llm-95-batch-pr-intent", "refs/heads/llm-30-supervisor", False),
        ("llm-95-batch-pr-intent-extra", "llm-30-supervisor", False),
        ("LLM-95-batch-pr-intent", "llm-30-supervisor", False),
        ("refs/heads/llm-95-batch-pr-intent", "llm-30-supervisor", False),
        ("extra-llm-95-batch-pr-intent", "llm-30-supervisor", False),
        ("standalone", "llm-30-supervisor", False),
        ("llm-30-supervisor", "develop", True),
        ("llm-30-supervisor", "main", False),
        ("llm-30-supervisor", "batch/example", False),
        ("llm-30-supervisor", "llm-13-orchestration", False),
    ],
)
def test_llm63_exact_child_parent_routes(head: str, base: str, allowed: bool) -> None:
    assert (validate_route(head, base).returncode == 0) == allowed


@pytest.mark.parametrize(
    ("head", "base", "allowed"),
    [
        ("llm-88-dispatch-guard", "llm-66-batch-lifecycle", True),
        ("llm-88-dispatch-guard-extra", "llm-66-batch-lifecycle", False),
        ("LLM-88-dispatch-guard", "llm-66-batch-lifecycle", False),
        ("refs/heads/llm-88-dispatch-guard", "llm-66-batch-lifecycle", False),
        ("standalone", "llm-66-batch-lifecycle", False),
        ("llm-89-linear-sync", "llm-66-batch-lifecycle", False),
        ("llm-88-dispatch-guard", "llm-30-supervisor", False),
        ("llm-88-dispatch-guard", "develop", False),
        ("llm-88-dispatch-guard", "main", False),
        ("llm-88-dispatch-guard", "batch/example", False),
        ("llm-88-dispatch-guard", "llm-66-batch-lifecycle-extra", False),
        ("llm-66-batch-lifecycle", "llm-30-supervisor", True),
    ],
)
def test_llm88_exact_child_route(head: str, base: str, allowed: bool) -> None:
    assert (validate_route(head, base).returncode == 0) == allowed


@pytest.mark.parametrize(
    ("head", "base", "allowed"),
    [
        ("llm-89-verified-execution-logs", "llm-66-batch-lifecycle", True),
        ("llm-89-verified-execution-logs-extra", "llm-66-batch-lifecycle", False),
        ("refs/heads/llm-89-verified-execution-logs", "llm-66-batch-lifecycle", False),
        ("llm-89-verified-execution-logs", "llm-30-supervisor", False),
        ("llm-89-verified-execution-logs", "develop", False),
        ("llm-89-verified-execution-logs", "main", False),
        ("llm-89-verified-execution-logs", "batch/example", False),
        ("llm-89-verified-execution-logs", "llm-66-batch-lifecycle-extra", False),
    ],
)
def test_llm89_exact_child_route(head: str, base: str, allowed: bool) -> None:
    assert (validate_route(head, base).returncode == 0) == allowed
