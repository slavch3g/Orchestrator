import os
import subprocess

import pytest

from tests.unit.test_model_routing import capability, router


@pytest.mark.parametrize(
    "missing",
    [
        "validated_version",
        "subscription_authentication",
        "model_selection",
        "reasoning_selection",
        "permission_profiles",
        "headless",
        "structured_events",
        "structured_results",
        "session_resume",
        "cancellation",
        "deadlines",
        "monotonic_timing",
        "quota_telemetry",
    ],
)
def test_each_required_runtime_capability_is_enforced(missing: str) -> None:
    service, _, _, resources, request = router()
    resources.changes = {"capability": capability().model_copy(update={missing: False})}
    decision = service.route(request)
    assert decision.constrained_candidate is None and decision.selected_profile is None
    assert all("current_runtime_capability_unsupported" in c.reasons for c in decision.candidates)
    assert not decision.live_dispatch_enabled


@pytest.mark.parametrize("version", [None, ""])
def test_unknown_version_cannot_claim_a_complete_validated_runtime(version: str | None) -> None:
    service, _, _, resources, request = router()
    resources.changes = {"capability": capability().model_copy(update={"version": version})}
    decision = service.route(request)
    assert decision.constrained_candidate is None
    assert all("current_runtime_capability_unsupported" in c.reasons for c in decision.candidates)


LANES = {
    "llm-11-scheduler": (
        "llm-43-job-queue",
        "llm-44-leases",
        "llm-45-authorization",
        "llm-46-quota-policy",
        "llm-47-credit-ledger",
        "llm-48-provider-capability",
        "llm-49-scheduler-integration",
    ),
    "llm-13-orchestration": (
        "llm-56-policy-packets",
        "llm-58-worktrees",
        "llm-61-correction-lifecycle",
    ),
    "llm-15-integrations": (
        "llm-54-linear-intake",
        "llm-55-linear-sync",
        "llm-57-github-operations",
        "llm-59-hosted-control-plane",
    ),
    "llm-17-model-routing": ("llm-52-model-capabilities", "llm-53-quota-routing"),
}


@pytest.mark.parametrize(
    "parent,child", [(parent, child) for parent, children in LANES.items() for child in children]
)
def test_reconciled_lanes_preserve_exact_child_targets(parent: str, child: str) -> None:
    for base in (*LANES, "develop", "main", "batch/example"):
        result = subprocess.run(
            ["bash", ".github/scripts/validate-pr-route.sh"],
            env=dict(os.environ, PR_HEAD=child, PR_BASE=base),
            capture_output=True,
            timeout=5,
        )
        assert (result.returncode == 0) is (base == parent), (child, base)


@pytest.mark.parametrize("head", ["llm-13-orchestration", "llm-17-model-routing"])
def test_supervised_parent_routes_exclusively_to_develop(head: str) -> None:
    for base in (*LANES, "develop", "main", "batch/example"):
        result = subprocess.run(
            ["bash", ".github/scripts/validate-pr-route.sh"],
            env=dict(os.environ, PR_HEAD=head, PR_BASE=base),
            capture_output=True,
            timeout=5,
        )
        assert (result.returncode == 0) is (base == "develop"), (head, base)


@pytest.mark.parametrize("head", ["standalone", "llm-61-lifecycle", "llm-64-integration"])
def test_unapproved_left_routes_remain_denied(head: str) -> None:
    result = subprocess.run(
        ["bash", ".github/scripts/validate-pr-route.sh"],
        env=dict(os.environ, PR_HEAD=head, PR_BASE="llm-13-orchestration"),
        capture_output=True,
        timeout=5,
    )
    assert result.returncode != 0
