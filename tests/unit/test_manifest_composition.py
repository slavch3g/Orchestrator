"""One approved snapshot must satisfy authority, packet, router and evidence gates."""

import hashlib
import json
from datetime import timedelta

import pytest

from orchestrator.application.authorization import evaluate_authorization
from orchestrator.application.model_routing import BoundedModelRouter, RoutingDenied
from orchestrator.application.policy_packets import compile_packet, pin_batch, verify_packet
from orchestrator.domain.authorization import ApprovedManifest, AuthorizationDenied
from orchestrator.domain.jobs import JobClaim
from orchestrator.domain.model_routing import RoutingRequest
from orchestrator.domain.policy import (
    EngineeringPolicy,
    PacketAttempt,
    PolicyRejected,
    TaskSnapshot,
)
from tests.unit import test_model_routing as routing_fixtures
from tests.unit.test_authorization import NOW, records
from tests.unit.test_model_routing import Authority, Configuration, Resources, configured, request
from tests.unit.test_policy_packets import prepared


def composed(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[
    EngineeringPolicy,
    ApprovedManifest,
    JobClaim,
    PacketAttempt,
    TaskSnapshot,
    BoundedModelRouter,
    Authority,
    RoutingRequest,
]:
    monkeypatch.setattr(routing_fixtures, "NOW", NOW)
    policy, manifest, _, attempt, task = prepared()
    config = configured()
    facts = config.tasks[0]
    intake = facts.task.model_copy(
        update={
            "identity": facts.task.identity.model_copy(update={"identifier": task.issue_id}),
            "content_sha256": task.digest,
        }
    )
    config = config.model_copy(update={"tasks": (facts.model_copy(update={"task": intake}),)})
    manifest = manifest.model_copy(update={"routing_configuration_hash": config.digest})
    job, owned = records(manifest, scope_hash=task.digest)
    claim = JobClaim(job=job, attempt=owned)
    attempt = attempt.model_copy(
        update={"attempt_id": owned.attempt_id, "policy_pin": pin_batch(manifest, policy)}
    )
    authority = Authority(manifest)
    # Both pure fixtures share one explicit trusted time source.
    service = BoundedModelRouter(authority, Configuration(config), Resources())
    req = request(manifest, config).model_copy(
        update={
            "attempt_id": owned.attempt_id,
            "scope_hash": task.digest,
            "deadline": NOW + timedelta(minutes=10),
        }
    )
    return policy, manifest, claim, attempt, task, service, authority, req


def test_one_canonical_manifest_satisfies_all_consumers(monkeypatch: pytest.MonkeyPatch) -> None:
    policy, manifest, claim, attempt, task, router, _, req = composed(monkeypatch)
    packet = compile_packet(policy, manifest, claim, attempt, task, NOW)
    decision = router.route(req)
    assert decision.constrained_candidate is not None
    assert decision.policy_pin == packet.attempt.policy_pin
    assert (
        evaluate_authorization(manifest, claim.job, claim.attempt, NOW).manifest_hash
        == manifest.digest
    )
    assert verify_packet(packet, policy, manifest, claim, attempt, task, NOW) == packet
    assert not decision.live_dispatch_enabled


@pytest.mark.parametrize(
    "field,value",
    [
        ("routing_configuration_hash", None),
        ("routing_configuration_hash", "b" * 64),
        ("policy_revision", "playbook-5@" + "c" * 64),
    ],
)
def test_substituted_missing_and_incompatible_pins_fail_across_components(
    field: str, value: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy, manifest, claim, attempt, task, router, authority, req = composed(monkeypatch)
    changed = manifest.model_copy(update={field: value})
    authority.manifest = changed
    with pytest.raises(RoutingDenied):
        router.route(req.model_copy(update={"manifest_hash": changed.digest}))
    with pytest.raises(PolicyRejected):
        compile_packet(policy, changed, claim, attempt, task, NOW)
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(changed, claim.job, claim.attempt, NOW)


def test_legacy_hash_survives_inspection_but_cannot_be_authorized_or_pinned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    policy, manifest, claim, _, _, _, _, _ = composed(monkeypatch)
    historical = manifest.model_dump(
        mode="json",
        exclude={"routing_configuration_hash", "planning_hash", "total_time_budget_seconds"},
    )
    canonical = json.dumps(historical, sort_keys=True, separators=(",", ":"))
    legacy = ApprovedManifest.model_validate(historical)
    assert legacy.digest == hashlib.sha256(canonical.encode()).hexdigest()
    with pytest.raises(PolicyRejected):
        pin_batch(legacy, policy)
    with pytest.raises(AuthorizationDenied):
        evaluate_authorization(legacy, claim.job, claim.attempt, NOW)
