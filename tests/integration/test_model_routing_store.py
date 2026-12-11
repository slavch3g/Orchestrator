from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import Engine

from orchestrator.application.model_routing import BoundedModelRouter, RoutingDenied
from orchestrator.persistence.authorization import PostgresAuthorizationStore
from orchestrator.persistence.routing import PostgresRoutingAuthority
from tests.integration.test_authorization_store import observed_now
from tests.unit import test_model_routing as fixtures
from tests.unit.test_model_routing import approved, configured


def test_routing_reads_current_ledger_and_rejects_revocation_and_supersession(
    queue_engine: Engine,
) -> None:
    now = observed_now(queue_engine)
    manifest = approved(configured(), now)
    store = PostgresAuthorizationStore(queue_engine)
    reader = PostgresRoutingAuthority(queue_engine)
    assert reader.current_manifest(manifest.batch_id) is None
    store.approve_manifest(manifest)
    assert reader.current_manifest(manifest.batch_id) == manifest
    next_manifest = manifest.model_copy(
        update={
            "revision": 2,
            "approved_at": now - timedelta(microseconds=1),
            "approval_id": uuid4(),
        }
    )
    store.approve_manifest(next_manifest)
    assert reader.current_manifest(manifest.batch_id) == next_manifest
    store.revoke(next_manifest.approval_id)
    assert reader.current_manifest(manifest.batch_id) is None


def test_router_uses_persisted_current_approval_without_changing_ledger(
    queue_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = observed_now(queue_engine)
    monkeypatch.setattr(fixtures, "NOW", now)
    config = configured()
    manifest = approved(config, now)
    store = PostgresAuthorizationStore(queue_engine)
    store.approve_manifest(manifest)
    service = BoundedModelRouter(
        PostgresRoutingAuthority(queue_engine),
        fixtures.Configuration(config),
        fixtures.Resources(),
        lambda: now,
    )
    req = fixtures.request(manifest, config)
    result = service.route(req)
    assert result.constrained_candidate and result.constrained_candidate.id == "preferred"
    assert not result.live_dispatch_enabled
    store.revoke(manifest.approval_id)
    with pytest.raises(RoutingDenied, match="current authorization"):
        service.route(req)
