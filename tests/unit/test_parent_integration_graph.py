"""The new merge revision joins both reviewed histories without losing either."""

from alembic.config import Config
from alembic.script import ScriptDirectory


def test_parent_migration_graph_has_one_history_preserving_join() -> None:
    scripts = ScriptDirectory.from_config(Config("alembic.ini"))
    assert scripts.get_heads() == ["0095_batch_pr_request"]
    assert (
        scripts.get_revision("0095_batch_pr_request").down_revision == "0068_verified_quota_retry"
    )
    assert (
        scripts.get_revision("0068_verified_quota_retry").down_revision == "0066_supervisor_batches"
    )
    assert (
        scripts.get_revision("0066_supervisor_batches").down_revision == "0065_parent_integration"
    )
    join = scripts.get_revision("0065_parent_integration")
    assert join is not None
    assert isinstance(join.down_revision, tuple)
    assert set(join.down_revision) == {"0064_fence", "0015_scheduler_integrations"}
    ancestors = {revision.revision for revision in scripts.walk_revisions()}
    assert {
        "0009",
        "0055_sync_checkpoints",
        "0059_control_events",
        "0061",
        "0062",
        "0064",
        "0064_fence",
    } <= ancestors
