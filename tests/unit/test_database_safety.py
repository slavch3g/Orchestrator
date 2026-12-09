import pytest

from tests.db_safety import require_test_database


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://localhost/orchestrator_dev",
        "postgresql+psycopg://example.com/orchestrator_test",
        "postgresql+psycopg://localhost/orchestrator_test?host=example.com",
        "sqlite:///orchestrator_test",
    ],
)
def test_migration_tests_reject_other_databases(url: str) -> None:
    with pytest.raises(ValueError):
        require_test_database(url)
