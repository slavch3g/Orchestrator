"""A narrow guard for destructive migration round-trips in disposable tests."""

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url


class IntegrationSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ORCHESTRATOR_", env_file=".env", extra="ignore", hide_input_in_errors=True
    )
    test_database_url: SecretStr


def require_test_database(value: str) -> str:
    url = make_url(value)
    if (
        url.drivername != "postgresql+psycopg"
        or url.host not in {"127.0.0.1", "localhost", "::1"}
        or url.database != "orchestrator_test"
        or url.query
    ):
        raise ValueError("tests require loopback orchestrator_test with no URL query overrides")
    return value
