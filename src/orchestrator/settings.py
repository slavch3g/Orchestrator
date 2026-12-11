"""Explicit database settings; no connection or environment read at import time."""

from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url


class DatabaseSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ORCHESTRATOR_", env_file=".env", extra="ignore", hide_input_in_errors=True
    )

    database_url: SecretStr

    @field_validator("database_url")
    @classmethod
    def require_psycopg(cls, value: SecretStr) -> SecretStr:
        try:
            url = make_url(value.get_secret_value())
        except Exception:
            raise ValueError("a PostgreSQL psycopg URL is required") from None
        if url.drivername != "postgresql+psycopg" or not url.database or not url.host:
            raise ValueError("a PostgreSQL psycopg URL with host and database is required")
        return value


class PrivateDatabaseSettings(DatabaseSettings):
    """Hosted config accepts only the private Railway hostname, never a public proxy."""

    model_config = SettingsConfigDict(
        env_prefix="ORCHESTRATOR_", env_file=None, extra="ignore", hide_input_in_errors=True
    )

    @field_validator("database_url")
    @classmethod
    def private_only(cls, value: SecretStr) -> SecretStr:
        url = make_url(value.get_secret_value())
        if (
            not url.host
            or not url.host.endswith(".railway.internal")
            or url.query
            or url.port not in {None, 5432}
        ):
            raise ValueError("private hosted PostgreSQL endpoint required")
        return value
