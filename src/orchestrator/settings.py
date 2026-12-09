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
