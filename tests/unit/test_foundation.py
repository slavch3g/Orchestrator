import asyncio
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from mcp import Client
from pydantic import SecretStr, ValidationError

from orchestrator.control.http import create_app
from orchestrator.control.mcp import create_mcp_server
from orchestrator.settings import DatabaseSettings
from orchestrator.worker.cli import main as worker_main


def test_http_liveness_without_database(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ORCHESTRATOR_DATABASE_URL", raising=False)
    fixture = Path(__file__).parents[1] / "fixtures" / "health-v1.json"
    with TestClient(create_app()) as client:
        response = client.get("/healthz")
        assert response.status_code == 200
        assert response.json() == json.loads(fixture.read_text())
        assert client.post("/v1/worker/claim").status_code == 404
        assert client.post("/mcp").status_code == 404


def test_official_mcp_sdk_has_no_control_tools() -> None:
    async def verify() -> None:
        async with Client(create_mcp_server(), raise_exceptions=True) as client:
            assert (await client.list_tools()).tools == []

    asyncio.run(verify())


def test_worker_cannot_execute_agents(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as result:
        worker_main()
    assert result.value.code == 2
    assert "unavailable" in capsys.readouterr().err


def test_database_settings_require_explicit_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ORCHESTRATOR_DATABASE_URL", raising=False)
    with pytest.raises(ValidationError):
        DatabaseSettings(_env_file=None)


@pytest.mark.parametrize("url", ["sqlite:///local.db", "postgresql://localhost/db", "invalid"])
def test_database_settings_reject_wrong_driver_without_secret_leak(url: str) -> None:
    with pytest.raises(ValidationError) as result:
        DatabaseSettings(database_url=SecretStr(url), _env_file=None)
    assert url not in str(result.value)


def test_database_settings_redact_password() -> None:
    settings = DatabaseSettings(
        database_url=SecretStr("postgresql+psycopg://test:synthetic-secret@localhost/example"),
        _env_file=None,
    )
    assert "synthetic-secret" not in repr(settings)
