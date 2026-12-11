import json
from typing import ClassVar

import pytest
from pydantic import SecretStr

from orchestrator.domain.control import ControlReply
from orchestrator.worker.connection import OutboundWorkerConnection
from tests.unit.test_control_plane import WORKER_TOKEN, Context


class Response:
    status = 200
    payload = b"{}"

    def read(self, size: int) -> bytes:
        return self.payload[:size]


class Connection:
    instance: ClassVar["Connection"]
    response = Response()

    def __init__(self, host: str, **kwargs: object) -> None:
        self.host, self.options, self.closed = host, kwargs, False
        self.calls: list[tuple[str, str, str, dict[str, str]]] = []
        Connection.instance = self

    def request(self, method: str, path: str, body: str, headers: dict[str, str]) -> None:
        self.calls.append((method, path, body, headers))

    def getresponse(self) -> Response:
        return self.response

    def close(self) -> None:
        self.closed = True


def test_outbound_connection_binds_request_manifest_worker_and_uses_verified_https(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = Context()
    c.ready()
    command = c.command("worker_connect")
    reply = c.service.execute(c.worker, command)
    monkeypatch.setattr("orchestrator.worker.connection.http.client.HTTPSConnection", Connection)
    Connection.response.status = 200
    Connection.response.payload = reply.model_dump_json().encode()
    worker = OutboundWorkerConnection("https://control.example", SecretStr(WORKER_TOKEN))
    result = worker.connect(command)
    assert result == reply and not result.execution_allowed
    connection = Connection.instance
    assert connection.host == "control.example" and connection.options["timeout"] == 10
    assert connection.options["context"] is not None and connection.closed
    assert connection.calls[0][0:2] == ("POST", "/v1/commands")
    assert json.loads(connection.calls[0][2])["worker_id"] == str(command.worker_id)
    assert connection.calls[0][3]["Authorization"] == "Bearer " + WORKER_TOKEN


@pytest.mark.parametrize("status", [301, 302, 307, 401, 403, 500])
def test_redirects_and_errors_never_forward_credentials_or_enable_work(
    monkeypatch: pytest.MonkeyPatch,
    status: int,
) -> None:
    c = Context()
    c.ready()
    monkeypatch.setattr("orchestrator.worker.connection.http.client.HTTPSConnection", Connection)
    Connection.response.status = status
    with pytest.raises(ConnectionError):
        OutboundWorkerConnection("https://control.example", SecretStr(WORKER_TOKEN)).connect(
            c.command("worker_connect")
        )
    assert len(Connection.instance.calls) == 1 and Connection.instance.closed


def test_mismatched_response_and_owner_commands_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = Context()
    c.ready()
    command = c.command("worker_connect")
    reply = c.service.execute(c.worker, command).model_copy(update={"worker_id": None})
    monkeypatch.setattr("orchestrator.worker.connection.http.client.HTTPSConnection", Connection)
    Connection.response.status = 200
    Connection.response.payload = reply.model_dump_json().encode()
    worker = OutboundWorkerConnection("https://control.example", SecretStr(WORKER_TOKEN))
    with pytest.raises(ConnectionError):
        worker.connect(command)
    with pytest.raises(ValueError):
        worker.connect(c.command("authorize"))
    Connection.response.payload = b"x" * 1_000_001
    with pytest.raises(ConnectionError):
        worker.connect(command)


@pytest.mark.parametrize(
    "origin",
    [
        "http://control.example",
        "https://user:password@control.example",
        "https://control.example/path",
        "https://control.example?database=raw",
        "https://control.example:1234",
    ],
)
def test_worker_origin_has_no_plaintext_credentials_redirect_or_raw_database_access(
    origin: str,
) -> None:
    with pytest.raises(ValueError):
        OutboundWorkerConnection(origin, SecretStr(WORKER_TOKEN))


def test_worker_observes_cancellation_even_with_stale_poll_version() -> None:
    c = Context()
    c.ready()
    poll = c.command("worker_connect")
    c.post(c.command("cancel"))
    result = c.service.execute(c.worker, poll)
    assert (
        result.stop_required
        and result.snapshot.state == "cancelled"
        and not result.execution_allowed
    )
    assert isinstance(result, ControlReply)
