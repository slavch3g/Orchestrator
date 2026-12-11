"""Authenticated outbound HTTPS connection; no database, shell or dispatch capability."""

import http.client
import json
import ssl
from urllib.parse import urlsplit

from pydantic import SecretStr

from orchestrator.domain.control import ControlCommand, ControlReply


class OutboundWorkerConnection:
    def __init__(self, origin: str, token: SecretStr) -> None:
        parsed = urlsplit(origin)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or parsed.path not in {"", "/"}
            or parsed.port not in {None, 443}
        ):
            raise ValueError("explicit HTTPS control origin required")
        self._host, self._token = parsed.hostname, token

    def connect(self, command: ControlCommand) -> ControlReply:
        if command.action != "worker_connect":
            raise ValueError("worker connection cannot invoke owner commands")
        connection = http.client.HTTPSConnection(
            self._host, timeout=10, context=ssl.create_default_context()
        )
        try:
            connection.request(
                "POST",
                "/v1/commands",
                body=command.model_dump_json(),
                headers={
                    "Authorization": "Bearer " + self._token.get_secret_value(),
                    "Content-Type": "application/json",
                },
            )
            response = connection.getresponse()
            if response.status != 200:  # Never follow redirects with credentials.
                raise ConnectionError("authenticated control connection rejected")
            raw = response.read(1_000_001)
            if len(raw) > 1_000_000:
                raise ConnectionError("oversized control response")
            result = ControlReply.model_validate(json.loads(raw))
            if (
                result.request_id != command.request_id
                or result.worker_id != command.worker_id
                or result.reference != command.manifest
                or result.snapshot.manifest.reference() != command.manifest
            ):
                raise ConnectionError("worker response scope mismatch")
            return result
        finally:
            connection.close()
