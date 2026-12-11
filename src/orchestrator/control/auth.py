"""Opaque bearer verification from trusted current credential records, never issue text."""

import hashlib
import hmac
from collections.abc import Callable
from datetime import datetime
from uuid import UUID

from pydantic import Field, SecretStr

from orchestrator.application.control import ControlDenied
from orchestrator.domain.control import Principal
from orchestrator.domain.intake import Digest, IntakeContract


class CredentialRecord(IntakeContract):
    token_sha256: Digest = Field(repr=False)
    principal: Principal


class BearerAuthenticator:
    def __init__(
        self, records: Callable[[], tuple[CredentialRecord, ...]], clock: Callable[[], datetime]
    ) -> None:
        self._records, self._clock = records, clock

    def current(self, credential_id: UUID) -> Principal | None:
        found = [r.principal for r in self._records() if r.principal.credential_id == credential_id]
        if len(found) != 1:
            return None
        result = found[0]
        return result if result.valid_from <= self._clock() < result.expires_at else None

    def authenticate(self, token: SecretStr) -> Principal:
        raw = token.get_secret_value()
        if not 32 <= len(raw) <= 256:
            raise ControlDenied("authentication required")
        digest = hashlib.sha256(raw.encode()).hexdigest()
        found = [r for r in self._records() if hmac.compare_digest(r.token_sha256, digest)]
        if len(found) != 1 or self.current(found[0].principal.credential_id) != found[0].principal:
            raise ControlDenied("authentication required")
        return found[0].principal
