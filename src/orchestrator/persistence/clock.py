"""Database UTC for persisted decisions; local monotonic execution stays independent."""

import time
from datetime import datetime

from sqlalchemy import Engine

from orchestrator.persistence.transactions import database_now, queue_transaction


class PostgresSchedulerClock:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def utcnow(self) -> datetime:
        with queue_transaction(self._engine) as connection:
            return database_now(connection)

    def monotonic(self) -> float:
        return time.monotonic()
