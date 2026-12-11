"""Bound DB waits, and classify ambiguous connection/commit outcomes safely."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime

from sqlalchemy import Connection, Engine, func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as DatabaseTimeout

from orchestrator.domain.jobs import QueueUnavailable


@contextmanager
def queue_transaction(engine: Engine) -> Iterator[Connection]:
    try:
        with engine.connect().execution_options(isolation_level="READ COMMITTED") as connection:
            with connection.begin():
                connection.execute(text("SET LOCAL lock_timeout = '2s'"))
                connection.execute(text("SET LOCAL statement_timeout = '5s'"))
                yield connection
    except (DBAPIError, DatabaseTimeout):
        raise QueueUnavailable("database_outcome_unknown_reconcile_required") from None


def database_now(connection: Connection) -> datetime:
    value = connection.execute(select(func.clock_timestamp())).scalar_one()
    assert isinstance(value, datetime)
    return value
