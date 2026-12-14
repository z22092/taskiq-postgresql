"""
A value no driver can bind raises the same type through a store as it always did.

``not-a-uuid`` is no value for the result backend's ``UUID`` key. What each
driver does with it differs, and the stores must not change that: a caller that
catches the type keeps catching it. The types are written down here, the ones
each driver raised before the stores ran on the port: asyncpg refuses the value
while it encodes the argument (``DataError``); psycopg's error comes out of the
lend as a ``DatabaseConnectionError``; psqlpy fails while it shapes the bind
(a ``ValueError``), which a write and ``is_result_ready`` do inside the lend,
so it comes out as a ``DatabaseConnectionError``, and ``get_result`` and
``get_progress`` do before it, so it stays a ``ValueError``.
"""

from typing import Any, Awaitable, Callable, Optional

import pytest
from asyncpg.exceptions import DataError
from taskiq import TaskiqResult

from taskiq_postgresql.core.stores.port_calls import fetch_first
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.result_backend import PostgresqlResultBackend

pytestmark = pytest.mark.anyio

BAD_ID = "not-a-uuid"

OPERATIONS: dict[str, Callable[[PostgresqlResultBackend[Any]], Awaitable[Any]]] = {
    "set_result": lambda backend: backend.set_result(
        BAD_ID,
        TaskiqResult(is_err=False, log=None, return_value=1, execution_time=0.1),
    ),
    "is_result_ready": lambda backend: backend.is_result_ready(BAD_ID),
    "get_result": lambda backend: backend.get_result(BAD_ID),
    "get_progress": lambda backend: backend.get_progress(BAD_ID),
}


# The type each driver raised for each operation, by the driver's name.
EXPECTED: dict[str, dict[str, type[BaseException]]] = {
    "asyncpg": dict.fromkeys(OPERATIONS, DataError),
    "psycopg": dict.fromkeys(OPERATIONS, DatabaseConnectionError),
    "psqlpy": {
        "set_result": DatabaseConnectionError,
        "is_result_ready": DatabaseConnectionError,
        "get_result": ValueError,
        "get_progress": ValueError,
    },
}


@pytest.mark.parametrize("deadline", [None, 5.0], ids=["no-deadline", "deadline"])
async def test_a_bad_bind_through_fetch_first__raises_the_same_type_with_a_deadline(
    result_backend: PostgresqlResultBackend[Any],
    driver: str,
    deadline: Optional[float],
) -> None:
    """A deadline takes another lend path on psqlpy; the type must not change."""
    store = result_backend._store
    store.link.query_timeout = deadline
    with pytest.raises(Exception) as raised:
        await fetch_first(store.link, store._statements.exists, [BAD_ID])

    assert type(raised.value) is EXPECTED[driver]["is_result_ready"]


@pytest.mark.parametrize("operation", OPERATIONS)
async def test_a_bad_bind__raises_the_same_type_on_the_port_as_today(
    result_backend: PostgresqlResultBackend[Any],
    operation: str,
    driver: str,
) -> None:
    with pytest.raises(Exception) as raised:
        await OPERATIONS[operation](result_backend)

    assert type(raised.value) is EXPECTED[driver][operation]
