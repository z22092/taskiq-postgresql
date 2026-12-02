"""
A value no driver can bind raises the same type through a store as on the port.

``not-a-uuid`` is no value for the result backend's ``UUID`` key. What each
driver does with it differs (asyncpg and psycopg let the server refuse it,
psqlpy fails while it shapes the bind, inside the lend for a write and before it
for a read), and the stores must not change that: a caller that catches the type
keeps catching it. The oracle is the same statement and values sent straight to
a connection lent by the component's driver, so no type is written down here;
each test runs an operation both ways and compares.
"""

from typing import Any, Awaitable, Callable

import pytest
from taskiq import TaskiqResult

from taskiq_postgresql.core.port.codec import binds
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


def statement_of(backend: PostgresqlResultBackend[Any], operation: str) -> Any:
    """Return the statement and the values the store sends for ``operation``."""
    statements = backend._store._statements
    data = b"data"
    return {
        "set_result": (statements.set, [BAD_ID, data]),
        "is_result_ready": (statements.exists, [BAD_ID]),
        "get_result": (statements.get, [BAD_ID]),
        "get_progress": (statements.get_progress, [BAD_ID]),
    }[operation]


async def raised_by(
    backend: PostgresqlResultBackend[Any],
    operation: str,
    *,
    path: str,
) -> type[BaseException]:
    """Run ``operation`` the way ``path`` names and return what it raised."""
    with pytest.raises(Exception) as raised:
        if path == "store":
            await OPERATIONS[operation](backend)
        else:
            statement, values = statement_of(backend, operation)
            link = backend._store.link
            handle, driver = await link.port_handle()
            # A select shapes its values ahead of the lend where the driver
            # wants it, so the error is not the one the lend gives.
            select = operation in {"get_result", "get_progress"}
            ahead = (
                binds(driver, statement, values)
                if select and link.port_encodes_before_lend
                else None
            )
            async with handle.connection(timeout=link.port_lease_timeout) as lent:
                args = binds(driver, statement, values) if ahead is None else ahead
                await lent.fetch(statement, args)
    return type(raised.value)


@pytest.mark.parametrize("operation", OPERATIONS)
async def test_a_bad_bind__raises_the_same_type_on_the_port_as_today(
    result_backend: PostgresqlResultBackend[Any],
    operation: str,
) -> None:
    port = await raised_by(result_backend, operation, path="port")
    store = await raised_by(result_backend, operation, path="store")

    assert store is port
