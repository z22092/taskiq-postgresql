"""
A value no driver can bind raises the same type on the port as it does today.

``not-a-uuid`` is no value for the result backend's ``UUID`` key. What each
driver does with it differs (asyncpg and psycopg let the server refuse it,
psqlpy fails while it shapes the bind, inside the lend for a write and before it
for a read), and the stores must not change that: a caller that catches the type
of today keeps catching it. The run of today is the oracle, so no type is
written down here; each test runs an operation both ways and compares.
"""

from typing import Any, Awaitable, Callable

import pytest
from taskiq import TaskiqResult

from taskiq_postgresql.core.port.facade import port_of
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


async def raised_by(
    backend: PostgresqlResultBackend[Any],
    operation: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    path: str,
) -> type[BaseException]:
    """Run ``operation`` on the way ``path`` names and return what it raised."""
    with monkeypatch.context() as patch:
        if path == "today":
            # An instance attribute that names the class's own method: the
            # legacy path, as ``test_path_characterization`` forces it.
            patch.setattr(backend.driver, "select", backend.driver.select)
            assert port_of(backend.driver) is None
        else:
            assert port_of(backend.driver) is backend.driver
        with pytest.raises(Exception) as raised:
            await OPERATIONS[operation](backend)
    return type(raised.value)


@pytest.mark.parametrize("operation", OPERATIONS)
async def test_a_bad_bind__raises_the_same_type_on_the_port_as_today(
    result_backend: PostgresqlResultBackend[Any],
    operation: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    today = await raised_by(result_backend, operation, monkeypatch, path="today")
    port = await raised_by(result_backend, operation, monkeypatch, path="port")

    assert port is today
