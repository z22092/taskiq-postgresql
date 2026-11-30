from typing import Any, cast

import pytest
from psqlpy.exceptions import ConnectionPoolConfigurationError

from taskiq_postgresql.drivers._psqlpy_port import (
    PsqlpyPortConnection,
    PsqlpyPortDriver,
)
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import UNREADABLE_DSN
from tests.helpers import word

pytestmark = pytest.mark.anyio

# Made up at run time: no secret-looking literal sits in the repository.
SECRET = word()
# A string psqlpy cannot parse; the password in it must never be shown.
UNPARSEABLE = f"postgresql://user:{SECRET}@localhost:not-a-port/db"
# A string it reads; nothing ever connects to it in these tests.
READABLE = "postgresql://user@localhost:1/db"


def test_psqlpy_declares_that_it_cannot_abort_one_connection() -> None:
    assert PsqlpyPortDriver.capabilities.abort is False


async def test_abort_says_it_is_not_implemented() -> None:
    handle = PsqlpyPortDriver(max_db_pool_size=2).acquire(READABLE)
    # No connection is used: abort() refuses before it touches one.
    connection = PsqlpyPortConnection(cast(Any, object()), handle)

    with pytest.raises(NotImplementedError):
        await connection.abort()
    assert repr(connection) == "PsqlpyPortConnection()"


async def test_an_unreadable_string_is_refused_without_the_string_or_a_cause() -> None:
    handle = PsqlpyPortDriver(max_db_pool_size=2).acquire(UNPARSEABLE)

    with pytest.raises(DatabaseConnectionError) as raised:
        await handle.open()

    assert str(raised.value) == UNREADABLE_DSN
    assert SECRET not in repr(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


async def test_an_option_psqlpy_refuses_passes_through_as_it_is() -> None:
    handle = PsqlpyPortDriver(max_db_pool_size=1).acquire(READABLE)

    try:
        await handle.open()
        with pytest.raises(ConnectionPoolConfigurationError):
            await handle.native_pool()
    finally:
        await handle.release(timeout=1.0)
