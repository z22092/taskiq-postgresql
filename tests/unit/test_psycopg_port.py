import asyncio
from typing import Any

import pytest
from psycopg_pool import AsyncConnectionPool

from taskiq_postgresql.drivers._psycopg_port import PsycopgPortDriver
from taskiq_postgresql.exceptions import DatabaseConnectionError

pytestmark = pytest.mark.anyio

# A string the driver reads; nothing ever connects to it in these tests.
DSN = "postgresql://user@localhost:1/db"


async def test_a_pool_that_fails_to_open_is_closed_and_leaves_no_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed: list[bool] = []
    opened: list[bool] = []
    real_close = AsyncConnectionPool.close
    real_open = AsyncConnectionPool.open

    async def failing_open(self: Any, *args: Any, **kwargs: Any) -> None:
        opened.append(True)
        # It fails after the workers started, as a late error of open() would.
        await real_open(self, *args, **kwargs)
        msg = "boom"
        raise RuntimeError(msg)

    async def spy_close(self: Any, *args: Any, **kwargs: Any) -> None:
        closed.append(True)
        await real_close(self, *args, **kwargs)

    monkeypatch.setattr(AsyncConnectionPool, "open", failing_open)
    monkeypatch.setattr(AsyncConnectionPool, "close", spy_close)
    handle = PsycopgPortDriver(min_size=1, max_size=1).acquire(DSN)
    current = asyncio.current_task()
    before = asyncio.all_tasks() - {current}

    try:
        await handle.open()
        # Made closed, so that building the pool never starts a task: it is
        # opened by its first borrow, where the failure shows.
        assert (await handle.native_pool()).closed
        with pytest.raises(DatabaseConnectionError) as raised:
            async with handle.borrow(timeout=1.0):
                pass
    finally:
        await handle.release(timeout=1.0)

    # Positive signal: the stand-in's failure is the one that was raised, not
    # a connection failure of a real open.
    assert opened == [True]
    assert str(raised.value) == "boom"
    assert closed == [True]
    # Give a cancelled task the turn it needs to end.
    await asyncio.sleep(0)
    assert asyncio.all_tasks() - {current} - before == set()
