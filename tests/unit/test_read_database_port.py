"""
``read_database`` reads the catalog on the port of the store it is given.

The stand-in of ``fake_port`` records the read: one ``fetch`` of the database
query with no binds, on a handle the read gives back once it is done.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Optional

import pytest

from taskiq_postgresql import migrations
from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from taskiq_postgresql.core.sql.catalog import database_read
from taskiq_postgresql.core.stores.schema import read_database
from taskiq_postgresql.exceptions import DatabaseConnectionError
from tests.unit.fake_port import (
    LEASE_TIMEOUT,
    FakeFacade,
    FakePort,
    port_store,
    store_over,
)

pytestmark = pytest.mark.anyio

DSN = "postgresql://postgres@localhost:5432/other"
ROW = {"database": "db", "search_path": "{public}", "catalog": '{"tables": []}'}
SLACK = 0.5
QUERY_TIMEOUT = 0.2

SCHEMAS = [migrations.table_schema("result_backend")]
READ = database_read(migrations.catalog_tables(SCHEMAS))


async def read(facade: FakeFacade) -> Any:
    """Read the database of ``DSN`` through the store of ``facade``."""
    return await read_database(DSN, SCHEMAS, store_over([facade]).schema)


def built(
    *,
    abort: bool = True,
    query_timeout: Optional[float] = LEASE_TIMEOUT,
) -> tuple[FakePort, Any]:
    """Build a store whose driver's pool takes its wait from ``query_timeout``."""
    port = FakePort(abort=abort)
    port.lease_follows_query_timeout = True
    store = port_store(
        [port],
        "result_backend",
        query_timeout=query_timeout,
    )
    return port, store


async def read_store(store: Any) -> Any:
    """Read the database of ``DSN`` through the schema store of ``store``."""
    return await read_database(DSN, SCHEMAS, store.schema)


async def test_on_the_exact_facade__one_fetch_of_the_database_read_is_sent() -> None:
    port, store = built()
    port.connection_.rows = [dict(ROW)]

    row = await read_store(store)

    assert row == ROW
    assert port.connection_.kinds == ["fetch"]
    assert port.connection_.calls == [(READ.text, ())]
    assert port.handle.opened == 1
    assert port.acquired == [DSN]
    assert store.link.dsn == DSN


async def test_the_read_is_lent_with_the_wait_of_the_facade() -> None:
    port, store = built()

    await read_store(store)

    assert port.handle.timeouts == [LEASE_TIMEOUT]


async def test_when_the_database_answers_no_row__none_is_returned() -> None:
    _, store = built()

    assert await read_store(store) is None


async def test_the_pool_the_read_opened__is_closed() -> None:
    port, store = built()

    await read_store(store)

    assert port.handle.holders == 0
    assert port.handle.releases == [LEASE_TIMEOUT]
    assert port.events[-1] == "pool.closed"


async def test_a_pool_that_cannot_be_made__gives_its_holder_back() -> None:
    port, store = built()

    async def refuse() -> None:
        msg = "the pool could not be made"
        raise DatabaseConnectionError(msg)

    port.handle.open = refuse  # type: ignore[method-assign]

    with pytest.raises(DatabaseConnectionError):
        await read_store(store)

    # The failed open gave its holder back; the read has no handle of its own
    # to give back a second time.
    assert port.handle.releases == [LEASE_TIMEOUT]
    assert port.handle.holders == 0


async def test_a_read_that_gets_no_answer__is_aborted_and_the_pool_closed() -> None:
    port, store = built(query_timeout=QUERY_TIMEOUT)
    port.connection_.hang = True

    started = time.monotonic()
    with pytest.raises(asyncio.TimeoutError):
        await read_store(store)
    elapsed = time.monotonic() - started

    assert QUERY_TIMEOUT <= elapsed < QUERY_TIMEOUT + ABORT_WAIT + SLACK
    assert port.connection_.aborts == 1
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"


async def test_when_the_driver_cannot_abort__then_a_slow_read_completes() -> None:
    port, store = built(abort=False, query_timeout=0.1)
    port.connection_.delay = 0.4
    port.connection_.rows = [dict(ROW)]

    assert await read_store(store) == ROW
    assert port.connection_.aborts == 0


async def test_when_no_query_timeout_is_set__then_a_read_is_never_aborted() -> None:
    port, store = built(query_timeout=None)
    port.connection_.delay = 0.2
    port.connection_.rows = [dict(ROW)]

    assert await read_store(store) == ROW
    assert port.connection_.aborts == 0
