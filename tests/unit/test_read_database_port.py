"""
``read_database`` reads on the port for an exact facade, and as before off it.

The stand-in of ``fake_port`` records the read: one ``fetch`` of the database
query with no binds on the port, one ``fetch_row`` of the same text on the path
of today, and ``on_shutdown`` only when a pool was opened.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from taskiq_postgresql import migrations
from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from taskiq_postgresql.core.sql.catalog import database_read
from taskiq_postgresql.core.stores.schema import read_database
from tests.unit.fake_port import LEASE_TIMEOUT, FakeFacade, store_over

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


async def test_on_the_exact_facade__one_fetch_of_the_database_read_is_sent() -> None:
    facade = FakeFacade()
    facade.connection_.rows = [dict(ROW)]

    row = await read(facade)

    assert row == ROW
    assert facade.connection_.kinds == ["fetch"]
    assert facade.connection_.calls == [(READ.text, ())]
    assert facade.data_calls == []
    assert facade.handle_calls == 1
    assert facade.connection_string == DSN


async def test_the_read_is_lent_with_the_wait_of_the_facade() -> None:
    facade = FakeFacade()

    await read(facade)

    assert facade.handle.timeouts == [LEASE_TIMEOUT]


async def test_when_the_database_answers_no_row__none_is_returned() -> None:
    facade = FakeFacade()

    assert await read(facade) is None


async def test_the_pool_the_read_opened__is_closed() -> None:
    facade = FakeFacade()
    facade.opened_pool = object()

    await read(facade)

    assert facade.shutdowns == 1


async def test_a_pool_that_never_opened__is_left_alone() -> None:
    facade = FakeFacade()

    await read(facade)

    assert facade.shutdowns == 0


async def test_a_read_that_gets_no_answer__is_aborted_and_the_pool_closed() -> None:
    facade = FakeFacade(query_timeout=QUERY_TIMEOUT)
    facade.connection_.hang = True
    facade.opened_pool = object()

    started = time.monotonic()
    with pytest.raises(asyncio.TimeoutError):
        await read(facade)
    elapsed = time.monotonic() - started

    assert QUERY_TIMEOUT <= elapsed < QUERY_TIMEOUT + ABORT_WAIT + SLACK
    assert facade.connection_.aborts == 1
    assert facade.shutdowns == 1


async def test_when_the_driver_cannot_abort__then_a_slow_read_completes() -> None:
    facade = FakeFacade(abort=False, query_timeout=0.1)
    facade.connection_.delay = 0.4
    facade.connection_.rows = [dict(ROW)]

    assert await read(facade) == ROW
    assert facade.connection_.aborts == 0


async def test_when_no_query_timeout_is_set__then_a_read_is_never_aborted() -> None:
    facade = FakeFacade(query_timeout=None)
    facade.connection_.delay = 0.2
    facade.connection_.rows = [dict(ROW)]

    assert await read(facade) == ROW
    assert facade.connection_.aborts == 0


async def test_off_the_exact_facade__the_driver_reads_with_fetch_row() -> None:
    class Subclass(FakeFacade):
        pass

    facade = Subclass()
    facade.row = dict(ROW)

    row = await read(facade)

    assert row == ROW
    assert facade.data_calls == [("fetch_row", (READ.text,), {})]
    assert facade.handle_calls == 0
    assert facade.connection_.calls == []
    assert facade.connection_string == DSN


async def test_an_instance_with_a_data_method_set__reads_with_fetch_row() -> None:
    facade = FakeFacade()
    facade.select = facade.select  # type: ignore[method-assign]

    await read(facade)

    assert [name for name, *_ in facade.data_calls] == ["fetch_row"]
    assert facade.handle_calls == 0
