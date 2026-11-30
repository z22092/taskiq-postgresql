"""
What every adapter of the driver port must do, on a real PostgreSQL.

Each test takes the ``driver`` fixture, so it runs once per driver against the
adapter module ``taskiq_postgresql.drivers._<driver>_port``. The module is
imported by a fixture, so a driver whose adapter does not exist yet makes only
its own ids error, and the others keep running. Every statement and script
comes from the catalog in ``core/sql/``, and a test skips only for a
capability the adapter declares, never for a driver's name.

An adapter class is ``<Driver>PortDriver``, built with the options of its
pool as keyword arguments: ``SMALLEST_POOL`` gives each test the smallest pool
the driver accepts: one connection for asyncpg and psycopg, so that a
connection lent twice is the same connection there, and two for psqlpy, whose
pool refuses fewer.
"""

import ast
import asyncio
import importlib
import logging
import time
import traceback as traceback_module
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
from pathlib import Path
from types import TracebackType
from typing import Any, Optional

import pytest

from taskiq_postgresql.core.port.codec import binds, rows
from taskiq_postgresql.core.port.deadlines import ABORT_WAIT, bounded
from taskiq_postgresql.core.port.errors import passwords
from taskiq_postgresql.core.port.handle import NOT_OPEN, DriverBase, HandleBase
from taskiq_postgresql.core.port.protocol import Listener
from taskiq_postgresql.core.sql import Identifier
from taskiq_postgresql.core.sql.catalog import (
    Column,
    CreatedAtColumn,
    CreateTableQuery,
    ExistsQuery,
    InsertQuery,
    NotBeforeColumn,
    PrimaryKeyColumn,
    RelationsExistQuery,
    SelectQuery,
    drop_table_script,
    notify_statement,
)
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import UNREADABLE_DSN
from tests.helpers import (
    NOTIFY_DELIVERS_WITHIN,
    listen_backends,
    run_script,
    terminate_backends,
    with_sslmode_allow,
    word,
)
from tests.silent_proxy import SilentProxy

pytestmark = pytest.mark.anyio

# The options that keep a driver's pool as small as it can be, by driver: one
# connection, except psqlpy, whose pool refuses fewer than two ("must be more
# than 1"). The one test that needs a pool of one (an aborted connection is not
# lent again) is skipped for a driver that cannot abort, which psqlpy is.
SMALLEST_POOL: dict[str, dict[str, Any]] = {
    "asyncpg": {"min_size": 1, "max_size": 1},
    "psycopg": {"min_size": 1, "max_size": 1},
    "psqlpy": {"max_db_pool_size": 2},
}
# How long a test waits for a connection from a healthy server.
ACQUIRE_WAIT = 10.0
# The deadline of a query or a probe that a silent connection never answers.
SILENT_DEADLINE = 1.0
# What a busy machine adds on top of a deadline and the wait of an abort.
SLACK = 3.0
# How often a quiet listener reports that it is idle.
IDLE = 0.2

ID = PrimaryKeyColumn("id", "UUID")
LABEL = Column("label", "TEXT", nullable=True)
AMOUNT = Column("amount", "INTEGER", nullable=True)
BIG_AMOUNT = Column("big_amount", "BIGINT", nullable=True)
RAW = Column("raw", "BYTEA", nullable=True)
DOC = Column("doc", "JSONB", nullable=True)
STAMP = Column("stamp", "TIMESTAMP WITH TIME ZONE", nullable=True)
CREATED = CreatedAtColumn()
DUE = NotBeforeColumn()
COLUMNS = [ID, LABEL, AMOUNT, BIG_AMOUNT, RAW, DOC, STAMP, CREATED, DUE]
EVERY_TYPE = [ID, LABEL, AMOUNT, BIG_AMOUNT, RAW, DOC, STAMP, CREATED, DUE]


TWO_HOLDERS = 2


class BoomError(Exception):
    """What a test raises inside a transaction, to roll it back."""


@pytest.fixture
def adapter_class(driver: str) -> type[DriverBase]:
    """The adapter of ``driver``; it errors here when the module is missing."""
    module = importlib.import_module(f"taskiq_postgresql.drivers._{driver}_port")
    return getattr(module, f"{driver.capitalize()}PortDriver")


@pytest.fixture
def make_port(driver: str, adapter_class: type[DriverBase]) -> Callable[[], Any]:
    """Build a driver of the port, with the smallest pool it accepts."""

    def make() -> Any:
        return adapter_class(**SMALLEST_POOL[driver])

    return make


@pytest.fixture
def table(
    driver: str,
    postgresql_dsn: str,
    postgres_table: str,
) -> Any:
    """Create the table every type fits in, with the driver's own library."""

    async def create() -> None:
        script = CreateTableQuery(postgres_table, COLUMNS).script()
        await run_script(postgresql_dsn, driver, script.text)

    async def drop() -> None:
        script = drop_table_script(postgres_table)
        await run_script(postgresql_dsn, driver, script.text)

    return create, drop


@pytest.fixture
async def made_table(table: Any, postgres_table: str) -> AsyncIterator[str]:
    """The name of a table made for the test, dropped afterwards."""
    create, drop = table
    await create()
    try:
        yield postgres_table
    finally:
        await drop()


async def open_handle(port: Any, dsn: str) -> HandleBase[Any, Any]:
    """Acquire the handle of ``dsn`` and open it."""
    handle = port.acquire(dsn)
    await handle.open()
    return handle


async def rows_of(
    port: Any,
    handle: HandleBase[Any, Any],
    table: str,
    row_id: uuid.UUID,
) -> list[dict[str, Any]]:
    """The ``label`` of the row ``row_id``, read as the core reads it."""
    statement = SelectQuery(table).statement([ID, LABEL], [ID])
    async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
        native = await connection.fetch(statement, binds(port, statement, [row_id]))
    return rows(port, statement, native)


def insert_label(table: str) -> Any:
    """The statement that inserts a row with an id and a label."""
    return InsertQuery(table).statement([ID, LABEL])


# 1. The handle.


async def test_the_same_source_gives_the_same_handle_with_one_more_holder(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()

    first = port.acquire(postgresql_dsn)
    second = port.acquire(postgresql_dsn)

    try:
        assert second is first
        assert first._holders == TWO_HOLDERS
    finally:
        await first.release(timeout=ACQUIRE_WAIT)
        await second.release(timeout=ACQUIRE_WAIT)


async def test_another_source_is_refused_without_the_connection_string(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    other = f"{postgresql_dsn}{'&' if '?' in postgresql_dsn else '?'}"
    other += f"application_name={word()}"
    handle = port.acquire(postgresql_dsn)

    try:
        with pytest.raises(ValueError, match="another connection source") as raised:
            port.acquire(other)
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    secrets = {postgresql_dsn, other, *passwords(postgresql_dsn)}
    for text in (str(raised.value), repr(raised.value), *map(str, raised.value.args)):
        assert not any(secret in text for secret in secrets)


async def test_the_last_release_closes_the_pool_with_the_larger_deadline(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    made_table: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = make_port()
    handle = port.acquire(postgresql_dsn)
    port.acquire(postgresql_dsn)
    await handle.open()
    pool = await handle.native_pool()
    asked: list[Optional[float]] = []
    close = handle._close_pool

    async def spy(native: Any, timeout: Optional[float]) -> None:
        asked.append(timeout)
        await close(native, timeout)

    monkeypatch.setattr(handle, "_close_pool", spy)
    statement = SelectQuery(made_table).statement([ID])

    await handle.release(timeout=9.0)

    # One holder is left: the pool stays open, and lends a connection.
    assert asked == []
    assert handle.current_pool() is pool
    async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
        assert await connection.fetch(statement, []) == []

    await handle.release(timeout=3.0)

    assert asked == [9.0]
    assert handle.current_pool() is None
    assert port._handle is None
    with pytest.raises(DatabaseConnectionError, match="not open"):
        async with handle.connection(timeout=ACQUIRE_WAIT):
            pass


async def test_a_release_with_no_holder_does_nothing(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = await open_handle(port, postgresql_dsn)
    await handle.release(timeout=ACQUIRE_WAIT)

    await handle.release(timeout=ACQUIRE_WAIT)

    assert handle._holders == 0
    assert port._handle is None
    later = port.acquire(postgresql_dsn)
    try:
        assert later is not handle
        assert later._holders == 1
    finally:
        await later.release(timeout=ACQUIRE_WAIT)


async def test_a_connection_before_open_is_refused(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = port.acquire(postgresql_dsn)

    try:
        with pytest.raises(DatabaseConnectionError) as raised:
            async with handle.connection(timeout=ACQUIRE_WAIT):
                pass
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    assert str(raised.value) == NOT_OPEN


# 2. Errors carry no connection string and no password.


def frame_values(error: BaseException) -> list[str]:
    """Every local of every frame the traceback passes through, after the first."""
    values: list[str] = []
    frame: Optional[TracebackType] = error.__traceback__
    # The first frame is the one that caught the error: the frames below it
    # are the driver's, which an error tracker that captures locals would send.
    frame = frame.tb_next if frame is not None else None
    while frame is not None:
        for value in frame.tb_frame.f_locals.values():
            values.append(value if isinstance(value, str) else repr(value))
        frame = frame.tb_next
    return values


def assert_nothing_leaked(
    error: BaseException,
    caplog: pytest.LogCaptureFixture,
    secrets: set[str],
) -> None:
    """Neither the text, the log, the chain nor the frames hold a secret."""
    assert secrets
    assert error.__cause__ is None
    assert error.__context__ is None
    texts = [str(error), repr(error), *map(str, error.args), caplog.text]
    for record in caplog.records:
        texts.extend([record.getMessage(), str(record.args)])
        if record.exc_info is not None:
            texts.extend(traceback_module.format_exception(*record.exc_info))
    texts.extend(frame_values(error))
    for text in texts:
        for secret in secrets:
            assert secret not in text


async def attempt(handle: HandleBase[Any, Any]) -> Optional[Exception]:
    """Open ``handle`` and borrow a connection; return the error, if any."""
    try:
        await handle.open()
        async with handle.connection(timeout=ACQUIRE_WAIT):
            pass
    except Exception as error:
        return error
    return None


@pytest.mark.parametrize(
    "make_dsn",
    [
        pytest.param(lambda a, b: f"postgresql://u:{a}@{b}@localhost/d", id="two-ats"),
        pytest.param(lambda a, b: f"postgresql://u:{a}/{b}@h/db", id="slash"),
    ],
)
async def test_an_unreadable_string_raises_one_fixed_error(
    make_port: Callable[[], Any],
    make_dsn: Callable[[str, str], str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    halves = {word(), word()}
    dsn = make_dsn(*sorted(halves))
    port = make_port()
    handle = port.acquire(dsn)

    try:
        error = await attempt(handle)
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    assert isinstance(error, DatabaseConnectionError)
    assert error.args == (UNREADABLE_DSN,)
    assert_nothing_leaked(error, caplog, {dsn, *halves, "".join(sorted(halves))})


async def test_a_connection_that_fails_raises_without_the_string_or_the_password(
    connection_failure_dsn: str,
    make_port: Callable[[], Any],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    port = make_port()
    handle = port.acquire(connection_failure_dsn)
    # A driver whose pool runs tasks (psycopg's workers) must not leave them
    # behind when the pool never came up: nothing would ever close them.
    current = asyncio.current_task()
    before = asyncio.all_tasks() - {current}

    try:
        error = await attempt(handle)
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    # The error is raised at all: without that, nothing below proves anything.
    assert isinstance(error, DatabaseConnectionError)
    assert asyncio.all_tasks() - {current} - before == set()
    secrets = {
        connection_failure_dsn,
        *passwords(connection_failure_dsn),
    }
    assert_nothing_leaked(error, caplog, secrets)


# 3. Encode and decode, through the server.


async def test_every_type_the_catalog_binds_comes_back_as_the_core_reads_it(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    made_table: str,
) -> None:
    port = make_port()
    row_id = uuid.uuid4()
    stamp = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    document = {"a": [1, 2, {"b": None}], "c": "d"}
    insert = InsertQuery(made_table).statement(
        [ID, LABEL, AMOUNT, BIG_AMOUNT, RAW, DOC, STAMP, DUE],
    )
    select = SelectQuery(made_table).statement(EVERY_TYPE, [ID])
    values = [
        row_id,
        "text with 'quotes' and ünïcode",
        2**31 - 1,
        2**40,
        b"\x00\x01\xffbytes",
        document,
        stamp,
        0.5,
    ]

    handle = await open_handle(port, postgresql_dsn)
    try:
        async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
            await connection.execute(insert, binds(port, insert, values))
            native = await connection.fetch(select, binds(port, select, [row_id]))
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    (row,) = rows(port, select, native)
    assert str(row["id"]) == str(row_id)
    assert row["label"] == values[1]
    assert row["amount"] == 2**31 - 1
    assert row["big_amount"] == 2**40
    assert type(row["raw"]) is bytes
    assert row["raw"] == values[4]
    assert type(row["doc"]) is dict
    assert row["doc"] == document
    assert row["stamp"] == stamp
    # The delay is a FLOAT8 bind; the server adds it to the NOW() that
    # created_at takes in the same statement.
    delay = (row["not_before"] - row["created_at"]).total_seconds()
    assert delay == pytest.approx(0.5, abs=1e-3)


async def test_a_null_comes_back_as_none(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    made_table: str,
) -> None:
    port = make_port()
    row_id = uuid.uuid4()
    insert = InsertQuery(made_table).statement([ID])
    nullable = [LABEL, AMOUNT, BIG_AMOUNT, RAW, DOC, STAMP]
    select = SelectQuery(made_table).statement(nullable, [ID])

    handle = await open_handle(port, postgresql_dsn)
    try:
        async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
            await connection.execute(insert, binds(port, insert, [row_id]))
            native = await connection.fetch(select, binds(port, select, [row_id]))
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    expected = dict.fromkeys(column.name for column in nullable)
    assert rows(port, select, native) == [expected]


async def test_a_boolean_and_a_constant_come_back_as_the_core_reads_them(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    made_table: str,
) -> None:
    port = make_port()
    row_id = uuid.uuid4()
    insert = InsertQuery(made_table).statement([ID])
    exists = ExistsQuery(made_table).statement(ID)
    present = RelationsExistQuery(made_table).statement(None)
    missing = RelationsExistQuery(f"{made_table}_{word()}").statement(None)

    handle = await open_handle(port, postgresql_dsn)
    try:
        async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
            await connection.execute(insert, binds(port, insert, [row_id]))
            found = await connection.fetch(exists, binds(port, exists, [row_id]))
            yes = await connection.fetch(
                present,
                binds(port, present, [made_table]),
            )
            no = await connection.fetch(
                missing,
                binds(port, missing, [f"{made_table}_{word()}"]),
            )
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    assert rows(port, exists, found) == [{"?column?": 1}]
    assert rows(port, present, yes) == [{"?column?": True}]
    assert rows(port, missing, no) == [{"?column?": False}]


# 4. Transactions.


async def test_an_error_inside_a_transaction_rolls_it_back(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    made_table: str,
) -> None:
    port = make_port()
    other = make_port()
    row_id = uuid.uuid4()
    insert = insert_label(made_table)

    handle = await open_handle(port, postgresql_dsn)
    watcher = await open_handle(other, postgresql_dsn)
    try:
        async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
            with pytest.raises(BoomError):
                async with connection.transaction() as inner:
                    await inner.execute(insert, binds(port, insert, [row_id, "x"]))
                    # Not visible to anyone else until it commits.
                    assert await rows_of(other, watcher, made_table, row_id) == []
                    raise BoomError

        assert await rows_of(port, handle, made_table, row_id) == []
        assert await rows_of(other, watcher, made_table, row_id) == []
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)
        await watcher.release(timeout=ACQUIRE_WAIT)


async def test_a_transaction_that_ends_well_commits(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    made_table: str,
) -> None:
    port = make_port()
    other = make_port()
    row_id = uuid.uuid4()
    insert = insert_label(made_table)

    handle = await open_handle(port, postgresql_dsn)
    watcher = await open_handle(other, postgresql_dsn)
    try:
        async with (
            handle.connection(timeout=ACQUIRE_WAIT) as connection,
            connection.transaction() as inner,
        ):
            await inner.execute(insert, binds(port, insert, [row_id, "kept"]))

        found = await rows_of(other, watcher, made_table, row_id)
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)
        await watcher.release(timeout=ACQUIRE_WAIT)

    assert [row["label"] for row in found] == ["kept"]


async def test_a_statement_outside_a_transaction_commits(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    made_table: str,
) -> None:
    port = make_port()
    other = make_port()
    row_id = uuid.uuid4()
    insert = insert_label(made_table)

    handle = await open_handle(port, postgresql_dsn)
    watcher = await open_handle(other, postgresql_dsn)
    try:
        async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
            await connection.execute(insert, binds(port, insert, [row_id, "alone"]))

        found = await rows_of(other, watcher, made_table, row_id)
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)
        await watcher.release(timeout=ACQUIRE_WAIT)

    assert [row["label"] for row in found] == ["alone"]


# 5. A deadline on a connection that never answers.


async def test_a_silent_connection_is_aborted_and_not_lent_again(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    made_table: str,
) -> None:
    port = make_port()
    if not port.capabilities.abort:
        pytest.skip("this driver cannot abort one connection (capabilities.abort)")
    statement = SelectQuery(made_table).statement([ID])

    async with SilentProxy(postgresql_dsn) as proxy:
        handle = await open_handle(port, with_sslmode_allow(proxy.dsn))
        try:
            async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
                assert await connection.fetch(statement, []) == []
                assert proxy.silence(listen=False) >= 1

                started = time.monotonic()
                with pytest.raises(asyncio.TimeoutError):
                    await bounded(
                        connection.fetch(statement, []),
                        SILENT_DEADLINE,
                        connection.abort,
                    )
                elapsed = time.monotonic() - started

            assert elapsed < SILENT_DEADLINE + ABORT_WAIT + SLACK
            # The pool holds one connection here (this test is skipped for a driver
            # that cannot abort, the only one with a larger smallest pool), so a
            # reused connection would be the silent one.
            async with handle.connection(timeout=ACQUIRE_WAIT) as fresh:
                assert await fresh.fetch(statement, []) == []
        finally:
            await handle.release(timeout=ACQUIRE_WAIT)


# 6. The listener.


async def next_payload(
    incoming: AsyncIterator[Optional[str]],
    within: float,
) -> Optional[str]:
    """The next item of ``incoming``, which is a payload or ``None`` for idle."""
    return await asyncio.wait_for(anext(incoming), within)


async def notify(
    port: Any,
    handle: HandleBase[Any, Any],
    channel: str,
    payload: str,
) -> None:
    """Send ``payload`` on ``channel`` through a connection of ``handle``."""
    statement = notify_statement()
    async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
        await connection.execute(statement, binds(port, statement, [channel, payload]))


async def stopped(listener: Listener) -> None:
    """Stop ``listener`` within the time a test allows."""
    await listener.stop(timeout=ACQUIRE_WAIT)


async def test_a_notification_sent_after_start_is_received(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    channel, payload = word(), word()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(channel, what="channel name"))

    try:
        await listener.start()
        await notify(port, handle, channel, payload)
        incoming = listener.receive(idle=IDLE)
        received = None
        deadline = time.monotonic() + NOTIFY_DELIVERS_WITHIN
        while received is None and time.monotonic() < deadline:
            received = await next_payload(incoming, NOTIFY_DELIVERS_WITHIN)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)

    assert received == payload


async def test_a_quiet_listener_reports_idle_and_goes_on_receiving(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    channel, payload = word(), word()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(channel, what="channel name"))

    try:
        await listener.start()
        incoming = listener.receive(idle=IDLE)
        quiet = await next_payload(incoming, IDLE + SLACK)
        await notify(port, handle, channel, payload)
        later = None
        deadline = time.monotonic() + NOTIFY_DELIVERS_WITHIN
        while later is None and time.monotonic() < deadline:
            later = await next_payload(incoming, NOTIFY_DELIVERS_WITHIN)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)

    assert quiet is None
    assert later == payload


async def test_a_lost_listener_connection_makes_receive_raise(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    postgres_table: str,
) -> None:
    port = make_port()
    channel = f"{word()}{postgres_table}"
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(channel, what="channel name"))

    try:
        await listener.start()
        pids = await listen_backends(postgresql_dsn, channel)
        assert pids
        await terminate_backends(postgresql_dsn, pids)
        incoming = listener.receive(idle=IDLE)

        async def until_it_raises() -> None:
            while True:
                await anext(incoming)

        with pytest.raises(DatabaseConnectionError):
            await asyncio.wait_for(until_it_raises(), ACQUIRE_WAIT)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)


async def test_a_ping_on_a_healthy_listener_returns(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(word(), what="channel name"))

    try:
        await listener.start()
        await asyncio.wait_for(listener.ping(timeout=ACQUIRE_WAIT), ACQUIRE_WAIT)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)


async def test_a_ping_through_a_silent_path_raises_within_its_deadline(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()

    async with SilentProxy(postgresql_dsn) as proxy:
        handle = await open_handle(port, with_sslmode_allow(proxy.dsn))
        listener = handle.listener(Identifier.parse(word(), what="channel name"))
        try:
            await listener.start()
            assert proxy.silence(listen=True) >= 1

            started = time.monotonic()
            with pytest.raises((asyncio.TimeoutError, DatabaseConnectionError)):
                await listener.ping(timeout=SILENT_DEADLINE)
            elapsed = time.monotonic() - started
        finally:
            await listener.stop(timeout=SILENT_DEADLINE)
            await handle.release(timeout=ACQUIRE_WAIT)

    assert elapsed < SILENT_DEADLINE + ABORT_WAIT + SLACK


async def test_stopping_a_listener_on_a_silent_path_returns_within_its_deadline(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()

    async with SilentProxy(postgresql_dsn) as proxy:
        handle = await open_handle(port, with_sslmode_allow(proxy.dsn))
        listener = handle.listener(Identifier.parse(word(), what="channel name"))
        try:
            await listener.start()
            assert proxy.silence(listen=True) >= 1

            started = time.monotonic()
            await listener.stop(timeout=SILENT_DEADLINE)
            elapsed = time.monotonic() - started
        finally:
            await handle.release(timeout=ACQUIRE_WAIT)

    assert elapsed < SILENT_DEADLINE + ABORT_WAIT + SLACK


async def test_stopping_a_healthy_listener_returns_at_once(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(word(), what="channel name"))

    try:
        await listener.start()
        started = time.monotonic()
        await listener.stop(timeout=ACQUIRE_WAIT)
        elapsed = time.monotonic() - started
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    assert elapsed < SLACK


async def test_a_listener_that_cannot_connect_raises_without_the_string_or_the_password(
    connection_failure_dsn: str,
    make_port: Callable[[], Any],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    port = make_port()
    handle = port.acquire(connection_failure_dsn)
    error: Optional[Exception] = None

    try:
        try:
            # A driver that parses the string itself (psycopg) refuses one it
            # cannot read when the handle opens, before any listener exists.
            await handle.open()
            listener = handle.listener(Identifier.parse(word(), what="channel name"))
            await listener.start()
        except Exception as raised:
            error = raised
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    # The error is raised at all: without that, nothing below proves anything.
    assert isinstance(error, DatabaseConnectionError)
    secrets = {connection_failure_dsn, *passwords(connection_failure_dsn)}
    assert_nothing_leaked(error, caplog, secrets)


async def test_a_listener_of_a_handle_that_is_not_open_cannot_start(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = port.acquire(postgresql_dsn)
    listener = handle.listener(Identifier.parse(word(), what="channel name"))

    try:
        with pytest.raises(DatabaseConnectionError) as raised:
            await listener.start()
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    assert str(raised.value) == NOT_OPEN


async def test_a_listener_that_was_not_started_refuses_to_ping_and_to_receive(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(word(), what="channel name"))

    try:
        with pytest.raises(DatabaseConnectionError):
            await listener.ping(timeout=ACQUIRE_WAIT)
        with pytest.raises(DatabaseConnectionError):
            await next_payload(listener.receive(idle=IDLE), ACQUIRE_WAIT)
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)


async def test_starting_a_listener_twice_listens_once(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    channel = word()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(channel, what="channel name"))

    try:
        await listener.start()
        await listener.start()
        backends = await listen_backends(postgresql_dsn, channel)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)

    assert len(backends) == 1


# 7. No skip is keyed on a driver's name.


def compares_driver(node: ast.AST) -> bool:
    """Whether ``node`` holds a comparison with something called ``driver``."""
    for part in ast.walk(node):
        if not isinstance(part, ast.Compare):
            continue
        for operand in (part.left, *part.comparators):
            if isinstance(operand, ast.Name) and operand.id == "driver":
                return True
            if isinstance(operand, ast.Attribute) and operand.attr == "driver":
                return True
    return False


def is_skip(node: ast.AST) -> bool:
    """Whether ``node`` calls ``skip`` or ``skipif``, however it is reached."""
    if not isinstance(node, ast.Call):
        return False
    function = node.func
    name = function.id if isinstance(function, ast.Name) else None
    if isinstance(function, ast.Attribute):
        name = function.attr
    return name in {"skip", "skipif"}


def skips_keyed_on_a_driver(source: str) -> list[int]:
    """
    Return the lines of ``source`` that skip a test on the name of a driver.

    That is a call of ``skip`` or ``skipif`` whose arguments compare something
    called ``driver``, and an ``if`` that compares it and skips in its body.
    """
    lines: list[int] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Call) and is_skip(node):
            arguments = [*node.args, *(keyword.value for keyword in node.keywords)]
            if any(compares_driver(argument) for argument in arguments):
                lines.append(node.lineno)
        elif (
            isinstance(node, ast.If)
            and compares_driver(node.test)
            and any(is_skip(inner) for stmt in node.body for inner in ast.walk(stmt))
        ):
            lines.append(node.lineno)
    return lines


def test_the_check_finds_a_skip_keyed_on_a_driver() -> None:
    keyed_in_a_call = "pytest.skip('no', driver == 'psqlpy')"
    keyed_in_a_mark = (
        "@pytest.mark.skipif(driver != 'asyncpg', reason='no')\ndef f(): ..."
    )
    keyed_in_an_if = "if driver == 'psqlpy':\n    pytest.skip('no')"
    keyed_on_a_capability = "if not port.capabilities.abort:\n    pytest.skip('no')"

    assert skips_keyed_on_a_driver(keyed_in_a_call) == [1]
    assert skips_keyed_on_a_driver(keyed_in_a_mark) == [1]
    assert skips_keyed_on_a_driver(keyed_in_an_if) == [1]
    assert skips_keyed_on_a_driver(keyed_on_a_capability) == []


def test_no_skip_of_this_module_is_keyed_on_a_driver() -> None:
    source = Path(__file__).read_text(encoding="utf-8")

    assert skips_keyed_on_a_driver(source) == []
