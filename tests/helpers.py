import asyncio
import importlib
import os
import random
import re
import signal
import socket
import string
import subprocess
import sys
import uuid
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Iterator,
    Sequence,
)
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any, Optional, TypeVar, Union
from urllib.parse import SplitResult, parse_qsl, urlsplit

import asyncpg
import pytest

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.core.stores.schema import schema_store
from taskiq_postgresql.migrations import (
    DEFAULT_LOCK_TIMEOUT,
    MigrationPlan,
    TableSchema,
    migration_statements,
    plan_migration,
    read_catalog,
)
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from taskiq_postgresql.scheduler_source import PostgresqlSchedulerSource

_ReturnType = TypeVar("_ReturnType")

Component = Union[
    PostgresqlBroker,
    PostgresqlResultBackend[Any],
    PostgresqlSchedulerSource,
]

# The bundled drivers, by the name the ``driver`` fixture gives them.
LIBRARIES = ("asyncpg", "psqlpy", "psycopg")

# Construction needs no server; the components never connect with it.
UNUSED_DSN = "postgresql://localhost/unused"

# How long a listening worker may take to get a message it is notified of,
# with room for a busy machine, where 0.6 s was seen under CPU load.
NOTIFY_DELIVERS_WITHIN = 3.0

# The longest a test waits on the server; statement_timeout ends any wait
# that nothing else bounds.
WAIT_SECONDS = 10
# Short, so a test that waits it out stays fast; far below WAIT_SECONDS.
LOCK_TIMEOUT = 1

# The broker's table and index exactly as 0.4.x creates them, before the
# claim columns existed.
BROKER_TABLE_0_4_SQL = (
    "CREATE TABLE {table} (id SERIAL NOT NULL PRIMARY KEY, "
    "task_id Uuid NOT NULL, task_name VARCHAR NOT NULL, message BYTEA NOT NULL, "
    "labels JSONB NOT NULL, "
    "created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW());"
    "CREATE INDEX {table}_id_idx ON {table} USING HASH (id);"
)

# Where the taskiq steps keep the transaction's own lock_timeout while theirs
# applies, and the statements that keep and give it back.
SAVED_LOCK_TIMEOUT = "taskiq_postgresql_step.lock_timeout"
SAVE_LOCK_TIMEOUT = (
    f"SELECT set_config('{SAVED_LOCK_TIMEOUT}', current_setting('lock_timeout'), true)"
)
RESTORE_LOCK_TIMEOUT = (
    "SELECT set_config('lock_timeout', "
    f"NULLIF(current_setting('{SAVED_LOCK_TIMEOUT}', true), ''), true)"
)


def bounded(
    statements: Sequence[str],
    lock_timeout: int = DEFAULT_LOCK_TIMEOUT,
) -> list[str]:
    """
    ``statements`` as the Alembic and Django integrations run them.

    They run with a ``lock_timeout`` of their own, set after keeping the
    transaction's, which comes back after them; ``0`` adds nothing.
    """
    if not lock_timeout:
        return list(statements)
    return [
        SAVE_LOCK_TIMEOUT,
        f"SET LOCAL lock_timeout = '{lock_timeout}s'",
        *statements,
        RESTORE_LOCK_TIMEOUT,
    ]


def lock_of(schema: TableSchema) -> str:
    """Return the advisory lock statement of ``schema``'s table."""
    return migration_statements([schema])[0]


def block(monkeypatch: pytest.MonkeyPatch, package: str) -> None:
    """Make ``package`` and every submodule of it unimportable, as uninstalled."""
    loaded = [name for name in sys.modules if name.startswith(f"{package}.")]
    for name in (package, *loaded):
        monkeypatch.setitem(sys.modules, name, None)


def build_component(
    kind: str,
    dsn: str = UNUSED_DSN,
    table_name: Optional[str] = None,
    driver: str = "asyncpg",
    *,
    field: Optional[str] = None,
    run_migrations: bool = True,
) -> Component:
    """
    Build a component of ``kind``; it migrates its table by default.

    A broker on ``table_name`` listens on its own ``<table_name>_channel``.
    """
    options: dict[str, Any] = {
        "dsn": dsn,
        "driver": driver,
        "run_migrations": run_migrations,
    }
    if table_name is not None:
        options["table_name"] = table_name
    if field is not None:
        options["field_for_task_id"] = field
    if kind == "broker":
        if table_name is not None:
            options["channel_name"] = f"{table_name}_channel"
        return PostgresqlBroker(**options)
    if kind == "result_backend":
        return PostgresqlResultBackend(**options)
    return PostgresqlSchedulerSource(**options)


def new_database(dsn: str) -> Generator[str, None, None]:
    """Create an empty database on the server of ``dsn``, yield its DSN, drop it."""
    name = "cli_" + "".join(random.choices(string.ascii_lowercase, k=10))
    asyncio.run(create_database(dsn, name))
    try:
        yield in_database(dsn, name)
    finally:
        asyncio.run(drop_database(dsn, name))


@contextmanager
def importable_modules(
    directory: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Callable[[str], str]]:
    """
    Yield a function that writes a module into ``directory`` and names it.

    Each name is unique, so in-process tests never reuse another test's
    import. The command adds ``--app-dir`` to ``sys.path``, as taskiq worker
    does; ``sys.path`` and the imported modules are put back afterwards.
    """
    monkeypatch.setattr(sys, "path", list(sys.path))
    names: list[str] = []

    def write(source: str) -> str:
        name = "tkq_app_" + "".join(random.choices(string.ascii_lowercase, k=10))
        (directory / f"{name}.py").write_text(source, encoding="utf-8")
        names.append(name)
        return name

    try:
        yield write
    finally:
        for name in names:
            sys.modules.pop(name, None)


def closed_local_port() -> int:
    """Return a loopback port nothing listens on (never the default 5432)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def address_of(parts: SplitResult) -> str:
    """
    Return the ``host:port`` text of ``parts`` exactly as written.

    ``parts.hostname`` drops the brackets of an IPv6 literal, so rebuilding the
    address from it would turn ``[::1]:5432`` into the invalid ``::1:5432``.
    """
    return parts.netloc.rpartition("@")[2]


def word() -> str:
    """Letters only, made at run time: no literal looks like a credential."""
    return "".join(random.choices(string.ascii_lowercase, k=12))


def with_netloc(
    parts: SplitResult,
    *,
    password: Optional[str],
    address: str,
) -> SplitResult:
    """Rebuild ``parts`` with the given password and address, keeping the user."""
    userinfo = parts.username or ""
    if password is not None:
        userinfo = f"{userinfo}:{password}"
    return parts._replace(netloc=f"{userinfo}@{address}" if userinfo else address)


def with_sslmode_allow(dsn: str) -> str:
    """
    ``dsn`` with ``sslmode=allow``, unless it or ``PGSSLMODE`` names a mode.

    For asyncpg, 0.32 at least: a connect() cancelled during the SSLRequest of
    the default ``prefer`` leaves an error nobody reads
    (MagicStack/asyncpg#1397), which fails a test that cancels connects.
    ``allow`` connects without that exchange and still moves to TLS when the
    server requires it.
    """
    parts = urlsplit(dsn)
    names = {name for name, _ in parse_qsl(parts.query, keep_blank_values=True)}
    if "sslmode" in names or os.environ.get("PGSSLMODE"):
        return dsn
    query = f"{parts.query}&sslmode=allow" if parts.query else "sslmode=allow"
    return parts._replace(query=query).geturl()


def in_database(dsn: str, name: str) -> str:
    """Return ``dsn`` pointed at the database ``name`` on the same server."""
    return urlsplit(dsn)._replace(path=f"/{name}").geturl()


async def fetch_on_server(dsn: str, query: str, *args: Any) -> list[asyncpg.Record]:
    """Run one query on the database ``dsn`` names, on a connection of its own."""
    connection = await asyncpg.connect(dsn)
    try:
        return await connection.fetch(query, *args)
    finally:
        await connection.close()


async def column_is_not_null(dsn: str, table: str, column: str) -> bool:
    """Tell whether ``column`` of ``table`` is ``NOT NULL`` in the database ``dsn``."""
    (row,) = await fetch_on_server(
        dsn,
        "SELECT attnotnull FROM pg_attribute"
        " WHERE attrelid = to_regclass($1) AND attname = $2",
        table,
        column,
    )
    return row[0]


def script_of(statements: Iterable[str]) -> str:
    """Return ``statements`` as a script: each one ended by ``;`` and a newline."""
    return "".join(f"{statement};\n" for statement in statements)


async def _execute_on_server(dsn: str, statement: str) -> None:
    """Run one statement on the database ``dsn`` names."""
    await fetch_on_server(dsn, statement)


def tables_in(dsn: str) -> set[str]:
    """Return the tables of the current schema of the database ``dsn`` names."""
    rows = asyncio.run(
        fetch_on_server(
            dsn,
            "SELECT DISTINCT table_name FROM information_schema.columns"
            " WHERE table_schema = current_schema()",
        ),
    )
    return {row[0] for row in rows}


def plan_of(dsn: str, schemas: list[TableSchema]) -> MigrationPlan:
    """Compare the database ``dsn`` names with ``schemas``."""

    async def fetch_value(query: str) -> Any:
        (row,) = await fetch_on_server(dsn, query)
        return row[0]

    return plan_migration(schemas, asyncio.run(read_catalog(schemas, fetch_value)))


async def create_database(dsn: str, name: str) -> None:
    """
    Create the database ``name`` on the server ``dsn`` points at.

    ``name`` is placed in SQL as written: pass a generated identifier.
    """
    await _execute_on_server(dsn, f"CREATE DATABASE {name}")


async def drop_database(dsn: str, name: str) -> None:
    """Drop the database ``name``, closing any connection still open to it."""
    await _execute_on_server(dsn, f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")


async def run_script(dsn: str, driver: str, script: str) -> None:
    """
    Run a whole SQL script in one call, through ``driver``'s own library.

    This is how a generated script reaches the server from a tool: one simple
    query with every statement in it, including the script's own ``BEGIN`` and
    ``COMMIT``.
    """
    if driver == "asyncpg":
        import asyncpg  # noqa: PLC0415

        connection = await asyncpg.connect(dsn)
        try:
            await connection.execute(script)
        finally:
            await connection.close()
    elif driver == "psycopg":
        import psycopg  # noqa: PLC0415

        # Autocommit, so the script's BEGIN opens the only transaction.
        async with await psycopg.AsyncConnection.connect(
            dsn,
            autocommit=True,
        ) as connection:
            await connection.execute(script)
    else:
        import psqlpy  # noqa: PLC0415

        pool = psqlpy.ConnectionPool(dsn)
        try:
            async with pool.acquire() as connection:
                await connection.execute_batch(script)
        finally:
            pool.close()


async def close_component(component: Component) -> None:
    """
    Close what ``startup()`` opened, also after a failed ``startup()``.

    ``shutdown()`` closes the pool and the ``LISTEN`` connection, and does
    nothing for what a failed startup already closed or never opened.
    """
    await component.shutdown()


async def drop_and_shutdown(
    component: Union[
        PostgresqlResultBackend[_ReturnType],
        PostgresqlBroker,
        PostgresqlSchedulerSource,
    ],
    table: str,
) -> None:
    """Drop the component's table on a connection of its own, then shut it down."""
    await fetch_on_server(component.dsn, f"DROP TABLE {table}")
    await component.shutdown()


async def fetch_sql(
    dsn: str,
    driver: str,
    sql: str,
    *args: Any,
) -> list[dict[str, Any]]:
    """
    Run one statement on its own connection, through ``driver``'s own library.

    The statement spells its parameters ``$1``, ``$2`` ...; a driver that
    spells them another way is handed them that way. A statement with
    parameters must not hold a ``%``: pass the pattern of a ``LIKE`` as a
    parameter. The connection is closed when the statement is done.

    Args:
        dsn: The database to connect to.
        driver: The name of the library to run it through, as the ``driver``
            fixture gives it.
        sql: The statement.
        *args: The values of its parameters, in order.

    Returns:
        The rows, each as a dict of column name to value; no rows for a
        statement that returns none.
    """
    if driver == "asyncpg":
        connection = await asyncpg.connect(dsn)
        try:
            return [dict(row) for row in await connection.fetch(sql, *args)]
        finally:
            await connection.close()
    if driver == "psycopg":
        import psycopg  # noqa: PLC0415
        from psycopg.rows import dict_row  # noqa: PLC0415

        named = re.sub(r"\$(\d+)", r"%(p\1)s", sql)
        values = {f"p{number}": value for number, value in enumerate(args, start=1)}
        async with await psycopg.AsyncConnection.connect(
            dsn,
            autocommit=True,
            row_factory=dict_row,
        ) as connection:
            cursor = await connection.execute(named, values or None)
            return await cursor.fetchall() if cursor.description else []
    if driver != "psqlpy":
        msg = f"no library to run SQL through is named {driver!r}"
        raise ValueError(msg)
    import psqlpy  # noqa: PLC0415

    pool = psqlpy.ConnectionPool(dsn)
    try:
        async with pool.acquire() as connection:
            result = await connection.fetch(sql, list(args))
            return list(result.result())
    finally:
        pool.close()


async def run_sql(component: Component, sql: str, *args: Any) -> list[dict[str, Any]]:
    """
    Run one statement on the component's database, on a connection of its own.

    It goes through the library the component's driver is built on, see
    ``fetch_sql``, and never through the component.
    """
    return await fetch_sql(component.dsn, library_of(component), sql, *args)


async def insert_message(
    broker: PostgresqlBroker,
    *,
    task_name: str,
    payload: bytes,
    task_id: Optional[str] = None,
    labels: str = "{}",
    channel: Optional[str] = None,
    delay: float = 0.0,
) -> int:
    """
    Insert a row into the broker's table without any ``NOTIFY``.

    Without a ``channel`` the row has none and is due at once, as a row of a
    table that an older release made; with one, the row is due ``delay``
    seconds from the server's now.

    Args:
        broker: The broker whose table gets the row.
        task_name: The task name.
        payload: The message bytes.
        task_id: The task id, a UUID; a fresh one by default.
        labels: The labels, as JSON text.
        channel: The channel of the row, or ``None`` for a row without one.
        delay: Seconds from now until the row is due, with a channel.

    Returns:
        The id of the new row.
    """
    columns = broker.columns
    names = [
        columns.task_id.name,
        columns.task_name.name,
        columns.message.name,
        columns.labels.name,
    ]
    places = ["$1::text::uuid", "$2", "$3", "$4::text::jsonb"]
    values: list[Any] = [task_id or uuid.uuid4().hex, task_name, payload, labels]
    if channel is not None:
        names += [columns.channel.name, columns.not_before.name]
        places += ["$5", "NOW() + make_interval(secs => $6::double precision)"]
        values += [channel, float(delay)]
    (row,) = await run_sql(
        broker,
        f"INSERT INTO {broker.table_name} ({', '.join(names)}) "  # noqa: S608
        f"VALUES ({', '.join(places)}) RETURNING {columns.primary_key.name}",
        *values,
    )
    return row[columns.primary_key.name]


@asynccontextmanager
async def notified(dsn: str, channel: str) -> AsyncIterator["asyncio.Queue[str]"]:
    """
    Listen on ``channel`` on a connection of its own; yield its payloads.

    Listening starts before the block, so a ``NOTIFY`` sent inside it is kept.
    """
    payloads: asyncio.Queue[str] = asyncio.Queue()
    connection = await asyncpg.connect(dsn)

    def keep(_connection: object, _pid: int, _channel: str, payload: str) -> None:
        payloads.put_nowait(payload)

    await connection.add_listener(channel, keep)
    try:
        yield payloads
    finally:
        await connection.remove_listener(channel, keep)
        await connection.close()


def declaration_of(component: Component) -> TableDeclaration:
    """The table as ``component`` declares it, whichever driver it runs on."""
    return schema_store(component).declaration


# What the tests read of the drivers a component holds is read below and
# nowhere else, so a change of what a component holds is a change of these
# functions.


def pool_is_open(component: Component) -> bool:
    """Whether ``component`` holds an open pool of query connections."""
    return getattr(component.driver, "pool", None) is not None


def listen_is_open(broker: PostgresqlBroker) -> bool:
    """Whether ``broker`` holds an open ``LISTEN`` connection."""
    return broker._store.listen_connection() is not None


def run_migrations_flag(component: Component) -> bool:
    """The ``run_migrations`` flag the component's driver would start with."""
    return component.driver.run_migrations


def connection_string_of(component: Component) -> str:
    """The connection string the component's query connections use."""
    return component.driver.connection_string


def listen_connection_string_of(broker: PostgresqlBroker) -> str:
    """The connection string the broker's ``LISTEN`` connection uses."""
    return broker._store._listen_dsn


def pool_options(component: Component) -> dict[str, Any]:
    """The options the component hands its pool."""
    return dict(component.driver.connection_kwargs)


def listen_options(broker: PostgresqlBroker) -> dict[str, Any]:
    """The options the broker hands its ``LISTEN`` connection."""
    return dict(broker._listen_driver._listen_options)  # type: ignore[attr-defined]


def driver_class_name(component: Component) -> str:
    """The name of the class of the driver ``component`` runs on."""
    return type(component.driver).__name__


def library_of(component: Component) -> str:
    """
    The name of the driver of ``component``, as the ``driver`` fixture gives it.

    Read from the start of the driver's class name, so it holds for the driver
    classes of today and for the ones that replace them.

    Raises:
        ValueError: if the class is none of the bundled drivers.
    """
    class_name = driver_class_name(component).lower()
    for library in LIBRARIES:
        if class_name.startswith(library):
            return library
    msg = f"no bundled driver is named by the class {driver_class_name(component)!r}"
    raise ValueError(msg)


def recovery_settings(broker: PostgresqlBroker) -> dict[str, float]:
    """The recovery settings the broker handed its query and ``LISTEN`` drivers."""
    return {
        "query_timeout": broker.driver.query_timeout,
        "listen_health_check_interval": broker._store._health_check_interval,
        "listen_query_timeout": broker._store._query_timeout,
    }


async def open_and_close_pool(component: Component) -> None:
    """Open the pool with the options the component holds, check it, close it."""
    async with component.driver:
        assert pool_is_open(component)
    await component.driver.on_shutdown()


async def open_and_close_listen(broker: PostgresqlBroker) -> None:
    """Open the ``LISTEN`` connection with the options the broker holds, close it."""
    # Not started, so the store has not been told the connection string yet.
    broker._store.bind(broker.dsn)
    await broker._store.listen_start(broker._channel)
    await broker._store.listen_stop()


async def listen_backends(dsn: str, channel: str) -> list[int]:
    """Return the pids of the sessions whose last statement LISTENs on ``channel``."""
    rows = await fetch_on_server(
        dsn,
        "SELECT pid FROM pg_stat_activity "
        "WHERE pid <> pg_backend_pid() AND query ILIKE $1",
        f"LISTEN %{channel}%",
    )
    return [row["pid"] for row in rows]


async def terminate_backends(dsn: str, pids: list[int]) -> None:
    """End the server sessions ``pids``, as a restart or an operator would."""
    await fetch_on_server(
        dsn,
        "SELECT pg_terminate_backend(p) FROM unnest($1::int[]) p",
        pids,
    )


async def eventually(
    check: Callable[[], Union[bool, Awaitable[bool]]],
    timeout: float,
) -> None:
    """
    Wait until ``check`` holds, polling every 0.05 s.

    Raises:
        AssertionError: if it still does not hold after ``timeout`` seconds.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        result = check()
        if not isinstance(result, bool):
            result = await result
        if result:
            return
        if loop.time() >= deadline:
            msg = f"still false after {timeout} s"
            raise AssertionError(msg)
        await asyncio.sleep(0.05)


def assert_exited_cleanly(
    script: subprocess.CompletedProcess[str],
    driver: str,
    *,
    version: tuple[int, ...] = sys.version_info[:3],
) -> None:
    """
    Assert that a README script exited with code 0.

    psqlpy aborts the interpreter at exit, after the script's work is done,
    on its own and without this package (psqlpy-python/psqlpy#182): psqlpy
    alone (connect, ``SELECT 1``, close) aborted in 14 of 200 runs on Python
    3.10, 12 of 150 on 3.11, 9 of 150 on 3.12 and 0 of 150 on 3.13, under 16
    busy loops on 8 cores. Newer releases print ``PyGILState_Release`` while
    the runtime is finalizing; psqlpy 0.11.3, the floor, aborts with no fatal
    error line at all, only pydantic's ``UserWarning`` on stderr. So the
    tolerated abort is SIGABRT of a psqlpy script on Python before 3.13,
    with no traceback and either no fatal error line or that ``PyGILState_Release``
    one. Any other exit still fails, and the caller still checks what the script
    did.

    Args:
        script: The finished script process, with its stderr captured as text.
        driver: The driver the script ran on.
        version: The interpreter version the script ran on; the running one
            by default.

    Raises:
        AssertionError: If the script did not exit with code 0 and the abort is
            not the tolerated one.
    """
    stderr = script.stderr
    gil_abort = (
        "Fatal Python error: PyGILState_Release" in stderr and "finalizing" in stderr
    )
    if (
        script.returncode == -signal.SIGABRT
        and driver == "psqlpy"
        and version < (3, 13)
        and "Traceback (most recent call last)" not in stderr
        and ("Fatal Python error" not in stderr or gil_abort)
    ):
        return
    assert script.returncode == 0, script.stderr


def can_abort(driver: str) -> bool:
    """
    Whether ``driver`` declares that it can give one connection up.

    Read from the capability the adapter declares, never from the name.

    Args:
        driver: The driver's name, as the ``driver`` fixture gives it.

    Returns:
        The adapter's ``capabilities.abort``.
    """
    module = importlib.import_module(f"taskiq_postgresql.drivers._{driver}_port")
    adapter = getattr(module, f"{driver.capitalize()}PortDriver")
    return bool(adapter.capabilities.abort)


# A driver of the port that connects to nothing, for the tests that only need
# to see what a component asks of the listener it is given.


class FakeListener:
    """A listener that records its start and stop in a shared log."""

    def __init__(self, events: list[str], channel: Any) -> None:
        self.events = events
        self.channel = channel
        self.fail_start: Optional[BaseException] = None

    async def start(self) -> None:
        """Record the start, or fail as told."""
        self.events.append("listen.on_startup")
        if self.fail_start is not None:
            raise self.fail_start

    async def stop(self, *, timeout: Optional[float]) -> None:
        """Record the stop."""
        self.events.append("listen.on_shutdown")

    async def ping(self, *, timeout: Optional[float]) -> None:
        """Answer the probe."""

    async def receive(self, *, idle: float) -> AsyncIterator[Optional[str]]:
        """Never used: no test of the fake reads a payload."""
        raise NotImplementedError
        yield None


class FakeListenHandle:
    """What a ``FakeListenDriver`` hands out; it counts its holders."""

    def __init__(self, driver: "FakeListenDriver") -> None:
        self.driver = driver
        self.holders = 1
        self.opened = 0

    async def open(self) -> None:
        """Count an open."""
        self.opened += 1

    def listener(self, channel: Any) -> FakeListener:
        """Build the listener of ``channel``, the one the driver was told to."""
        listener = FakeListener(self.driver.events, channel)
        listener.fail_start = self.driver.fail_start
        self.driver.listeners.append(listener)
        return listener

    async def release(self, *, timeout: Optional[float]) -> None:
        """Give one holder back."""
        self.holders -= 1


class FakeListenDriver:
    """A driver of the port whose handles only make ``FakeListener`` objects."""

    name = "fake"

    def __init__(self, events: Optional[list[str]] = None) -> None:
        # Imported here: the port is the only thing the fake stands in for.
        from taskiq_postgresql.core.port.protocol import Capabilities  # noqa: PLC0415

        self.capabilities = Capabilities(abort=False)
        self.events: list[str] = [] if events is None else events
        self.acquired: list[Any] = []
        self.handles: list[FakeListenHandle] = []
        self.listeners: list[FakeListener] = []
        self.fail_start: Optional[BaseException] = None

    def encode(self, value: object, type_: object) -> object:
        """Never used."""
        return value

    def decode(self, value: object, type_: object) -> object:
        """Never used."""
        return value

    def acquire(self, dsn_source: Any) -> FakeListenHandle:
        """Record the source and hand out a handle with one holder."""
        self.acquired.append(dsn_source)
        handle = FakeListenHandle(self)
        self.handles.append(handle)
        return handle
