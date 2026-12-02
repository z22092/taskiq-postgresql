"""
A stand-in for the driver port, for the unit tests of the stores.

``FakeConnection`` records what a store sends it and can be told to answer, to
fail or to hang until ``abort`` wakes it; ``FakeHandle`` lends it and records the
wait each lend was given; ``FakePort`` encodes and decodes as the asyncpg and
psycopg adapters do. ``FakeFacade`` is a query driver marked as a facade whose
data methods only record, so a test can tell that a store went through the port
and not through the driver's own methods.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any, Optional, Union, cast

from typing_extensions import override

from taskiq_postgresql.core.port.facade import port_facade
from taskiq_postgresql.core.port.handle import NOT_OPEN
from taskiq_postgresql.core.port.protocol import Capabilities, Row
from taskiq_postgresql.core.sql import ParamType, Script, Statement
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.core.stores.messages import MessageStore
from taskiq_postgresql.core.stores.results import ResultStore
from taskiq_postgresql.core.stores.schedules import ScheduleStore
from taskiq_postgresql.core.stores.schema import SchemaStore, schema_store
from taskiq_postgresql.core.stores.startup import Session
from taskiq_postgresql.drivers._facade import PortQueryFacade
from taskiq_postgresql.drivers._params import decode_value, encode_value
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.migrations import ColumnSchema, ComponentKind, TableSchema
from tests.helpers import build_component

Call = tuple[str, tuple[object, ...]]
Answer = Callable[[Statement, tuple[object, ...]], list[Row]]

FAKE_DSN = "postgresql://u@localhost/db"
QUERY_TIMEOUT = 2.5
# Not the query timeout, so a test can tell which of the two a call used.
LEASE_TIMEOUT = 4.5

# What format_type() reports for each type a table description names.
_CATALOG_TYPES = {
    "serial": "integer",
    "uuid": "uuid",
    "varchar": "character varying",
    "text": "text",
    "bytea": "bytea",
    "jsonb": "jsonb",
    "timestamptz": "timestamp with time zone",
}


def _catalog_type(column: ColumnSchema) -> str:
    spelling = _CATALOG_TYPES[column.type_name]
    return spelling if column.length is None else f"{spelling}({column.length})"


def store_over(held: list[FakeFacade]) -> Any:
    """
    Build the store of the component ``held[0]`` stands for, over the driver in use.

    The driver is read from ``held`` at each use, as a component does, so a test
    swaps it by replacing ``held[0]``.

    Args:
        held: One facade; a test replaces it to swap the driver.

    Returns:
        The message, result or schedule store of the facade's kind.
    """
    stores = {
        "broker": MessageStore,
        "result_backend": ResultStore,
        "scheduler_source": ScheduleStore,
    }
    facade = held[0]
    kind = cast("ComponentKind", facade.kind)
    schema = SchemaStore(kind, TableDeclaration.of_driver(facade), lambda: held[0])
    return stores[kind](schema, facade.component_table)


def port_store(
    held: list[FakePort],
    kind: str = "result_backend",
    table_name: str = "jobs",
    *,
    run_migrations: bool = False,
    query_timeout: Optional[float] = QUERY_TIMEOUT,
) -> Any:
    """
    Build the store of a component of ``kind`` over the driver ``held[0]``.

    The driver is read from ``held`` at each use, as a component does, so a test
    swaps it by replacing ``held[0]``. The store is the message, result or
    schedule store of the kind, on the table the component of that kind
    declares; its link has no connection string but ``FAKE_DSN``.

    Args:
        held: One driver; a test replaces it to swap the driver.
        kind: The component kind.
        table_name: The table the component declares.
        run_migrations: Whether a start creates what the table lacks.
        query_timeout: What the link's ``query_timeout`` is.

    Returns:
        The store; its schema store is ``store.schema`` and its link
        ``store.link``.
    """
    stores = {
        "broker": MessageStore,
        "result_backend": ResultStore,
        "scheduler_source": ScheduleStore,
    }
    component = build_component(kind, table_name=table_name)
    schema = SchemaStore(
        cast("ComponentKind", kind),
        schema_store(component).declaration,
        lambda: held[0],
        dsn=FAKE_DSN,
        run_migrations=run_migrations,
    )
    schema.link.query_timeout = query_timeout
    return stores[kind](schema, component.columns)


def catalog_text(schema: TableSchema, steps: int) -> str:
    """
    Return what the catalog query answers once ``steps`` steps of ``schema`` ran.

    Args:
        schema: The table's description.
        steps: How many of its steps ran; ``0`` is a table that is missing.

    Returns:
        The JSON text of the query's one column, as ``CatalogState.from_json``
        reads it.
    """
    done = schema.steps[:steps]
    created = {name for step in done for name in step.objects.columns}
    return json.dumps(
        {
            "tables": [
                {
                    "name": schema.name,
                    "relkind": "r" if done else None,
                    "columns": {
                        column.name: _catalog_type(column)
                        for column in schema.columns
                        if column.name in created
                    }
                    if done
                    else None,
                    "not_null": None,
                    "indexes": [
                        {
                            "name": index.name,
                            "relkind": "i",
                            "on_table": True,
                            "valid": True,
                            "method": index.method,
                            "columns": list(index.columns),
                            "unique": False,
                            "partial": False,
                        }
                        for step in done
                        for index in step.objects.indexes
                    ],
                },
            ],
        },
    )


class FakeConnection:
    """One connection that records every call and answers as it is told."""

    def __init__(self) -> None:
        self.calls: list[Call] = []
        self.kinds: list[str] = []
        self.transactions = 0
        self.aborts = 0
        self.rows: list[Row] = []
        self.answer: Optional[Answer] = None
        self.error: Optional[BaseException] = None
        self.delay = 0.0
        self.hang = False
        self._woken: Optional[asyncio.Event] = None

    def _record(self, kind: str, text: str, binds: Sequence[object]) -> None:
        self.kinds.append(kind)
        self.calls.append((text, tuple(binds)))

    async def fetch(self, statement: Statement, params: Sequence[object]) -> list[Row]:
        """Record the call, then hang, fail or answer as told."""
        self._record("fetch", statement.text, params)
        if self.hang:
            self._woken = asyncio.Event()
            await self._woken.wait()
            msg = "aborted"
            raise ConnectionError(msg)
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.error is not None:
            raise self.error
        if self.answer is not None:
            return self.answer(statement, tuple(params))
        return [dict(row) for row in self.rows]

    async def execute(self, statement: Statement, params: Sequence[object]) -> None:
        """Record the call; fail when told."""
        self._record("execute", statement.text, params)
        if self.error is not None:
            raise self.error

    async def run_script(self, script: Script) -> None:
        """Record the call; fail when told."""
        self._record("script", script.text, ())
        if self.error is not None:
            raise self.error

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[FakeConnection, None]:
        """Count the transaction and lend this connection inside it."""
        self.transactions += 1
        yield self

    async def abort(self) -> None:
        """Count the abort and wake a fetch that hangs."""
        self.aborts += 1
        if self._woken is not None:
            self._woken.set()


class FakeListener:
    """A listener that records its start and stop in a shared log."""

    def __init__(self, events: list[str], channel: Any, handle: FakeHandle) -> None:
        self.events = events
        self.channel = channel
        self.handle = handle
        self.fail_start: Optional[BaseException] = None
        self.stopped = 0

    async def start(self) -> None:
        """Record the start, or fail as told or because the handle was let go."""
        self.events.append("listen.on_startup")
        if self.fail_start is not None:
            raise self.fail_start
        if self.handle.holders == 0:
            # What a real listener says of a handle that was forgotten.
            raise DatabaseConnectionError(NOT_OPEN)

    async def stop(self, *, timeout: Optional[float]) -> None:
        """Record the stop."""
        self.stopped += 1
        self.events.append("listen.on_shutdown")

    async def ping(self, *, timeout: Optional[float]) -> None:
        """Answer the probe."""

    async def receive(self, *, idle: float) -> AsyncIterator[Optional[str]]:
        """Never used: no test of the fake reads a payload."""
        raise NotImplementedError
        yield None


class FakeHandle:
    """
    What lends the connection; it records the wait of each lend.

    It counts its holders as a real handle does: the pool is closed when the
    last one lets go, which the log records as ``pool.closed``.
    """

    def __init__(
        self,
        connection: FakeConnection,
        events: Optional[list[str]] = None,
    ) -> None:
        self.lent = connection
        self.timeouts: list[Optional[float]] = []
        # What the codec and the lend did, in order, to tell a value encoded
        # before the lend from one encoded inside it.
        self.events: list[str] = [] if events is None else events
        self.enter_error: Optional[BaseException] = None
        self.exit_error: Optional[BaseException] = None
        self.holders = 0
        self.opened = 0
        self.releases: list[Optional[float]] = []
        self.listeners: list[FakeListener] = []
        self.listen_error: Optional[BaseException] = None

    async def open(self) -> None:
        """Count an open."""
        self.opened += 1

    def listener(self, channel: Any) -> FakeListener:
        """Build the listener of ``channel``, which fails as ``listen_error`` says."""
        listener = FakeListener(self.events, channel, self)
        listener.fail_start = self.listen_error
        self.listeners.append(listener)
        return listener

    async def release(self, *, timeout: Optional[float]) -> None:
        """Give one holder back; the last one closes the pool."""
        self.releases.append(timeout)
        self.holders -= 1
        if self.holders == 0:
            self.events.append("pool.closed")

    @asynccontextmanager
    async def connection(
        self,
        *,
        timeout: Optional[float],
    ) -> AsyncGenerator[FakeConnection, None]:
        """Record the wait, lend the connection and fail on the way in or out."""
        self.timeouts.append(timeout)
        if self.enter_error is not None:
            raise self.enter_error
        self.events.append("lend")
        try:
            yield self.lent
        finally:
            self.events.append("release")
        if self.exit_error is not None:
            raise self.exit_error


class FakePort:
    """
    A driver of the port with one handle that lends one connection.

    It encodes and decodes as the asyncpg and psycopg adapters do, and its
    ``abort`` is settable.

    ``lease_follows_query_timeout`` and ``encodes_before_lend`` are the two
    internal traits the stores read of a driver, as an adapter's class
    attributes; a test sets them on the instance.
    """

    name = "fake"

    def __init__(
        self,
        *,
        abort: bool = True,
        events: Optional[list[str]] = None,
        **options: Any,
    ) -> None:
        self.capabilities = Capabilities(abort=abort)
        self.options = options
        self.events: list[str] = [] if events is None else events
        self.encode_error: Optional[BaseException] = None
        self.connection_: FakeConnection = FakeConnection()
        self.handle = FakeHandle(self.connection_, self.events)
        self.acquired: list[Any] = []
        self.lease_follows_query_timeout = False
        self.encodes_before_lend = False

    def encode(self, value: object, type_: ParamType) -> object:
        """Encode as the asyncpg and psycopg adapters do, or fail when told."""
        self.events.append("encode")
        if self.encode_error is not None:
            raise self.encode_error
        return encode_value(value, type_)

    def decode(self, value: object, type_: ParamType) -> object:
        """Decode as the asyncpg and psycopg adapters do."""
        return decode_value(value, type_)

    def acquire(self, dsn_source: Union[str, Callable[[], str]]) -> FakeHandle:
        """Record the source and give the one handle, with one more holder."""
        self.acquired.append(dsn_source)
        self.handle.holders += 1
        return self.handle


@port_facade
class FakeFacade(PortQueryFacade[Any]):
    """A query driver on the port whose own data methods only record."""

    def __init__(
        self,
        kind: str = "result_backend",
        table_name: str = "jobs",
        *,
        run_migrations: bool = False,
        with_kind: bool = True,
        abort: bool = True,
        query_timeout: Optional[float] = QUERY_TIMEOUT,
        lease_timeout: Optional[float] = LEASE_TIMEOUT,
        encode_before_lend: bool = True,
    ) -> None:
        # The declaration a component of this kind hands its driver.
        component = build_component(kind, table_name=table_name)
        declared = schema_store(component).declaration
        super().__init__(
            component.dsn,
            declared.table,
            declared.columns,
            declared.primary_key,
            declared.created_at,
            declared.index_columns,
            run_migrations,
        )
        self.steps = declared.steps
        self.kind = kind
        self.component_kind = cast("ComponentKind", kind) if with_kind else None
        self.query_timeout = query_timeout
        self._lease_timeout = lease_timeout
        self._encode_before_lend = encode_before_lend
        self.events: list[str] = []
        self.port = FakePort(abort=abort, events=self.events)
        self.connection_: FakeConnection = FakeConnection()
        self.handle = FakeHandle(self.connection_, self.events)
        # The columns the component of this kind hands its store.
        self.component_table: Any = component.columns
        self.handle_calls = 0
        self.data_calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.session_calls: list[Call] = []
        self.row: Optional[dict[str, Any]] = None
        self.opened_pool: Optional[object] = None
        self.shutdowns = 0

    def _new_port(self) -> Any:
        """Never used: ``port_handle`` hands out the stand-in handle."""
        raise NotImplementedError

    @property
    def port_lease_timeout(self) -> Optional[float]:
        """The wait a lend is given, which a test sets apart from the query's."""
        return self._lease_timeout

    @property
    def port_encodes_before_lend(self) -> bool:
        """Whether this facade's own ``select`` shapes its values before the lend."""
        return self._encode_before_lend

    @property
    def pool(self) -> Optional[object]:
        """What a test says is open: ``None`` until it sets ``opened_pool``."""
        return self.opened_pool

    async def port_handle(self) -> tuple[Any, Any]:
        """Count the call and return the handle and the codec."""
        self.handle_calls += 1
        return self.handle, self.port

    def _data(self, name: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> None:
        self.data_calls.append((name, args, kwargs))

    @override
    async def __aenter__(self) -> Any:
        return self

    @override
    async def __aexit__(self, *exc_info: object) -> None:
        return None

    @override
    async def insert(self, *args: Any, **kwargs: Any) -> Any:
        self._data("insert", args, kwargs)

    @override
    async def insert_or_update(self, *args: Any, **kwargs: Any) -> Any:
        self._data("insert_or_update", args, kwargs)

    @override
    async def delete(self, *args: Any, **kwargs: Any) -> Any:
        self._data("delete", args, kwargs)

    @override
    async def fetch_row(self, query: str, *values: Any) -> Optional[dict[str, Any]]:
        self._data("fetch_row", (query, *values), {})
        return self.row

    @override
    async def delete_by_date(self, *args: Any, **kwargs: Any) -> Any:
        self._data("delete_by_date", args, kwargs)

    @override
    async def select(self, *args: Any, **kwargs: Any) -> Any:
        self._data("select", args, kwargs)
        return []

    @override
    async def exists(self, *args: Any, **kwargs: Any) -> Any:
        self._data("exists", args, kwargs)
        return False

    @override
    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        self._data("execute", args, kwargs)

    @asynccontextmanager
    async def _session(self) -> AsyncGenerator[Session, None]:
        async def fetch_value(query: str, *values: Any) -> Any:
            self.session_calls.append((query, values))

        async def execute(query: str, *values: Any) -> Any:
            self.session_calls.append((query, values))

        yield Session(fetch_value=fetch_value, execute=execute)

    @override
    async def on_shutdown(self) -> None:
        self.shutdowns += 1
