"""
The psqlpy facades: a query driver and a listen driver on the port handle.

Both are thin: the pool, the dedicated ``LISTEN`` pool and every error that
names the connection string come from the adapter in
``taskiq_postgresql.drivers._psqlpy_port``, through the handle of the port
(``taskiq_postgresql.core.port.handle``). What stays here is the surface the
components and the tests use: ``async with driver``, ``driver.pool``,
``driver.connection()`` over the native connection, the query methods and the
listen driver's iterator.
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import date, datetime
from functools import partial
from math import inf
from types import TracebackType
from typing import Any, Optional, Sequence, Union

from psqlpy import Connection, ConnectionPool, Listener, Transaction
from typing_extensions import Self

from taskiq_postgresql.abc.driver import ListenDriver, QueryDriver
from taskiq_postgresql.core.port.errors import LISTEN_NOT_OPEN
from taskiq_postgresql.core.port.facade import port_facade, port_of
from taskiq_postgresql.core.port.handle import NOT_OPEN, HandleBase
from taskiq_postgresql.core.port.health import notifications
from taskiq_postgresql.core.port.protocol import Driver
from taskiq_postgresql.core.sql.catalog import (
    AddedIndex,
    Column,
)
from taskiq_postgresql.core.sql.identifier import Identifier
from taskiq_postgresql.core.stores.startup import Session, start_driver, start_port
from taskiq_postgresql.drivers import _psqlpy_port
from taskiq_postgresql.drivers._facade import HandleHold, ListenHold
from taskiq_postgresql.drivers._params import column_bind_type
from taskiq_postgresql.drivers._psqlpy_port import encode_psqlpy_value
from taskiq_postgresql.exceptions import DatabaseConnectionError

# encode_psqlpy_value is listed because the tests of the parameter shaping
# import it from here, where it was defined before the adapter took it over.
__all__ = [
    "PsqlpyDriver",
    "PsqlpyListenDriver",
    "encode_psqlpy_params",
    "encode_psqlpy_value",
]


def encode_psqlpy_params(
    columns: Sequence[Column],
    values: Optional[Sequence[Any]],
) -> list[Any]:
    """
    Shape bind parameters for psqlpy.

    A value bound to a ``JSONB`` column is wrapped in psqlpy's ``JSONB`` (JSON
    text is parsed first) and a value bound to a ``UUID`` column becomes a
    ``uuid.UUID``; every other value is passed through unchanged. psqlpy does
    not convert these on its own, so the shaping has to happen before the call.

    Args:
        columns: the columns the values are bound to, in order.
        values: the values to bind, or ``None``.

    Returns:
        The values to send with the query; an empty list when ``values`` is
        ``None``.

    Raises:
        ValueError: if ``columns`` and ``values`` differ in length.
    """
    if values is None:
        return []

    new_values = [*values]

    for index, (column, value) in enumerate(zip(columns, values, strict=True)):
        type_ = column_bind_type(column)
        if type_ is not None:
            new_values[index] = encode_psqlpy_value(value, type_)

    return new_values


async def _fetch_value(transaction: Transaction, query: str, *values: Any) -> Any:
    """Return the first column of the first row of ``query``, or ``None``."""
    return await transaction.fetch_val(query, list(values) or None)


async def _execute(transaction: Transaction, query: str, *values: Any) -> None:
    """Run a statement with ``values``, or, without values, a whole script."""
    if values:
        await transaction.execute(query, list(values))
    else:
        # execute() prepares its query, which takes one statement only.
        await transaction.execute_batch(query)


@port_facade
class PsqlpyDriver(QueryDriver):
    """Psqlpy backend."""

    def __init__(
        self,
        connection_string: str,
        table_name: Union[str, Identifier],
        columns: Sequence[Column],
        primary_key: Column,
        created_at: Optional[Column] = None,
        index_columns: Optional[Sequence[Column]] = None,
        run_migrations: bool = False,
        added_columns: Sequence[Column] = (),
        added_indexes: Sequence[AddedIndex] = (),
        **connection_kwargs: Any,
    ) -> None:
        """Initialize the backend."""
        super().__init__(
            connection_string,
            table_name,
            columns,
            primary_key,
            created_at,
            index_columns,
            run_migrations,
            added_columns,
            added_indexes,
            **connection_kwargs,
        )
        # Kept once: a bound method is a new object at every read, and a
        # handle tells two sources apart by identity.
        self._dsn_source = self._read_connection_string
        self._hold = HandleHold(self._new_port, self._dsn_source)

    def _read_connection_string(self) -> str:
        """Return the connection string; the handle reads it when it opens."""
        return self.connection_string

    def _new_port(self) -> _psqlpy_port.PsqlpyPortDriver:
        # The options as they are now, not as they were when the driver was built.
        return _psqlpy_port.PsqlpyPortDriver(**self.connection_kwargs)

    @property
    def pool(self) -> Optional[ConnectionPool]:
        """The psqlpy pool, or ``None`` while the driver holds none."""
        return self._hold.current_pool()

    @pool.setter
    def pool(self, value: Optional[ConnectionPool]) -> None:
        # Only to let go of the pool without closing it.
        if value is not None:
            msg = "pool can only be set to None, which forgets it"
            raise TypeError(msg)
        self._hold.forget()

    @asynccontextmanager
    async def connection(self) -> AsyncGenerator[Connection, None]:
        """
        Borrow a connection from the pool for the duration of the block.

        Every error raised inside the block is re-raised as
        ``DatabaseConnectionError``, so callers handle one exception type
        whatever the driver; its text holds neither the connection string nor
        its password. The pool only exists after ``async with driver``, so
        refusing here keeps a stray call from opening a pool nobody closes.

        Yields:
            A pooled psqlpy connection, released when the block ends.

        Raises:
            DatabaseConnectionError: if the pool is not open, or for any error
                raised while the connection is held.
        """
        handle = self._hold.handle
        if handle is None:
            raise DatabaseConnectionError(NOT_OPEN)
        failure: Optional[DatabaseConnectionError] = None
        try:
            # No deadline on the wait for a free connection: psqlpy's acquire
            # has none, and that is what this driver always did.
            async with handle.borrow(timeout=None) as connection:
                yield connection
        except DatabaseConnectionError:
            # Already one of ours, and redacted.
            raise
        except Exception as error:
            failure = self._hold.redacted(error)
        # Raised outside the except block. An error thrown into a generator
        # context manager is its context wherever it is raised, so the
        # converted error also drops it from its display.
        if failure is not None:
            raise failure from None

    async def __aenter__(self) -> Self:
        """Enter the context manager; the first entry makes the pool."""
        await self._hold.enter(self.query_timeout)
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        """Exit the context manager."""

    @property
    def port_lease_timeout(self) -> Optional[float]:
        """
        Seconds a lend of a connection may wait: none for psqlpy.

        Its pool has no wait of its own and the facade adds none, so a deadline
        here would be new; ``query_timeout`` bounds only the close.
        """
        return None

    async def port_handle(self) -> tuple[HandleBase[Any, Any], Driver]:
        """
        Open the handle as entering the driver does, and return it.

        Returns:
            The handle and the adapter that made it, which a store drives.
        """
        return await self._hold.enter(self.query_timeout)

    async def insert(
        self,
        columns: Sequence[Column],
        values: Sequence[Any],
        returning: Optional[Sequence[Column]] = None,
    ) -> Any:
        """Insert a row into a table."""
        async with self, self.connection() as connection:
            if returning:
                return await connection.fetch_val(
                    self.insert_query.make_query(columns, returning),
                    encode_psqlpy_params(columns, values),
                )

            await connection.execute(
                self.insert_query.make_query(columns, returning),
                encode_psqlpy_params(columns, values),
            )

            return None

    async def insert_or_update(
        self,
        columns: Sequence[Column],
        values: Sequence[Any],
        on_conflict_columns: Sequence[Column],
        on_conflict_update_columns: Sequence[Column],
        returning: Optional[Sequence[Column]] = None,
    ) -> Any:
        """Insert or update a row into a table."""
        async with self, self.connection() as connection:
            if returning:
                return await connection.fetch_val(
                    self.insert_or_update_query.make_query(
                        columns,
                        returning,
                        on_conflict_columns,
                        on_conflict_update_columns=on_conflict_update_columns,
                    ),
                    encode_psqlpy_params(columns, values),
                )

            await connection.execute(
                self.insert_or_update_query.make_query(
                    columns,
                    returning,
                    on_conflict_columns,
                    on_conflict_update_columns=on_conflict_update_columns,
                ),
                encode_psqlpy_params(columns, values),
            )

            return None

    async def delete(self, column: Column, value: Any) -> list[tuple[Any, ...]]:
        """Delete a row from a table."""
        async with self, self.connection() as connection:
            results = await connection.execute(
                self.delete_query.make_query(column),
                encode_psqlpy_params([column], [value]),
            )
            return results.result(as_tuple=True)

    async def fetch_row(self, query: str, *values: Any) -> Optional[dict[str, Any]]:
        """Return the first row of ``query``, see ``QueryDriver.fetch_row``."""
        async with self, self.connection() as connection:
            results = await connection.fetch(query, list(values))
            rows = results.result()
            return rows[0] if rows else None

    async def select(
        self,
        columns: Sequence[Column],
        where_columns: Optional[Sequence[Column]] = None,
        where_values: Optional[Sequence[Any]] = None,
        not_null: Sequence[Column] = (),
    ) -> list[dict[str, Any]]:
        """Select a row from a table."""
        parameters = encode_psqlpy_params(where_columns or (), where_values)
        async with self, self.connection() as connection:
            rows = await connection.execute(
                querystring=self.select_query.make_query(
                    columns,
                    where_columns,
                    not_null,
                ),
                parameters=parameters,
            )

            return rows.result()

    async def exists(self, id: Any, not_null: Sequence[Column] = ()) -> bool:
        """Check if a row exists in a table."""
        async with self, self.connection() as connection:
            results = await connection.fetch(
                self.exists_query.make_query(self.primary_key, not_null),
                encode_psqlpy_params([self.primary_key], [id]),
            )
            v = results.result()
            return len(v) == 1

    async def delete_by_date(
        self,
        from_date: Union[datetime, date],
        to_date: Optional[Union[datetime, date]] = None,
    ) -> list[tuple[Any, ...]]:
        """Delete a row from a table by date."""
        async with self, self.connection() as connection:
            results = await connection.execute(
                self.delete_by_date_query.make_query(self.created_at),
                (from_date, to_date),
            )
            return results.result(as_tuple=True)

    async def on_startup(self) -> None:
        """Check the table, or migrate it; see ``QueryDriver.on_startup``."""
        # The port path is for the exact class: a subclass or a data method
        # swapped in keeps going through the driver's own methods.
        if port_of(self) is self:
            await start_port(self)
        else:
            await start_driver(self, self._session)

    @asynccontextmanager
    async def _session(self) -> AsyncGenerator[Session, None]:
        """One pooled connection in one transaction, for ``start_driver``."""
        async with (
            self,
            self.connection() as connection,
            connection.transaction() as transaction,
        ):
            yield Session(
                fetch_value=partial(_fetch_value, transaction),
                execute=partial(_execute, transaction),
            )

    async def on_shutdown(self) -> None:
        """Close the pool, if the driver holds one; psqlpy closes it at once."""
        await self._hold.release(self.query_timeout)

    async def execute(self, query: str, *values: Any) -> list[dict[str, Any]]:
        """Execute a query."""
        async with self, self.connection() as connection:
            results = await connection.fetch(query, parameters=values)
            return results.result()


class PsqlpyListenDriver(ListenDriver):
    """Psqlpy listen driver."""

    def __init__(
        self,
        connection_string: str,
        channel_name: Union[str, Identifier],
        **connection_kwargs: Any,
    ) -> None:
        """Initialize the listen driver."""
        super().__init__(connection_string, channel_name, **connection_kwargs)
        # Kept once, see PsqlpyDriver.
        self._dsn_source = self._read_connection_string
        self._hold = ListenHold(self._new_port, self._dsn_source)

    def _read_connection_string(self) -> str:
        """Return the connection string; the handle reads it when it opens."""
        return self.connection_string

    def _new_port(self) -> _psqlpy_port.PsqlpyPortDriver:
        # The options and the deadline as they are now, not as they were when
        # the driver was built.
        return _psqlpy_port.PsqlpyPortDriver(
            listen_options=dict(self.connection_kwargs),
            listen_probe_timeout=self.query_timeout,
        )

    @property
    def connection(self) -> Optional[ConnectionPool]:
        """The pool of the connection that listens, or ``None`` while it is not open."""
        return self._hold.native_connection()

    @property
    def listener(self) -> Optional[Listener]:
        """The psqlpy listener, or ``None`` while it is not open."""
        # An attribute of the adapter's listener, outside the Listener protocol.
        return getattr(self._hold.listener, "native_listener", None)

    async def on_startup(self) -> None:
        """Open a pool and its listener, and start reading the listener."""
        await self._hold.start(self.channel, self.query_timeout)

    async def on_shutdown(self) -> None:
        """
        Stop reading, then shut the listener down and close its pool.

        Each step runs even if the one before failed on a dead connection, or
        was cancelled.
        """
        await self._hold.stop(self.query_timeout)

    async def __aiter__(self) -> AsyncGenerator[str, None]:
        """
        Yield each payload until the listener fails.

        Raises:
            DatabaseConnectionError: when the listener is not open, when the
                server ends the connection, or when it does not answer the
                health check run after ``health_check_interval`` seconds
                without a NOTIFY.
        """
        listener = self._hold.listener
        if listener is None:
            raise DatabaseConnectionError(LISTEN_NOT_OPEN)
        # None never checks; an interval that never ends says so to the listener.
        interval = self.health_check_interval
        async for payload in notifications(
            listener,
            interval=inf if interval is None else interval,
            timeout=self.query_timeout,
        ):
            yield payload
