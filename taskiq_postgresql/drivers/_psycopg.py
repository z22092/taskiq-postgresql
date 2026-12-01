"""
The psycopg facades: a query driver and a listen driver on the port handle.

Both are thin: the pool, the dedicated ``LISTEN`` connection and every error
that names the connection string come from the adapter in
``taskiq_postgresql.drivers._psycopg_port``, through the handle of the port
(``taskiq_postgresql.core.port.handle``). What stays here is the surface the
components and the tests use: ``async with driver``, ``driver.pool``,
``driver.connection()`` over the native connection, the query methods and the
listen driver's iterator.
"""

from asyncio import TimeoutError as AsyncTimeoutError
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import date, datetime
from functools import partial
from math import inf
from types import TracebackType
from typing import Any, Optional, Sequence, Union

from psycopg import AsyncConnection, AsyncCursor
from psycopg.rows import DictRow, TupleRow, dict_row
from psycopg_pool import AsyncConnectionPool
from typing_extensions import Self

from taskiq_postgresql.abc.driver import ListenDriver, QueryDriver
from taskiq_postgresql.core.port.deadlines import bounded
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
from taskiq_postgresql.drivers import _psycopg_port
from taskiq_postgresql.drivers._facade import HandleHold, ListenHold
from taskiq_postgresql.drivers._params import encode_params
from taskiq_postgresql.drivers._psycopg_port import sql
from taskiq_postgresql.exceptions import DatabaseConnectionError

__all__ = ["PsycopgDriver", "PsycopgListenDriver"]


async def _fetch_value(
    connection: AsyncConnection[TupleRow],
    query: str,
    *values: Any,
) -> Any:
    """Return the first column of the first row of ``query``, or ``None``."""
    # No parameters at all without values, so a script runs as one query.
    cursor = await connection.execute(sql(query), params=values or None)
    row = await cursor.fetchone()
    return None if row is None else row[0]


async def _execute(
    connection: AsyncConnection[TupleRow],
    query: str,
    *values: Any,
) -> None:
    """Run a statement with ``values``, or, without values, a whole script."""
    await connection.execute(sql(query), params=values or None)


@port_facade
class PsycopgDriver(QueryDriver):
    """Psycopg backend."""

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

    def _new_port(self) -> _psycopg_port.PsycopgPortDriver:
        # The options as they are now, not as they were when the driver was built.
        return _psycopg_port.PsycopgPortDriver(**self.connection_kwargs)

    @property
    def pool(self) -> Optional[AsyncConnectionPool]:
        """The psycopg pool, or ``None`` while the driver holds none."""
        return self._hold.current_pool()

    @pool.setter
    def pool(self, value: Optional[AsyncConnectionPool]) -> None:
        # Only to let go of the pool without closing it.
        if value is not None:
            msg = "pool can only be set to None, which forgets it"
            raise TypeError(msg)
        self._hold.forget()

    def _handle(self) -> _psycopg_port.PsycopgHandle:
        handle = self._hold.handle
        if not isinstance(handle, _psycopg_port.PsycopgHandle):
            raise DatabaseConnectionError(NOT_OPEN)
        return handle

    @asynccontextmanager
    async def connection(self) -> AsyncGenerator[AsyncConnection[TupleRow], None]:
        """
        Borrow a connection from the pool for the duration of the block.

        The pool is made when the driver is entered and opened here on first
        use, so building a driver never connects. Every error raised inside
        the block is re-raised as ``DatabaseConnectionError``, so callers
        handle one exception type whatever the driver; its text holds neither
        the connection string nor its password.

        Yields:
            A pooled psycopg connection, returned when the block ends.

        Raises:
            DatabaseConnectionError: if the pool object does not exist yet
                (enter ``async with driver`` first), or for any error raised
                while the connection is held.
            asyncio.TimeoutError: if a query got no answer within
                ``query_timeout``, see ``fetch_row``.
        """
        handle = self._handle()
        failure: Optional[DatabaseConnectionError] = None
        try:
            # No wait of the facade's own: the pool's ``timeout`` option
            # (30 s by default) bounds it, as it always did.
            async with handle.borrow(timeout=None) as connection:
                yield connection
        except (AsyncTimeoutError, DatabaseConnectionError):
            # A query that got no answer, see fetch_row(); or an error that
            # is already one of ours, and redacted.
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
        Seconds a lend may wait: none, as ``connection()`` asks for none.

        The pool's own ``timeout`` option applies; ``query_timeout`` bounds
        only the close and the queries.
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
            cursor: AsyncCursor[TupleRow] = await connection.execute(
                sql(self.insert_query.make_query(columns, returning)),
                params=encode_params(columns, values),
            )

            if cursor.rownumber is not None:
                value = await cursor.fetchone()
                if value is not None:
                    return next(iter(value))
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
            cursor: AsyncCursor[TupleRow] = await connection.execute(
                sql(
                    self.insert_or_update_query.make_query(
                        columns,
                        returning,
                        on_conflict_columns,
                        on_conflict_update_columns=on_conflict_update_columns,
                    ),
                ),
                params=encode_params(columns, values),
            )

            if cursor.rownumber is not None:
                value = await cursor.fetchone()
                if value is not None:
                    return next(iter(value))
            return None

    async def delete(self, column: Column, value: Any) -> Any:
        """Delete a row from a table."""
        async with self, self.connection() as connection:
            cursor: AsyncCursor[TupleRow] = await connection.execute(
                sql(self.delete_query.make_query(column)),
                params=encode_params([column], [value]),
            )

            if cursor.rownumber is not None:
                data = await cursor.fetchone()
                if data is not None:
                    return next(iter(value))
            return None

    async def fetch_row(self, query: str, *values: Any) -> Optional[dict[str, Any]]:
        """Return the first row of ``query``, see ``QueryDriver.fetch_row``."""
        async with self, self.connection() as connection:
            # Cancelling the query instead makes psycopg try to cancel it on
            # the server and then wait for its result, with no deadline up to
            # psycopg 3.3.4: on a connection that never answers, forever. The
            # abort shuts the socket down to end that wait, and the handle
            # closes the connection when the borrow ends.
            return await bounded(
                self._fetch_row(connection, query, values),
                self.query_timeout,
                self._abort(connection),
            )

    def _abort(
        self, connection: AsyncConnection[TupleRow]
    ) -> Callable[[], Awaitable[None]]:
        handle = self._handle()

        async def abort() -> None:
            await handle.abort(connection)

        return abort

    @staticmethod
    async def _fetch_row(
        connection: AsyncConnection[TupleRow],
        query: str,
        values: Sequence[Any],
    ) -> Optional[dict[str, Any]]:
        cursor = connection.cursor(row_factory=dict_row)
        cursor = await cursor.execute(sql(query), params=values)
        # A statement without a result set, such as one with no RETURNING.
        row = None if cursor.rownumber is None else await cursor.fetchone()
        # Here, within the caller's bound: the pool would commit on its way
        # out too, but without a limit on the wait for the server's answer.
        await connection.commit()
        return row

    async def select(
        self,
        columns: Sequence[Column],
        where_columns: Optional[Sequence[Column]] = None,
        where_values: Optional[Sequence[Any]] = None,
        not_null: Sequence[Column] = (),
    ) -> list[dict[str, Any]]:
        """Select a row from a table."""
        async with self, self.connection() as connection:
            cursor = connection.cursor(row_factory=dict_row)
            cursor: AsyncCursor[DictRow] = await cursor.execute(
                sql(self.select_query.make_query(columns, where_columns, not_null)),
                params=encode_params(where_columns, where_values),
            )

            if cursor.rownumber is not None:
                return await cursor.fetchall()
            return []

    async def exists(self, id: Any, not_null: Sequence[Column] = ()) -> bool:
        """Check if a row exists in a table."""
        async with self, self.connection() as connection:
            cursor: AsyncCursor[TupleRow] = await connection.execute(
                sql(
                    self.exists_query.make_query(self.primary_key, not_null),
                ),
                params=encode_params([self.primary_key], [id]),
            )

            if cursor.rownumber is not None:
                value = await cursor.fetchone()
                if value is not None:
                    return bool(next(iter(value)))
            return False

    async def delete_by_date(
        self,
        from_date: Union[datetime, date],
        to_date: Optional[Union[datetime, date]] = None,
    ) -> Any:
        """Delete a row from a table by date."""
        async with self, self.connection() as connection:
            cursor: AsyncCursor[TupleRow] = await connection.execute(
                sql(self.delete_by_date_query.make_query(self.created_at)),
                params=encode_params(
                    [self.created_at, self.created_at],
                    [from_date, to_date],
                ),
            )

            if cursor.rownumber is not None:
                value = await cursor.fetchone()
                if value is not None:
                    return next(iter(value))
            return None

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
        async with self, self.connection() as connection, connection.transaction():
            yield Session(
                fetch_value=partial(_fetch_value, connection),
                execute=partial(_execute, connection),
            )

    async def on_shutdown(self) -> None:
        """
        Close the pool, if a query created it.

        psycopg_pool bounds the close itself, by ``query_timeout`` when it is
        set and 5 s otherwise, and discards a connection that broke.
        """
        await self._hold.release(self.query_timeout)

    async def execute(self, query: str, *values: Any) -> list[Any]:
        """Execute a query."""
        async with self, self.connection() as connection:
            cursor: AsyncCursor[TupleRow] = await connection.execute(
                sql(query),
                params=values,
            )

            if cursor.rownumber is not None:
                return await cursor.fetchall()
            return []


class PsycopgListenDriver(ListenDriver):
    """Psycopg listen driver."""

    def __init__(
        self,
        connection_string: str,
        channel_name: Union[str, Identifier],
        **connection_kwargs: Any,
    ) -> None:
        """Initialize the listen driver."""
        super().__init__(connection_string, channel_name, **connection_kwargs)
        # Kept once, see PsycopgDriver.
        self._dsn_source = self._read_connection_string
        self._hold = ListenHold(self._new_port, self._dsn_source)

    def _read_connection_string(self) -> str:
        """Return the connection string; the handle reads it when it opens."""
        return self.connection_string

    def _new_port(self) -> _psycopg_port.PsycopgPortDriver:
        # The options and the deadline as they are now, not as they were when
        # the driver was built.
        return _psycopg_port.PsycopgPortDriver(
            listen_options=dict(self.connection_kwargs),
            listen_probe_timeout=self.query_timeout,
        )

    @property
    def connection(self) -> Optional[AsyncConnection[TupleRow]]:
        """The psycopg connection that listens, or ``None`` while it is not open."""
        return self._hold.native_connection()

    async def on_startup(self) -> None:
        """Connect and LISTEN on the channel."""
        await self._hold.start(self.channel, self.query_timeout)

    async def on_shutdown(self) -> None:
        """Close the connection; psycopg does not wait on the socket to do it."""
        await self._hold.stop(self.query_timeout)

    async def __aiter__(self) -> AsyncGenerator[str, None]:
        """
        Yield each payload until the connection fails.

        Reads in rounds of ``health_check_interval`` seconds and checks the
        connection between two rounds. A NOTIFY that arrives during the check
        waits in psycopg's backlog and comes out first in the next round, which
        only works without a notify handler on the connection.

        Raises:
            DatabaseConnectionError: when the connection is not open, was
                closed or lost, or does not answer the health check.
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
