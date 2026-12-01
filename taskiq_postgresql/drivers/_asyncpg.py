"""
The asyncpg facades: a query driver and a listen driver on the port handle.

Both are thin: the pool, the dedicated ``LISTEN`` connection and every error
that names the connection string come from the adapter in
``taskiq_postgresql.drivers._asyncpg_port``, through the handle of the port
(``taskiq_postgresql.core.port.handle``). What stays here is the surface the
components and the tests use: ``async with driver``, ``driver.pool``,
``driver.connection()`` over the native connection, the query methods and the
listen driver's iterator.
"""

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import date, datetime
from math import inf
from types import TracebackType
from typing import Any, Optional, Sequence, Union

from asyncpg import Connection, Pool, connect, create_pool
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
from taskiq_postgresql.drivers import _asyncpg_port
from taskiq_postgresql.drivers._facade import HandleHold, ListenHold
from taskiq_postgresql.drivers._params import encode_params
from taskiq_postgresql.exceptions import DatabaseConnectionError

# connect and create_pool are listed because the adapter looks them up on this
# module when it makes a connection or a pool, so a test that replaces them
# here replaces them for it.
__all__ = ["AsyncpgDriver", "AsyncpgListenDriver", "connect", "create_pool"]

logger = logging.getLogger(__name__)

# What fetch_row() holds until the query returns, None being a valid answer.
_NOT_FETCHED: Any = object()


@port_facade
class AsyncpgDriver(QueryDriver):
    """Asyncpg backend."""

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

    def _new_port(self) -> _asyncpg_port.AsyncpgPortDriver:
        # The options as they are now, not as they were when the driver was built.
        return _asyncpg_port.AsyncpgPortDriver(**self.connection_kwargs)

    @property
    def pool(self) -> Optional[Pool]:
        """The asyncpg pool, or ``None`` while the driver holds none."""
        return self._hold.current_pool()

    @pool.setter
    def pool(self, value: Optional[Pool]) -> None:
        # Only to let go of the pool without closing it, as the tests do after
        # they replaced the pool's factory with a stand-in.
        if value is not None:
            msg = "pool can only be set to None, which forgets it"
            raise TypeError(msg)
        self._hold.forget()

    @asynccontextmanager
    async def connection(self) -> AsyncGenerator[Connection, None]:
        """
        Borrow a connection from the pool for the duration of the block.

        The pool only exists after ``async with driver``, so the query methods
        enter that first; refusing here keeps a stray call from opening a pool
        nobody closes.

        Yields:
            A pooled asyncpg connection, released when the block ends.

        Raises:
            DatabaseConnectionError: if the pool is not open.
            asyncio.TimeoutError: if no connection is free within
                ``query_timeout``.
        """
        handle = self._hold.handle
        if handle is None:
            raise DatabaseConnectionError(NOT_OPEN)
        # The acquire timeout is also the budget asyncpg gives a cancelled
        # query to finish before it terminates the connection; without one, a
        # connection that never answers keeps the release, and its caller,
        # waiting for good.
        async with handle.borrow(timeout=self.query_timeout) as connection:
            yield connection

    async def __aenter__(self) -> Self:
        """Enter the context manager; the first entry opens the pool."""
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
        """Seconds a lend may wait: ``query_timeout``, as ``connection()`` does."""
        return self.query_timeout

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
            return await connection.fetchval(
                self.insert_query.make_query(columns, returning),
                *encode_params(columns, values),
            )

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
            return (
                await connection.fetchval(
                    self.insert_or_update_query.make_query(
                        columns,
                        returning,
                        on_conflict_columns,
                        on_conflict_update_columns=on_conflict_update_columns,
                    ),
                    *encode_params(columns, values),
                ),
            )

    async def delete(self, column: Column, value: Any) -> str:
        """Delete a row from a table."""
        async with self, self.connection() as connection:
            return await connection.execute(
                self.delete_query.make_query(column),
                value,
            )

    async def fetch_row(self, query: str, *values: Any) -> Optional[dict[str, Any]]:
        """Return the first row of ``query``, see ``QueryDriver.fetch_row``."""
        row: Any = _NOT_FETCHED
        try:
            async with self, self.connection() as connection:
                row = await connection.fetchrow(
                    query,
                    *values,
                    timeout=self.query_timeout,
                )
        except Exception as error:
            if row is _NOT_FETCHED:
                raise
            # The query is done, a claim's DELETE included: raising would lose
            # the row it returned. asyncpg has already dropped the connection.
            logger.warning(
                "Releasing a connection to the pool failed after its query (%r)",
                error,
            )
        return None if row is None else dict(row)

    async def select(
        self,
        columns: Sequence[Column],
        where_columns: Optional[Sequence[Column]] = None,
        where_values: Optional[Sequence[Any]] = None,
        not_null: Sequence[Column] = (),
    ) -> list[dict[str, Any]]:
        """Select a row from a table."""
        async with self, self.connection() as connection:
            rows = await connection.fetch(
                self.select_query.make_query(columns, where_columns, not_null),
                *encode_params(where_columns, where_values or ()),
            )

            return [
                {column.name: row[column.name] for column in columns} for row in rows
            ]

    async def exists(self, id: Any, not_null: Sequence[Column] = ()) -> bool:
        """Check if a row exists in a table."""
        async with self, self.connection() as connection:
            found = await connection.fetchval(
                self.exists_query.make_query(self.primary_key, not_null),
                id,
            )
            # The query selects the constant 1, or no row at all.
            return found is not None

    async def delete_by_date(
        self,
        from_date: Union[datetime, date],
        to_date: Optional[Union[datetime, date]] = None,
    ) -> str:
        """Delete a row from a table by date."""
        async with self, self.connection() as connection:
            return await connection.execute(
                self.delete_by_date_query.make_query(self.created_at),
                from_date,
                to_date,
            )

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
            yield Session(fetch_value=connection.fetchval, execute=connection.execute)

    async def on_shutdown(self) -> None:
        """
        Close the pool; by force once ``query_timeout`` runs out.

        Nothing to close when no query created the pool yet, or after a
        previous shutdown.
        """
        await self._hold.release(self.query_timeout)

    async def execute(self, query: str, *values: Any) -> list[Any]:
        """Execute a query."""
        async with self, self.connection() as connection:
            return await connection.fetch(query, *values)


class AsyncpgListenDriver(ListenDriver):
    """Asyncpg listen driver."""

    def __init__(
        self,
        connection_string: str,
        channel_name: Union[str, Identifier],
        **connection_kwargs: Any,
    ) -> None:
        """Initialize the listen driver."""
        # The base class folds the name: LISTEN is sent with the folded one, so
        # only that one receives the NOTIFY.
        super().__init__(connection_string, channel_name, **connection_kwargs)
        # Kept once, see AsyncpgDriver.
        self._dsn_source = self._read_connection_string
        self._hold = ListenHold(self._new_port, self._dsn_source)

    def _read_connection_string(self) -> str:
        """Return the connection string; the handle reads it when it opens."""
        return self.connection_string

    def _new_port(self) -> _asyncpg_port.AsyncpgPortDriver:
        # The options as they are now, not as they were when the driver was built.
        return _asyncpg_port.AsyncpgPortDriver(
            listen_options=dict(self.connection_kwargs),
        )

    @property
    def connection(self) -> Optional[Connection]:
        """The asyncpg connection that listens, or ``None`` while it is not open."""
        return self._hold.native_connection()

    async def on_startup(self) -> None:
        """Connect and ``LISTEN``; see ``ListenDriver.on_startup``."""
        await self._hold.start(self.channel, self.query_timeout)

    async def on_shutdown(self) -> None:
        """
        Close the connection; by force once ``query_timeout`` runs out.

        Nothing to do when it never opened or is already closed. Closing ends
        the LISTEN on the server, so there is no UNLISTEN round trip first.
        """
        await self._hold.stop(self.query_timeout)

    async def __aiter__(self) -> AsyncGenerator[str, None]:
        """
        Yield each payload until the connection closes or fails a health check.

        Raises:
            DatabaseConnectionError: if the connection is not open, was closed,
                or does not answer the health check, run after
                ``health_check_interval`` seconds without a NOTIFY.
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
