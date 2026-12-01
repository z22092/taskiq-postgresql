"""
The asyncpg facades: a query driver and a listen driver on the port handle.

Both are thin: the pool, the dedicated ``LISTEN`` connection and every error
that names the connection string come from the adapter in
``taskiq_postgresql.drivers._asyncpg_port``, through the handle of the port
(``taskiq_postgresql.core.port.handle``). What every driver shares
(``async with driver``, ``driver.pool``, the startup flow, the listen driver's
iterator) comes from ``taskiq_postgresql.drivers._facade``; what stays here is
``driver.connection()`` over the native connection and the query methods.
"""

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import date, datetime
from typing import Any, Optional, Sequence, Union

from asyncpg import Connection, Pool, connect, create_pool

from taskiq_postgresql.core.port.facade import port_facade
from taskiq_postgresql.core.port.handle import NOT_OPEN
from taskiq_postgresql.core.sql.catalog import (
    Column,
)
from taskiq_postgresql.core.stores.startup import Session
from taskiq_postgresql.drivers import _asyncpg_port
from taskiq_postgresql.drivers._facade import PortListenFacade, PortQueryFacade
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
class AsyncpgDriver(PortQueryFacade[Pool]):
    """Asyncpg backend."""

    def _new_port(self) -> _asyncpg_port.AsyncpgPortDriver:
        # The options as they are now, not as they were when the driver was built.
        return _asyncpg_port.AsyncpgPortDriver(**self.connection_kwargs)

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

    @property
    def port_lease_timeout(self) -> Optional[float]:
        """Seconds a lend may wait: ``query_timeout``, as ``connection()`` does."""
        return self.query_timeout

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

    @asynccontextmanager
    async def _session(self) -> AsyncGenerator[Session, None]:
        """One pooled connection in one transaction, for ``start_driver``."""
        async with self, self.connection() as connection, connection.transaction():
            yield Session(fetch_value=connection.fetchval, execute=connection.execute)

    async def execute(self, query: str, *values: Any) -> list[Any]:
        """Execute a query."""
        async with self, self.connection() as connection:
            return await connection.fetch(query, *values)


class AsyncpgListenDriver(PortListenFacade):
    """Asyncpg listen driver."""

    def _new_port(self) -> _asyncpg_port.AsyncpgPortDriver:
        # The options as they are now, not as they were when the driver was built.
        return _asyncpg_port.AsyncpgPortDriver(
            listen_options=dict(self.connection_kwargs),
        )

    @property
    def connection(self) -> Optional[Connection]:
        """The asyncpg connection that listens, or ``None`` while it is not open."""
        return self._hold.native_connection()
