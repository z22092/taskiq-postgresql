"""
The psycopg facades: a query driver and a listen driver on the port handle.

Both are thin: the pool, the dedicated ``LISTEN`` connection and every error
that names the connection string come from the adapter in
``taskiq_postgresql.drivers._psycopg_port``, through the handle of the port
(``taskiq_postgresql.core.port.handle``). What every driver shares
(``async with driver``, ``driver.pool``, the startup flow, the listen driver's
iterator) comes from ``taskiq_postgresql.drivers._facade``; what stays here is
``driver.connection()`` over the native connection and the query methods.
"""

from asyncio import TimeoutError as AsyncTimeoutError
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import date, datetime
from functools import partial
from typing import Any, Optional, Sequence, Union

from psycopg import AsyncConnection, AsyncCursor
from psycopg.rows import DictRow, TupleRow, dict_row
from psycopg_pool import AsyncConnectionPool

from taskiq_postgresql.core.port.deadlines import bounded
from taskiq_postgresql.core.port.errors import redacting
from taskiq_postgresql.core.port.facade import port_facade
from taskiq_postgresql.core.port.handle import NOT_OPEN
from taskiq_postgresql.core.sql.catalog import (
    Column,
)
from taskiq_postgresql.core.stores.startup import Session
from taskiq_postgresql.drivers import _psycopg_port
from taskiq_postgresql.drivers._facade import PortListenFacade, PortQueryFacade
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
class PsycopgDriver(PortQueryFacade[AsyncConnectionPool]):
    """Psycopg backend."""

    def _new_port(self) -> _psycopg_port.PsycopgPortDriver:
        # The options as they are now, not as they were when the driver was built.
        return _psycopg_port.PsycopgPortDriver(**self.connection_kwargs)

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
        # No wait of the facade's own: the pool's ``timeout`` option
        # (30 s by default) bounds it, as it always did. A query that got no
        # answer, see fetch_row(), is no failure of the connection.
        async with (
            redacting(self._hold.redacted, (AsyncTimeoutError,)),
            handle.borrow(timeout=None) as connection,
        ):
            yield connection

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

    @asynccontextmanager
    async def _session(self) -> AsyncGenerator[Session, None]:
        """One pooled connection in one transaction, for ``start_driver``."""
        async with self, self.connection() as connection, connection.transaction():
            yield Session(
                fetch_value=partial(_fetch_value, connection),
                execute=partial(_execute, connection),
            )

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


class PsycopgListenDriver(PortListenFacade):
    """Psycopg listen driver."""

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
