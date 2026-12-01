"""
The psqlpy facades: a query driver and a listen driver on the port handle.

Both are thin: the pool, the dedicated ``LISTEN`` pool and every error that
names the connection string come from the adapter in
``taskiq_postgresql.drivers._psqlpy_port``, through the handle of the port
(``taskiq_postgresql.core.port.handle``). What every driver shares
(``async with driver``, ``driver.pool``, the startup flow, the listen driver's
iterator) comes from ``taskiq_postgresql.drivers._facade``; what stays here is
``driver.connection()`` over the native connection and the query methods.
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import date, datetime
from functools import partial
from typing import Any, Optional, Sequence, Union

from psqlpy import Connection, ConnectionPool, Listener, Transaction

from taskiq_postgresql.core.port.errors import redacting
from taskiq_postgresql.core.port.facade import port_facade
from taskiq_postgresql.core.port.handle import NOT_OPEN
from taskiq_postgresql.core.sql.catalog import (
    Column,
)
from taskiq_postgresql.core.stores.startup import Session
from taskiq_postgresql.drivers import _psqlpy_port
from taskiq_postgresql.drivers._facade import PortListenFacade, PortQueryFacade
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
class PsqlpyDriver(PortQueryFacade[ConnectionPool]):
    """Psqlpy backend."""

    def _new_port(self) -> _psqlpy_port.PsqlpyPortDriver:
        # The options as they are now, not as they were when the driver was built.
        return _psqlpy_port.PsqlpyPortDriver(**self.connection_kwargs)

    @property
    def port_encodes_before_lend(self) -> bool:
        """Whether ``select`` shapes its values before the lend: here it does."""
        return True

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
        # No deadline on the wait for a free connection: psqlpy's acquire has
        # none, and that is what this driver always did.
        async with (
            redacting(self._hold.redacted),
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

    async def execute(self, query: str, *values: Any) -> list[dict[str, Any]]:
        """Execute a query."""
        async with self, self.connection() as connection:
            results = await connection.fetch(query, parameters=values)
            return results.result()


class PsqlpyListenDriver(PortListenFacade):
    """Psqlpy listen driver."""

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
