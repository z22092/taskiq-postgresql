"""
The psycopg adapter of the driver port.

``PsycopgDriver`` hands out one ``PsycopgHandle`` per connection source.
The handle owns a psycopg connection pool; the connections it lends and the
listener it builds speak to the server only through the core's ``Statement``
and ``Script`` objects, with values the core encoded by type.

psycopg's pool, unlike the other drivers', runs asyncio tasks of its own once it
is opened, so a pool that was made must always be closed, even when it never
connected. It is made closed and opened by its first borrow, so that building
one never connects.
"""

import logging
import os
import socket
from asyncio import TimeoutError as AsyncTimeoutError
from asyncio import wait_for
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from types import TracebackType
from typing import Any, Final, Optional, cast
from weakref import WeakSet

from psycopg import AsyncConnection, AsyncRawCursor
from psycopg import Error as PsycopgError
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from typing_extensions import LiteralString

from taskiq_postgresql.core.port.deadlines import bounded
from taskiq_postgresql.core.port.errors import (
    LISTEN_NOT_OPEN,
    first_listen_timeout,
    guarded,
    redacting,
)
from taskiq_postgresql.core.port.handle import NOT_OPEN, DriverBase, HandleBase
from taskiq_postgresql.core.port.protocol import Capabilities, Connection, Listener, Row
from taskiq_postgresql.core.sql import Identifier, Script, Statement
from taskiq_postgresql.core.sql.catalog import listen_script
from taskiq_postgresql.core.sql.identifier import excerpt
from taskiq_postgresql.drivers._params import DefaultCodec
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import Dsn, is_ambiguous_uri

logger = logging.getLogger(__name__)

# Where ``AsyncConnectionPool`` keeps the options of the connections it makes
# (``AsyncConnection.connect`` takes them as keyword arguments). Every other
# option of the pool (its size, its timeouts, its callbacks) is for the pool
# alone, so a listener that inherits the pool's options takes this one only. The
# host and the libpq parameters (TLS among them) are in the connection string,
# which a listener has too.
_CONNECTION_OPTIONS: Final = "kwargs"

# The listener sets these two itself, so an inherited one would be a duplicate
# keyword argument of ``connect``.
_SET_BY_LISTENER: Final = frozenset({"autocommit", "cursor_factory"})


def _inherited_options(pool_options: Mapping[str, Any]) -> dict[str, Any]:
    """
    Return the connection options of a pool, as a listener's connection takes them.

    Args:
        pool_options: the options the driver was given for its pool.

    Returns:
        A copy of the pool's connection options without the two the listener
        sets itself. Empty when the pool has none, or has a callable that makes
        them for each connection, since there is nothing to copy before one
        is made.
    """
    given = pool_options.get(_CONNECTION_OPTIONS)
    if not isinstance(given, Mapping):
        return {}
    return {key: value for key, value in given.items() if key not in _SET_BY_LISTENER}


def sql(query: str) -> LiteralString:
    """
    Mark a query built by ``taskiq_postgresql.core.sql.catalog`` as trusted SQL.

    psycopg's annotations accept only literal strings, to keep data out of
    the query text. These queries are built from the table, column and channel
    names given to the component at construction; values always travel as
    bind parameters.

    Args:
        query: the SQL text, built by the query builders.

    Returns:
        The same string, typed so the type checker accepts it.
    """
    return cast("LiteralString", query)


def _is_readable(connection_string: str) -> bool:
    """
    Tell whether libpq can read ``connection_string``, saying nothing of why not.

    libpq quotes part of the string it cannot parse, password included, and
    psycopg_pool logs that message from its workers on every retry. Parsing
    first, before any pool or connection exists, keeps it out of the log and
    out of the exception chain. A ``%e9`` in a URI passes libpq and fails
    psycopg's own decoding with a ``UnicodeDecodeError``, a ``ValueError``.

    Args:
        connection_string: the connection string the driver will connect with.

    Returns:
        ``False`` when the string cannot be parsed, or is a URI that libpq
        would read differently from what was written.
    """
    if is_ambiguous_uri(connection_string):
        return False
    try:
        conninfo_to_dict(connection_string)
    except (PsycopgError, ValueError):
        return False
    return True


def _shut_down(connection: AsyncConnection[Any]) -> None:
    """
    Wake whatever waits on ``connection``'s socket, without freeing the fd.

    Closing the connection first would free the fd while asyncio still reads
    it for the pending wait: a socket opened next can get the same fd, and the
    wait's cleanup would then stop asyncio reading that one. A shutdown through
    a duplicate leaves the fd open and ends the wait with an error instead.
    """
    with (
        suppress(OSError, PsycopgError),
        socket.socket(fileno=os.dup(connection.pgconn.socket)) as duplicate,
    ):
        duplicate.shutdown(socket.SHUT_RDWR)


class PsycopgDriver(DefaultCodec, DriverBase):
    """
    The psycopg driver of the port.

    Every keyword argument is an option of ``AsyncConnectionPool``, read when
    the pool is made. The listener's connection takes the connection options of
    the pool (its ``kwargs``) unless ``listen_options`` is given, since
    ``AsyncConnection.connect`` refuses the options that size a pool.
    """

    name = "psycopg"
    capabilities = Capabilities(abort=True)

    def __init__(
        self,
        listen_options: Optional[dict[str, Any]] = None,
        listen_probe_timeout: Optional[float] = 30.0,
        **pool_options: Any,
    ) -> None:
        """
        Build a driver with no handle.

        Args:
            listen_options: options of ``AsyncConnection.connect``, for the
                connection of a listener. ``None`` gives it the ``kwargs`` of
                the pool; a dict replaces them entirely, and is not merged
                with them.
            listen_probe_timeout: seconds the first ``LISTEN`` of a listener
                may take before its connection is given up; ``None`` waits
                with no deadline. 30 seconds by default.
            **pool_options: options of ``AsyncConnectionPool``.
        """
        super().__init__()
        self._pool_options = pool_options
        self._listen_options = (
            _inherited_options(pool_options)
            if listen_options is None
            else listen_options
        )
        self._listen_probe_timeout = listen_probe_timeout

    def _new_handle(self, dsn_source: Dsn) -> "PsycopgHandle":
        return PsycopgHandle(
            self,
            dsn_source,
            self._pool_options,
            self._listen_options,
            self._listen_probe_timeout,
        )


class PsycopgHandle(HandleBase[AsyncConnectionPool, "AsyncConnection[Any]"]):
    """A psycopg connection pool for one connection source."""

    def __init__(
        self,
        driver: PsycopgDriver,
        dsn_source: Dsn,
        pool_options: dict[str, Any],
        listen_options: dict[str, Any],
        listen_probe_timeout: Optional[float] = None,
    ) -> None:
        """
        Build a free handle.

        Args:
            driver: the driver that owns it.
            dsn_source: the connection string, or a callable that returns it.
            pool_options: the driver's pool options, read when the pool is made.
            listen_options: the options of a listener's connection.
            listen_probe_timeout: seconds a listener's first ``LISTEN`` may take.
        """
        super().__init__(driver, dsn_source)
        self._pool_options = pool_options
        self._listen_options = listen_options
        self.listen_probe_timeout = listen_probe_timeout
        # Connections whose socket was shut down by ``abort``: closed when
        # their borrow ends, before the pool can lend them again.
        self._aborted: WeakSet[AsyncConnection[Any]] = WeakSet()

    def _readable(self) -> bool:
        return _is_readable(self._conninfo())

    def _conninfo(self) -> str:
        # Returned, never kept in a local of the caller's frame.
        return self._dsn or ""

    async def _create_pool(self) -> AsyncConnectionPool:
        # Made closed: its worker tasks start at the first borrow, which opens
        # it, and the handle's release closes it.
        options = dict(self._pool_options)
        given = options.get(_CONNECTION_OPTIONS)
        connection_options: dict[str, Any] = {}
        if isinstance(given, Mapping):
            # Merged, so the pool's connections keep both the options given and
            # the raw cursor the adapter needs, which wins.
            connection_options = dict(given)
            del options[_CONNECTION_OPTIONS]
        return AsyncConnectionPool(
            self._conninfo(),
            kwargs={**connection_options, "cursor_factory": AsyncRawCursor},
            open=False,
            **options,
        )

    def _borrow(
        self,
        pool: AsyncConnectionPool,
        timeout: Optional[float],
    ) -> AbstractAsyncContextManager["AsyncConnection[Any]"]:
        return _Lease(self, pool, timeout)

    def _wrap(self, native: "AsyncConnection[Any]") -> Connection:
        return PsycopgPortConnection(native, self)

    @asynccontextmanager
    async def connection(
        self, *, timeout: Optional[float]
    ) -> AsyncGenerator[Connection, None]:
        """
        Lend one connection; every error of the block is a connection error.

        So that a store on the port raises one error type whatever the driver:
        what the block holds besides the adapter's calls (shaping a bind,
        reading a row) is converted too. A query that got no answer in time and
        an error that is already a connection error pass through as they are.

        Args:
            timeout: seconds to wait for one, or ``None`` for no deadline.

        Yields:
            The adapter's ``Connection``.

        Raises:
            DatabaseConnectionError: for an error of the block, with the
                connection string and its password left out of the text.
            asyncio.TimeoutError: if a bounded query got no answer in time.
        """
        async with (
            redacting(self.redacted, (AsyncTimeoutError,)),
            super().connection(timeout=timeout) as connection,
        ):
            yield connection

    async def _close_pool(
        self,
        pool: AsyncConnectionPool,
        timeout: Optional[float],
    ) -> None:
        # No ``_terminate_pool``: close() marks the pool closed and tells its
        # workers to stop before it waits, and it gives up that wait by itself
        # after ``timeout`` (5 s when there is none) and discards a connection
        # that broke, so cutting it short leaves nothing to force.
        if timeout is None:
            await pool.close()
        else:
            await pool.close(timeout=timeout)

    async def abort(self, native: "AsyncConnection[Any]") -> None:
        """
        Drop ``native``, a borrowed connection, without waiting for the server.

        Phase one, here: the socket is shut down through a duplicate, which
        fails the pending operation at once and keeps the fd open while asyncio
        still reads it. Phase two: when its borrow ends, the handle closes the
        connection instead of handing it back, so it is never lent again.
        """
        _shut_down(native)
        self.mark_aborted(native)

    def mark_aborted(self, native: "AsyncConnection[Any]") -> None:
        """Remember that ``native``'s socket was shut down, so it is closed."""
        self._aborted.add(native)

    def was_aborted(self, native: "AsyncConnection[Any]") -> bool:
        """Tell whether ``native`` was aborted."""
        return native in self._aborted

    def listener(self, channel: Identifier) -> Listener:
        """Build a listener for ``channel``."""
        return PsycopgPortListener(self, channel)

    async def connect_listener(self) -> "AsyncConnection[Any]":
        """
        Open the dedicated connection of a listener.

        Raises:
            DatabaseConnectionError: if the handle is not open, or psycopg
                failed to connect; the text holds neither the connection
                string nor its password, and the error has no cause.
        """
        if self._dsn is None:
            raise DatabaseConnectionError(NOT_OPEN)
        return await guarded(
            AsyncConnection.connect(
                self._dsn,
                **self._listen_options,
                autocommit=True,
                cursor_factory=AsyncRawCursor,
            ),
            self.redacted,
        )


class _Lease:
    """
    One borrow of a pooled connection.

    A class instead of a generator, so that only what the pool does is turned
    into an error of the port: an error of the caller's own block passes
    through untouched, and the error raised here has no context.
    """

    def __init__(
        self,
        handle: PsycopgHandle,
        pool: AsyncConnectionPool,
        timeout: Optional[float],
    ) -> None:
        self._handle = handle
        self._pool = pool
        # With no timeout the pool's own default applies, as before.
        self._borrowed = pool.connection(timeout=timeout)
        self._native: Optional[AsyncConnection[Any]] = None

    async def __aenter__(self) -> "AsyncConnection[Any]":
        native = await guarded(self._enter(), self._handle.redacted)
        self._native = native
        return native

    async def _enter(self) -> "AsyncConnection[Any]":
        # A no-op once open. It does not wait for a connection, so a server
        # that is down shows up as a timeout in the borrow below.
        await self._pool.open()
        return await self._borrowed.__aenter__()

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Optional[bool]:
        native = self._native
        if native is not None and self._handle.was_aborted(native):
            # Phase two of an abort: the wait that read the socket has ended,
            # so closing frees the fd safely. The pool discards a closed
            # connection and makes a new one for the next borrower.
            await native.close()
        return await self._borrowed.__aexit__(exc_type, exc_value, traceback)


class PsycopgPortConnection:
    """One pooled psycopg connection, as the port lends it."""

    def __init__(self, native: "AsyncConnection[Any]", handle: PsycopgHandle) -> None:
        """
        Wrap ``native``, a connection borrowed from the pool.

        Args:
            native: the borrowed connection.
            handle: the handle it came from, which redacts its errors.
        """
        self._native = native
        self._handle = handle
        self._depth = 0

    def __repr__(self) -> str:
        """Show the class only: the connection holds no string worth showing."""
        return f"{type(self).__name__}()"

    async def fetch(self, statement: Statement, params: Sequence[object]) -> list[Row]:
        """
        Run ``statement`` with ``params`` and return its rows.

        Raises:
            DatabaseConnectionError: if psycopg failed; the text holds neither
                the connection string nor its password.
        """
        return await guarded(
            self._run(statement.text, params, fetch=True),
            self._handle.redacted,
        )

    async def execute(self, statement: Statement, params: Sequence[object]) -> None:
        """
        Run ``statement`` with ``params`` and discard its rows.

        Raises:
            DatabaseConnectionError: as ``fetch``.
        """
        await guarded(
            self._run(statement.text, params, fetch=False),
            self._handle.redacted,
        )

    async def run_script(self, script: Script) -> None:
        """
        Run ``script``, which takes no parameters.

        Raises:
            DatabaseConnectionError: as ``fetch``.
        """
        # No parameters at all, so psycopg sends the script as one query.
        await guarded(self._run(script.text, (), fetch=False), self._handle.redacted)

    async def _run(
        self,
        text: str,
        params: Sequence[object],
        *,
        fetch: bool,
    ) -> list[Row]:
        rows: list[Row] = []
        async with self._native.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(sql(text), params=params or None)
            # A statement without a result set, such as one with no RETURNING.
            if fetch and cursor.rownumber is not None:
                rows = await cursor.fetchall()
        # Here, within the caller's bound: the pool would commit on its way
        # out too, but without a limit on the wait for the server's answer.
        if self._depth == 0:
            await self._native.commit()
        return rows

    def transaction(self) -> AbstractAsyncContextManager[Connection]:
        """Run the block in a transaction: it commits, or rolls back on an error."""
        return _Transaction(self)

    async def abort(self) -> None:
        """
        Drop the connection without waiting for the server.

        Phase one, here: the socket is shut down through a duplicate, which
        fails the pending operation at once and keeps the fd open while asyncio
        still reads it. Phase two: when its borrow ends, the handle closes the
        connection instead of handing it back, so it is never lent again.
        """
        await self._handle.abort(self._native)


class _Transaction:
    """A transaction of one ``PsycopgPortConnection``."""

    def __init__(self, connection: PsycopgPortConnection) -> None:
        self._connection = connection
        self._native = connection._native.transaction()  # noqa: SLF001

    async def __aenter__(self) -> Connection:
        await guarded(self._native.__aenter__(), self._connection._handle.redacted)  # noqa: SLF001
        self._connection._depth += 1  # noqa: SLF001
        return self._connection

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Optional[bool]:
        self._connection._depth -= 1  # noqa: SLF001
        if exc_type is not None:
            # The caller's error rolls the transaction back and propagates as
            # it is.
            return await self._native.__aexit__(exc_type, exc_value, traceback)
        await guarded(
            self._native.__aexit__(None, None, None),
            self._connection._handle.redacted,  # noqa: SLF001
        )
        return None


class PsycopgPortListener:
    """A dedicated psycopg connection listening on one channel."""

    def __init__(self, handle: PsycopgHandle, channel: Identifier) -> None:
        """
        Build a listener that is not started.

        Args:
            handle: the open handle that makes its connection.
            channel: the channel to listen on.
        """
        self._handle = handle
        self._probe = sql(listen_script(channel).text)
        self._connection: Optional[AsyncConnection[Any]] = None

    def __repr__(self) -> str:
        """Show the class only."""
        return f"{type(self).__name__}()"

    @property
    def native_connection(self) -> "Optional[AsyncConnection[Any]]":
        """The psycopg connection that listens, or ``None`` while stopped."""
        # Outside the Listener protocol: tests read it to tell a closed
        # listener.
        return self._connection

    async def start(self) -> None:
        """
        Connect and ``LISTEN``; return once the channel is active.

        The first ``LISTEN`` gets the handle's ``listen_probe_timeout``, if it
        has one; a connection that does not answer in time is given up.

        Raises:
            DatabaseConnectionError: if the connection or the ``LISTEN`` failed;
                the text holds neither the connection string nor its password.
        """
        if self._connection is not None:
            return
        connection = await self._handle.connect_listener()
        try:
            await self._first_listen(connection)
        except BaseException:
            # A failed or cancelled start: nothing else holds the connection
            # yet.
            await connection.close()
            raise
        self._connection = connection

    async def _first_listen(self, connection: "AsyncConnection[Any]") -> None:
        async def abort() -> None:
            _shut_down(connection)

        timeout = self._handle.listen_probe_timeout
        failure: Optional[DatabaseConnectionError] = None
        try:
            # Cancelling the probe instead would make psycopg wait for the
            # server to cancel it, which a silent one never does.
            await bounded(self._listen(connection), timeout, abort)
        except AsyncTimeoutError:
            # Only the probe has a deadline, so one was set. Raised below,
            # outside the except block, so that the error has no context.
            failure = first_listen_timeout(cast("float", timeout))
        if failure is not None:
            raise failure

    async def _listen(self, connection: "AsyncConnection[Any]") -> None:
        # Raised, not returned: an aborted probe fails, and ``bounded`` takes
        # a value that comes in while it aborts for an answer.
        await guarded(connection.execute(self._probe), self._handle.redacted)

    async def stop(self, *, timeout: Optional[float]) -> None:
        """
        Close the connection; by force once ``timeout`` runs out.

        Nothing to do when it never opened or is already closed. Closing ends
        the ``LISTEN`` on the server, so there is no ``UNLISTEN`` round trip.
        """
        connection = self._connection
        if connection is None:
            return
        self._connection = None
        try:
            await wait_for(connection.close(), timeout)
        except Exception as error:
            logger.debug(
                "Closing the LISTEN connection failed: %s",
                excerpt(f"{type(error).__name__}: {error}"),
            )
        finally:
            if not connection.closed:
                # The graceful close did not finish: wake whatever waits on the
                # socket, and let the garbage collector free it.
                _shut_down(connection)

    async def ping(self, *, timeout: Optional[float]) -> None:
        """
        Repeat ``LISTEN`` to prove the connection answers within ``timeout``.

        Raises:
            DatabaseConnectionError: if the listener is not started, or the
                probe failed.
            asyncio.TimeoutError: if no answer came in time; the connection
                was aborted, and ``stop`` closes it.
        """
        connection = self._open_connection()

        async def abort() -> None:
            _shut_down(connection)

        await bounded(self._listen(connection), timeout, abort)

    def _open_connection(self) -> "AsyncConnection[Any]":
        if self._connection is None:
            raise DatabaseConnectionError(LISTEN_NOT_OPEN)
        return self._connection

    async def receive(self, *, idle: float) -> AsyncIterator[Optional[str]]:
        """
        Yield each payload, and ``None`` after ``idle`` seconds without one.

        A NOTIFY that arrives between two rounds waits in psycopg's backlog and
        comes out first in the next one, which only works without a notify
        handler on the connection.

        Raises:
            DatabaseConnectionError: if the listener is not started, or its
                connection was closed or lost.
        """
        connection = self._open_connection()
        while True:
            batch = await guarded(
                self._wait(connection, idle),
                self._handle.redacted,
            )
            if not batch:
                yield None
            for payload in batch:
                yield payload

    @staticmethod
    async def _wait(
        connection: "AsyncConnection[Any]",
        idle: float,
    ) -> list[str]:
        # One payload ends the round, so that it is delivered at once and not
        # when ``idle`` seconds have passed; more that came in the same packet
        # come with it.
        return [
            notify.payload
            async for notify in connection.notifies(timeout=idle, stop_after=1)
        ]
