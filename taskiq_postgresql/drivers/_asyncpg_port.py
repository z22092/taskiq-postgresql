"""
The asyncpg adapter of the driver port.

``AsyncpgPortDriver`` hands out one ``AsyncpgHandle`` per connection source.
The handle owns an asyncpg pool; the connections it lends and the listener it
builds speak to the server only through the core's ``Statement`` and
``Script`` objects, with values the core encoded by type.

The pool and the listener's connection are made by the functions of
``taskiq_postgresql.drivers._asyncpg``, looked up when they are called, so a
test that replaces them there replaces them for this adapter too.
"""

import logging
from asyncio import Queue as AsyncQueue
from asyncio import TimeoutError as AsyncTimeoutError
from asyncio import wait_for
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, Optional, Union

from asyncpg import Connection as AsyncpgConnection
from asyncpg import Pool

from taskiq_postgresql.core.port.deadlines import bounded
from taskiq_postgresql.core.port.handle import NOT_OPEN, DriverBase, HandleBase
from taskiq_postgresql.core.port.protocol import Capabilities, Connection, Listener, Row
from taskiq_postgresql.core.sql import Identifier, ParamType, Script, Statement
from taskiq_postgresql.core.sql.catalog import listen_script
from taskiq_postgresql.core.sql.identifier import excerpt
from taskiq_postgresql.drivers import _asyncpg
from taskiq_postgresql.drivers._params import decode_value, encode_value
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import Dsn

logger = logging.getLogger(__name__)

LISTENER_NOT_OPEN = "the LISTEN connection is not open"
LISTENER_CLOSED = "the LISTEN connection was closed"


class AsyncpgPortDriver(DriverBase):
    """
    The asyncpg driver of the port.

    Every keyword argument is an option of asyncpg's ``create_pool``, read when
    the pool is made. The listener's connection takes ``listen_options``
    instead, since ``connect`` refuses the options that size a pool.
    """

    name = "asyncpg"
    capabilities = Capabilities(abort=True)

    def __init__(
        self,
        listen_options: Optional[dict[str, Any]] = None,
        **pool_options: Any,
    ) -> None:
        """
        Build a driver with no handle.

        Args:
            listen_options: options of asyncpg's ``connect``, for the
                connection of a listener.
            **pool_options: options of asyncpg's ``create_pool``.
        """
        super().__init__()
        self._pool_options = pool_options
        self._listen_options = {} if listen_options is None else listen_options

    def encode(self, value: object, type_: ParamType) -> object:
        """Return ``value`` as asyncpg binds a parameter of ``type_``."""
        return encode_value(value, type_)

    def decode(self, value: object, type_: ParamType) -> object:
        """Return a column of ``type_`` as the core reads it."""
        return decode_value(value, type_)

    def _new_handle(self, dsn_source: Dsn) -> "AsyncpgHandle":
        return AsyncpgHandle(
            self,
            dsn_source,
            self._pool_options,
            self._listen_options,
        )


class AsyncpgHandle(HandleBase[Pool, AsyncpgConnection]):
    """An asyncpg pool for one connection source."""

    def __init__(
        self,
        driver: AsyncpgPortDriver,
        dsn_source: Dsn,
        pool_options: dict[str, Any],
        listen_options: dict[str, Any],
    ) -> None:
        """
        Build a free handle.

        Args:
            driver: the driver that owns it.
            dsn_source: the connection string, or a callable that returns it.
            pool_options: the driver's pool options, read when the pool is made.
            listen_options: the options of a listener's connection.
        """
        super().__init__(driver, dsn_source)
        self._pool_options = pool_options
        self._listen_options = listen_options

    async def _create_pool(self) -> Pool:
        # Looked up now, on the facade's module, not bound at import.
        return await _asyncpg.create_pool(self._dsn, **self._pool_options)

    def _borrow(
        self,
        pool: Pool,
        timeout: Optional[float],
    ) -> AbstractAsyncContextManager[AsyncpgConnection]:
        # The acquire timeout is also the budget asyncpg gives a cancelled
        # query to finish before it terminates the connection; without one, a
        # connection that never answers keeps the release, and its caller,
        # waiting for good.
        return pool.acquire(timeout=timeout)

    def _wrap(self, native: AsyncpgConnection) -> Connection:
        return AsyncpgPortConnection(native)

    async def _close_pool(self, pool: Pool, timeout: Optional[float]) -> None:
        await pool.close()

    def _terminate_pool(self, pool: Pool) -> None:
        # close() waits on every connection; one that never answers would
        # hold the shutdown for good.
        pool.terminate()

    def listener(self, channel: Identifier) -> Listener:
        """Build a listener for ``channel``."""
        return AsyncpgPortListener(self, channel)

    async def connect_listener(self) -> AsyncpgConnection:
        """
        Open the dedicated connection of a listener.

        Raises:
            DatabaseConnectionError: if the handle is not open, or asyncpg
                failed to connect; the text holds neither the connection
                string nor its password, and the error has no cause.
        """
        result = await self._try_connect()
        if isinstance(result, DatabaseConnectionError):
            raise result
        return result

    async def _try_connect(self) -> Union[AsyncpgConnection, DatabaseConnectionError]:
        if self._dsn is None:
            return DatabaseConnectionError(NOT_OPEN)
        # The redacted error is returned and raised by the caller, outside the
        # except block, so it carries neither the driver's error nor the
        # frames of its connect as context.
        try:
            return await _asyncpg.connect(self._dsn, **self._listen_options)
        except Exception as error:
            return self.failure(error)

    def failure(self, error: Exception) -> DatabaseConnectionError:
        """Return ``error`` as a connection error without the string or password."""
        return self._redacted(error)


class AsyncpgPortConnection:
    """One pooled asyncpg connection, as the port lends it."""

    def __init__(self, native: AsyncpgConnection) -> None:
        """Wrap ``native``, a connection borrowed from the pool."""
        self._native = native

    def __repr__(self) -> str:
        """Show the class only: the connection holds no string worth showing."""
        return f"{type(self).__name__}()"

    async def fetch(self, statement: Statement, params: Sequence[object]) -> list[Row]:
        """Run ``statement`` with ``params`` and return its rows."""
        records = await self._native.fetch(statement.text, *params)
        return [dict(record) for record in records]

    async def execute(self, statement: Statement, params: Sequence[object]) -> None:
        """Run ``statement`` with ``params`` and discard its rows."""
        await self._native.execute(statement.text, *params)

    async def run_script(self, script: Script) -> None:
        """Run ``script``, which takes no parameters."""
        await self._native.execute(script.text)

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[Connection, None]:
        """Run the block in a transaction: it commits, or rolls back on an error."""
        async with self._native.transaction():
            yield self

    async def abort(self) -> None:
        """
        Drop the connection without waiting for the server.

        asyncpg fails the pending operation at once and frees the socket from
        a callback of the event loop, after the wait ended, so no file
        descriptor changes hands under a wait that is still reading it. The
        pool's own termination callback takes the connection back and makes a
        new one for the next borrower, so it is never lent again.
        """
        self._native.terminate()


class AsyncpgPortListener:
    """A dedicated asyncpg connection listening on one channel."""

    def __init__(self, handle: AsyncpgHandle, channel: Identifier) -> None:
        """
        Build a listener that is not started.

        Args:
            handle: the open handle that makes its connection.
            channel: the channel to listen on.
        """
        self._handle = handle
        # The folded name: add_listener() quotes what it is given, so only the
        # folded one receives the NOTIFY.
        self._channel = channel.name
        self._probe = listen_script(channel).text
        self._connection: Optional[AsyncpgConnection] = None
        # None: the connection closed, see _terminated.
        self._queue: AsyncQueue[Optional[str]] = AsyncQueue()

    def __repr__(self) -> str:
        """Show the class only."""
        return f"{type(self).__name__}()"

    @property
    def native_connection(self) -> Optional[AsyncpgConnection]:
        """The asyncpg connection that listens, or ``None`` while stopped."""
        # Outside the Listener protocol: the facade shows it as its
        # ``connection``, and tests read it to tell a closed listener.
        return self._connection

    async def start(self) -> None:
        """
        Connect and ``LISTEN``; return once the channel is active.

        Raises:
            DatabaseConnectionError: if the connection or the ``LISTEN`` failed;
                the text holds neither the connection string nor its password.
        """
        if self._connection is not None:
            return
        connection = await self._handle.connect_listener()
        try:
            failure = await self._listen(connection)
        except BaseException:
            # A cancelled start: nothing else holds the connection yet.
            self._give_up(connection)
            raise
        if failure is not None:
            self._give_up(connection)
            raise failure
        self._connection = connection

    async def _listen(
        self,
        connection: AsyncpgConnection,
    ) -> Optional[DatabaseConnectionError]:
        try:
            await connection.add_listener(self._channel, self._notified)
            connection.add_termination_listener(self._terminated)
        except Exception as error:
            return self._handle.failure(error)
        return None

    def _notified(
        self,
        con_ref: object,
        pid: int,
        channel: str,
        payload: str,
        /,
    ) -> None:
        # Unparsed: the core reads the payload.
        self._queue.put_nowait(payload)

    def _terminated(self, connection: object, /) -> None:
        # Otherwise a connection the server ended leaves receive() waiting on
        # the queue for good, and nobody learns that LISTEN stopped.
        self._queue.put_nowait(None)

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
            if not connection.is_closed():
                # The outer bound covers asyncpg before 0.32, whose close()
                # waits without a limit for a cancelled query's cancel request.
                await wait_for(connection.close(timeout=timeout), timeout)
        except Exception as error:
            logger.debug(
                "Closing the LISTEN connection failed: %s",
                excerpt(f"{type(error).__name__}: {error}"),
            )
        finally:
            self._give_up(connection)

    @staticmethod
    def _give_up(connection: AsyncpgConnection) -> None:
        if not connection.is_closed():
            connection.terminate()

    async def ping(self, *, timeout: Optional[float]) -> None:
        """
        Repeat ``LISTEN`` to prove the connection answers within ``timeout``.

        Raises:
            DatabaseConnectionError: if the listener is not started.
            asyncio.TimeoutError: if no answer came in time; the connection
                was aborted, and ``stop`` closes it.
        """
        connection = self._open_connection()

        async def abort() -> None:
            connection.terminate()

        await bounded(connection.execute(self._probe), timeout, abort)

    def _open_connection(self) -> AsyncpgConnection:
        if self._connection is None:
            raise DatabaseConnectionError(LISTENER_NOT_OPEN)
        return self._connection

    async def receive(self, *, idle: float) -> AsyncIterator[Optional[str]]:
        """
        Yield each payload, and ``None`` after ``idle`` seconds without one.

        Raises:
            DatabaseConnectionError: if the listener is not started, or its
                connection was closed.
        """
        connection = self._open_connection()
        while True:
            payload: Optional[str] = None
            quiet = False
            try:
                payload = await wait_for(self._queue.get(), idle)
            except AsyncTimeoutError:
                quiet = True
            # Raised here, outside the except block, so that the error has no
            # context.
            if quiet and connection.is_closed():
                raise DatabaseConnectionError(LISTENER_CLOSED)
            if quiet:
                yield None
            elif payload is None:
                raise DatabaseConnectionError(LISTENER_CLOSED)
            else:
                yield payload
