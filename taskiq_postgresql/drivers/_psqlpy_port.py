"""
The psqlpy adapter of the driver port.

``PsqlpyPortDriver`` hands out one ``PsqlpyHandle`` per connection source.
The handle owns a psqlpy connection pool; the connections it lends and the
listener it builds speak to the server only through the core's ``Statement``
and ``Script`` objects, with values the core encoded by type.

psqlpy cannot drop one connection of its pool, so the adapter declares no
``abort``: a deadline on a query is the caller's to enforce some other way, and
a listener that stops answering is given up by closing the pool it owns.
"""

import json
import logging
from asyncio import Queue as AsyncQueue
from asyncio import Task, create_task, gather, wait_for
from asyncio import TimeoutError as AsyncTimeoutError
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from types import TracebackType
from typing import Any, Optional, Union, cast
from uuid import UUID

from psqlpy import Connection as PsqlpyConnection
from psqlpy import ConnectionPool, Transaction
from psqlpy import Listener as PsqlpyListener
from psqlpy.exceptions import ConnectionPoolBuildError
from psqlpy.extra_types import JSONB

from taskiq_postgresql.core.port.errors import first_listen_timeout
from taskiq_postgresql.core.port.handle import NOT_OPEN, DriverBase, HandleBase
from taskiq_postgresql.core.port.protocol import Capabilities, Connection, Listener, Row
from taskiq_postgresql.core.sql import Identifier, ParamType, Script, Statement
from taskiq_postgresql.core.sql.catalog import listen_script
from taskiq_postgresql.core.sql.identifier import excerpt
from taskiq_postgresql.drivers._params import decode_value
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import Dsn

logger = logging.getLogger(__name__)

LISTENER_NOT_OPEN = "the LISTEN connection is not open"
LISTENER_CLOSED = "the LISTEN connection was closed"
NO_NESTING = "psqlpy cannot nest a transaction inside another"


def is_dsn_parse_error(error: ConnectionPoolBuildError) -> bool:
    """
    Tell whether ``error`` is psqlpy failing to parse the connection string.

    Only that error quotes part of the string; the others (a pool that cannot
    be built from valid settings) keep their own message.
    """
    return "Cannot parse configuration from dsn string" in str(error)


def encode_psqlpy_value(value: object, type_: ParamType) -> object:
    """
    Return ``value`` as psqlpy binds a parameter of ``type_``.

    A ``JSONB`` value is wrapped in psqlpy's ``JSONB`` (JSON text is parsed
    first) and a ``UUID`` value becomes a ``uuid.UUID``; psqlpy converts
    neither on its own. Every other value passes through.

    Args:
        value: the value to bind.
        type_: the type of the parameter it is bound to.

    Returns:
        The value to send with the query.
    """
    if type_ is ParamType.JSONB:
        payload: Any = json.loads(value) if isinstance(value, str) else value
        return JSONB(payload)

    if type_ is ParamType.UUID:
        return UUID(value)  # ty: ignore[invalid-argument-type]  # a str, as before

    return value


async def _ignore_notify(*_: Any) -> None:
    """Register the channel; the payloads are read by iterating the listener."""


class PsqlpyPortDriver(DriverBase):
    """
    The psqlpy driver of the port.

    Every keyword argument is an option of psqlpy's ``ConnectionPool``, read
    when the pool is made. The listener has a pool of its own, built from
    ``listen_options``.
    """

    name = "psqlpy"
    capabilities = Capabilities(abort=False)

    def __init__(
        self,
        listen_options: Optional[dict[str, Any]] = None,
        listen_probe_timeout: Optional[float] = None,
        **pool_options: Any,
    ) -> None:
        """
        Build a driver with no handle.

        Args:
            listen_options: options of ``ConnectionPool``, for the pool that
                holds the connection of a listener.
            listen_probe_timeout: seconds the first ``LISTEN`` of a listener
                may take before its pool is given up; ``None`` waits with no
                deadline.
            **pool_options: options of ``ConnectionPool``.
        """
        super().__init__()
        self._pool_options = pool_options
        self._listen_options = {} if listen_options is None else listen_options
        self._listen_probe_timeout = listen_probe_timeout

    def encode(self, value: object, type_: ParamType) -> object:
        """Return ``value`` as psqlpy binds a parameter of ``type_``."""
        if type_ is ParamType.UUID and isinstance(value, UUID):
            # psqlpy binds a ``uuid.UUID`` as it is; the helper takes the text.
            return value
        return encode_psqlpy_value(value, type_)

    def decode(self, value: object, type_: ParamType) -> object:
        """Return a column of ``type_`` as the core reads it."""
        return decode_value(value, type_)

    def _new_handle(self, dsn_source: Dsn) -> "PsqlpyHandle":
        return PsqlpyHandle(
            self,
            dsn_source,
            self._pool_options,
            self._listen_options,
            self._listen_probe_timeout,
        )


class PsqlpyHandle(HandleBase[ConnectionPool, PsqlpyConnection]):
    """A psqlpy connection pool for one connection source."""

    def __init__(
        self,
        driver: PsqlpyPortDriver,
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
            listen_options: the options of the pool of a listener.
            listen_probe_timeout: seconds a listener's first ``LISTEN`` may take.
        """
        super().__init__(driver, dsn_source)
        self._pool_options = pool_options
        self._listen_options = listen_options
        self.listen_probe_timeout = listen_probe_timeout

    def _readable(self) -> bool:
        # psqlpy has no parser of its own, so a pool with no option at all is
        # built: only the string can fail it. The pool never connects, and is
        # closed at once. The string is read from the attribute, in a frame
        # that returns, so no frame an error passes through holds it.
        try:
            ConnectionPool(self._dsn).close()
        except ConnectionPoolBuildError as error:
            # Only this error quotes part of the string; any other one (a
            # pool that cannot be built) is raised by _create_pool, with its
            # own message.
            return not is_dsn_parse_error(error)
        return True

    async def _create_pool(self) -> ConnectionPool:
        return ConnectionPool(self._dsn, **self._pool_options)

    def _passes_through(self, error: Exception) -> bool:
        # An option psqlpy refuses (a pool of no connection, an option it does
        # not know) is the caller's mistake, and its message holds no part of
        # the string, which _readable already checked.
        return not (
            isinstance(error, ConnectionPoolBuildError) and is_dsn_parse_error(error)
        )

    def _borrow(
        self,
        pool: ConnectionPool,
        timeout: Optional[float],
    ) -> AbstractAsyncContextManager[PsqlpyConnection]:
        return _Lease(self, pool, timeout)

    def _wrap(self, native: PsqlpyConnection) -> Connection:
        return PsqlpyPortConnection(native, self)

    @asynccontextmanager
    async def connection(
        self, *, timeout: Optional[float]
    ) -> AsyncGenerator[Connection, None]:
        """
        Lend one connection; every error of the block is a connection error.

        As the facade's own ``connection()`` does, so that a store on the port
        raises the type its driver's methods raise: what the block holds
        besides the adapter's calls (shaping a bind, reading a row) is
        converted too. An error that is already a connection error passes
        through as it is.

        Args:
            timeout: seconds to wait for one, or ``None`` for no deadline.

        Yields:
            The adapter's ``Connection``.

        Raises:
            DatabaseConnectionError: for an error of the block, with the
                connection string and its password left out of the text.
        """
        failure: Optional[DatabaseConnectionError] = None
        try:
            async with super().connection(timeout=timeout) as connection:
                yield connection
        except DatabaseConnectionError:
            raise
        except Exception as error:
            failure = self.failure(error)
        # Raised outside the except block: see PsycopgHandle.connection.
        if failure is not None:
            raise failure from None

    async def _close_pool(
        self,
        pool: ConnectionPool,
        timeout: Optional[float],
    ) -> None:
        # No ``_terminate_pool``: psqlpy closes at once, with no round trip.
        pool.close()

    def listener(self, channel: Identifier) -> Listener:
        """Build a listener for ``channel``."""
        return PsqlpyPortListener(self, channel)

    async def connect_listener(self) -> ConnectionPool:
        """
        Build the pool that holds the connection of a listener.

        Raises:
            DatabaseConnectionError: if the handle is not open, or psqlpy
                refused to build the pool; the text holds neither the
                connection string nor its password, and the error has no
                cause.
        """
        result = self._try_pool()
        if isinstance(result, DatabaseConnectionError):
            raise result
        return result

    def _try_pool(self) -> Union[ConnectionPool, DatabaseConnectionError]:
        if self._dsn is None:
            return DatabaseConnectionError(NOT_OPEN)
        # The redacted error is returned and raised by the caller, outside the
        # except block, so it carries no context.
        try:
            return ConnectionPool(self._dsn, **self._listen_options)
        except Exception as error:
            return self.failure(error)

    def failure(self, error: Exception) -> DatabaseConnectionError:
        """Return ``error`` as a connection error without the string or password."""
        return self._redacted(error)


class _Lease:
    """
    One borrow of a pooled connection.

    A class instead of a generator, so that only what the pool does is turned
    into an error of the port: an error of the caller's own block passes
    through untouched, and the error raised here has no context.
    """

    def __init__(
        self,
        handle: PsqlpyHandle,
        pool: ConnectionPool,
        timeout: Optional[float],
    ) -> None:
        self._handle = handle
        self._timeout = timeout
        self._borrowed = pool.acquire()

    async def __aenter__(self) -> PsqlpyConnection:
        result = await self._acquire()
        if isinstance(result, DatabaseConnectionError):
            raise result
        return result

    async def _acquire(self) -> Union[PsqlpyConnection, DatabaseConnectionError]:
        # Returned and raised outside this except block: see
        # PsqlpyHandle._try_pool.
        try:
            return await wait_for(self._borrowed.__aenter__(), self._timeout)
        except AsyncTimeoutError:
            # The wait for a free connection ran out: not a failure of the
            # server, so it is not turned into an error of the port.
            raise
        except Exception as error:
            return self._handle.failure(error)

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Optional[bool]:
        await self._borrowed.__aexit__(exc_type, exc_value, traceback)
        return None


class PsqlpyPortConnection:
    """A pooled psqlpy connection, or a transaction of it, as the port lends it."""

    def __init__(
        self,
        native: Union[PsqlpyConnection, Transaction],
        handle: PsqlpyHandle,
    ) -> None:
        """
        Wrap ``native``, a connection borrowed from the pool.

        Args:
            native: the borrowed connection, or the transaction opened on it.
            handle: the handle it came from, which redacts its errors.
        """
        self._native = native
        self._handle = handle

    def __repr__(self) -> str:
        """Show the class only: the connection holds no string worth showing."""
        return f"{type(self).__name__}()"

    async def fetch(self, statement: Statement, params: Sequence[object]) -> list[Row]:
        """
        Run ``statement`` with ``params`` and return its rows.

        Raises:
            DatabaseConnectionError: if psqlpy failed; the text holds neither
                the connection string nor its password.
        """
        outcome = await self._run(statement.text, params, fetch=True)
        if isinstance(outcome, DatabaseConnectionError):
            raise outcome
        return outcome

    async def execute(self, statement: Statement, params: Sequence[object]) -> None:
        """
        Run ``statement`` with ``params`` and discard its rows.

        Raises:
            DatabaseConnectionError: as ``fetch``.
        """
        outcome = await self._run(statement.text, params, fetch=False)
        if isinstance(outcome, DatabaseConnectionError):
            raise outcome

    async def run_script(self, script: Script) -> None:
        """
        Run ``script``, which takes no parameters.

        Raises:
            DatabaseConnectionError: as ``fetch``.
        """
        outcome = await self._run_script(script.text)
        if outcome is not None:
            raise outcome

    async def _run(
        self,
        text: str,
        params: Sequence[object],
        *,
        fetch: bool,
    ) -> Union[list[Row], DatabaseConnectionError]:
        # The redacted error is returned and raised by the caller: see
        # PsqlpyHandle._try_pool.
        try:
            if fetch:
                result = await self._native.fetch(text, list(params))
                return result.result()
            await self._native.execute(text, list(params))
        except Exception as error:
            return self._handle.failure(error)
        return []

    async def _run_script(self, text: str) -> Optional[DatabaseConnectionError]:
        try:
            # execute() prepares its query, which takes one statement only.
            await self._native.execute_batch(text)
        except Exception as error:
            return self._handle.failure(error)
        return None

    def transaction(self) -> AbstractAsyncContextManager[Connection]:
        """
        Run the block in a transaction: it commits, or rolls back on an error.

        Raises:
            NotImplementedError: on a connection that is already in one.
        """
        if isinstance(self._native, Transaction):
            raise NotImplementedError(NO_NESTING)
        return _Transaction(self._native, self._handle)

    async def abort(self) -> None:
        """
        Drop the connection without waiting for the server.

        Raises:
            NotImplementedError: always; psqlpy cannot drop one connection of
                its pool (``capabilities.abort`` is false).
        """
        msg = "psqlpy cannot abort one connection"
        raise NotImplementedError(msg)


class _Transaction:
    """A transaction of one pooled psqlpy connection."""

    def __init__(self, native: PsqlpyConnection, handle: PsqlpyHandle) -> None:
        self._handle = handle
        self._native = native.transaction()
        self._open: Optional[Transaction] = None

    async def __aenter__(self) -> Connection:
        failure = await self._begin()
        if failure is not None:
            raise failure
        if self._open is None:
            raise DatabaseConnectionError(NOT_OPEN)
        return PsqlpyPortConnection(self._open, self._handle)

    async def _begin(self) -> Optional[DatabaseConnectionError]:
        try:
            self._open = await self._native.__aenter__()
        except Exception as error:
            return self._handle.failure(error)
        return None

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Optional[bool]:
        if exc_type is not None:
            # The caller's error rolls the transaction back and propagates as
            # it is.
            await self._native.__aexit__(exc_type, exc_value, traceback)
            return None
        failure = await self._commit()
        if failure is not None:
            raise failure
        return None

    async def _commit(self) -> Optional[DatabaseConnectionError]:
        try:
            await self._native.__aexit__(None, None, None)
        except Exception as error:
            return self._handle.failure(error)
        return None


class PsqlpyPortListener:
    """A psqlpy listener, on a pool of its own, listening on one channel."""

    def __init__(self, handle: PsqlpyHandle, channel: Identifier) -> None:
        """
        Build a listener that is not started.

        Args:
            handle: the open handle that makes its pool.
            channel: the channel to listen on.
        """
        self._handle = handle
        # The folded name: the one an unquoted LISTEN subscribes to.
        self._channel = channel.name
        self._probe = listen_script(channel).text
        self._pool: Optional[ConnectionPool] = None
        self._native: Optional[PsqlpyListener] = None
        self._reader: Optional[Task[None]] = None
        # A payload, or the error that ended the listener.
        self._queue: AsyncQueue[Union[str, DatabaseConnectionError]] = AsyncQueue()
        self._lost = False

    def __repr__(self) -> str:
        """Show the class only."""
        return f"{type(self).__name__}()"

    @property
    def native_connection(self) -> Optional[ConnectionPool]:
        """The pool of the connection that listens, or ``None`` while stopped."""
        # Outside the Listener protocol: the facade shows it as its
        # ``connection``, and tests read it to tell a closed listener.
        return self._pool

    @property
    def native_listener(self) -> Optional[PsqlpyListener]:
        """The psqlpy listener, or ``None`` while stopped."""
        # Outside the Listener protocol, like ``native_connection``.
        return self._native

    async def start(self) -> None:
        """
        Connect and ``LISTEN``; return once the channel is active.

        The first ``LISTEN`` gets the handle's ``listen_probe_timeout``, if it
        has one; a pool that does not answer in time is closed, which is how
        psqlpy gives a connection up.

        Raises:
            DatabaseConnectionError: if the connection or the ``LISTEN`` failed;
                the text holds neither the connection string nor its password.
        """
        if self._pool is not None:
            return
        pool = await self._handle.connect_listener()
        try:
            outcome = await self._listen(pool)
        except BaseException:
            # A cancelled start: nothing else holds the pool yet.
            pool.close()
            raise
        if isinstance(outcome, DatabaseConnectionError):
            pool.close()
            raise outcome
        # A new queue, so nothing from a previous connection is read again.
        self._queue = AsyncQueue()
        self._lost = False
        self._pool = pool
        self._native = outcome
        self._reader = create_task(self._read(outcome, self._queue))

    async def _listen(
        self,
        pool: ConnectionPool,
    ) -> Union[PsqlpyListener, DatabaseConnectionError]:
        native: Optional[PsqlpyListener] = None
        running: Optional[PsqlpyListener] = None
        failure: Optional[DatabaseConnectionError] = None
        try:
            native = pool.listener()
            await native.add_callback(self._channel, _ignore_notify)
            await native.startup()
            running = native
            # psqlpy (0.13.1 at least) sends its own LISTEN only once
            # iterating starts, so a NOTIFY before that would be lost: listen
            # before returning (psqlpy-python/psqlpy#179).
            await wait_for(
                native.connection.execute(self._probe),
                self._handle.listen_probe_timeout,
            )
        except AsyncTimeoutError:
            # The wait of the probe is the only one with a deadline of ours.
            failure = first_listen_timeout(
                cast("float", self._handle.listen_probe_timeout),
            )
        except Exception as error:
            # Whatever else failed is turned into an error that holds neither
            # the string nor the password, which psqlpy can quote.
            failure = self._handle.failure(error)
        except BaseException:
            # A cancelled start: nothing else holds the listener yet.
            await self._shut_down(running)
            raise
        if failure is not None:
            await self._shut_down(running)
            return failure
        return native  # ty: ignore[invalid-return-type]  # set whenever failure is None

    async def _shut_down(self, native: Optional[PsqlpyListener]) -> None:
        """
        Shut ``native`` down, if it started; closing its pool does not.

        Bounded by the deadline of the first ``LISTEN``. A listener that fails
        to shut down is dropped: the pool is closed right after.
        """
        if native is None:
            return
        with suppress(Exception):
            await wait_for(native.shutdown(), self._handle.listen_probe_timeout)

    async def _read(
        self,
        native: PsqlpyListener,
        queue: "AsyncQueue[Union[str, DatabaseConnectionError]]",
    ) -> None:
        """
        Move each payload of ``native`` to ``queue``, then the error that ended it.

        Iterating, unlike the background listen(), raises when the server ends
        the connection. The iteration runs in a task of its own so that the
        probe never cancels psqlpy's pending read.
        """
        try:
            async for message in native:
                queue.put_nowait(message.payload)
        except Exception as error:
            # Queued, not raised: ``receive`` raises it, with no context.
            queue.put_nowait(self._handle.failure(error))
        else:
            queue.put_nowait(DatabaseConnectionError(LISTENER_CLOSED))

    async def stop(self, *, timeout: Optional[float]) -> None:
        """
        Close the listener and its pool; by force once ``timeout`` runs out.

        Nothing to do when it never opened or is already closed. The pool is
        closed whatever happens, which ends the connection at once.
        """
        pool, native, reader = self._pool, self._native, self._reader
        if pool is None or native is None:
            return
        self._pool = self._native = self._reader = None
        # Ends a running receive() of this connection at once, the way a closed
        # connection ends it on the other adapters.
        self._queue.put_nowait(DatabaseConnectionError(LISTENER_CLOSED))
        try:
            await wait_for(self._wind_down(native, reader), timeout)
        except Exception as error:
            logger.debug(
                "Closing the LISTEN connection failed: %s",
                excerpt(f"{type(error).__name__}: {error}"),
            )
        finally:
            with suppress(Exception):
                pool.close()

    @staticmethod
    async def _wind_down(
        native: PsqlpyListener,
        reader: Optional[Task[None]],
    ) -> None:
        """Stop reading, then shut the listener down, even if the first fails."""
        if reader is not None:
            reader.cancel()
            await gather(reader, return_exceptions=True)
        with suppress(Exception):
            await native.shutdown()

    async def ping(self, *, timeout: Optional[float]) -> None:
        """
        Repeat ``LISTEN`` to prove the connection answers within ``timeout``.

        Raises:
            DatabaseConnectionError: if the listener is not started, or the
                probe failed; the pool was closed.
            asyncio.TimeoutError: if no answer came in time; the pool was
                closed, and ``stop`` is still safe.
        """
        native = self._open_listener()
        outcome = await self._ask(native, timeout)
        if outcome is not None:
            # Nothing waits on the connection any more: psqlpy cannot drop it
            # alone, so the pool that holds it goes.
            if self._pool is not None:
                with suppress(Exception):
                    self._pool.close()
            raise outcome

    async def _ask(
        self,
        native: PsqlpyListener,
        timeout: Optional[float],
    ) -> Union[DatabaseConnectionError, AsyncTimeoutError, None]:
        # Returned and raised by the caller: see PsqlpyHandle._try_pool.
        try:
            await wait_for(native.connection.execute(self._probe), timeout)
        except AsyncTimeoutError as error:
            return error
        except Exception as error:
            return self._handle.failure(error)
        return None

    def _open_listener(self) -> PsqlpyListener:
        if self._native is None:
            raise DatabaseConnectionError(LISTENER_NOT_OPEN)
        return self._native

    async def receive(self, *, idle: float) -> AsyncIterator[Optional[str]]:
        """
        Yield each payload, and ``None`` after ``idle`` seconds without one.

        Raises:
            DatabaseConnectionError: if the listener is not started, or its
                connection was closed or lost.
        """
        self._open_listener()
        queue = self._queue
        while True:
            if self._lost:
                raise DatabaseConnectionError(LISTENER_CLOSED)
            item: Union[str, DatabaseConnectionError, None] = None
            with suppress(AsyncTimeoutError):
                item = await wait_for(queue.get(), idle)
            # Raised here, outside the except block, so that the error has no
            # context.
            if isinstance(item, DatabaseConnectionError):
                self._lost = True
                raise item
            yield item
