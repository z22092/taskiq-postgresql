"""
The handle and the driver base that every adapter of the port builds on.

A ``DriverBase`` keeps at most one ``HandleBase`` alive, for one connection
source. The handle counts its holders, resolves the source once, builds the
native pool on first use, lends connections and closes the pool when the last
holder lets go. An adapter subclasses both and fills in the hooks that touch
its driver's own types; nothing here imports a driver.
"""

import asyncio
import logging
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from typing import Any, Generic, Optional, TypeVar, cast

from taskiq_postgresql.core.port.errors import connection_error
from taskiq_postgresql.core.port.protocol import Capabilities, Connection, Listener
from taskiq_postgresql.core.sql import Identifier
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import (
    UNREADABLE_DSN,
    Dsn,
    is_ambiguous_uri,
    resolve_dsn,
)

P = TypeVar("P")
"""The adapter's native pool."""

N = TypeVar("N")
"""The adapter's native connection."""

logger = logging.getLogger(__name__)

NOT_OPEN = "The pool is not open: enter `async with driver` first."


class LoopLock:
    """
    An ``asyncio.Lock`` made for the event loop that is running.

    A lock made in another loop fails on Python 3.10, and the same handle can
    be used again from a new loop, so the lock is made again when the loop
    changes.
    """

    def __init__(self) -> None:
        """Build a holder with no lock yet."""
        self._lock: Optional[asyncio.Lock] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    def get(self) -> asyncio.Lock:
        """Return the lock of the running loop; call it from a coroutine."""
        loop = asyncio.get_running_loop()
        if self._lock is None or self._loop is not loop:
            self._lock = asyncio.Lock()
            self._loop = loop
        return self._lock


class HandleBase(ABC, Generic[P, N]):
    """
    What a driver keeps open for one connection source.

    Free until ``open()``, then open until the last holder releases it or
    ``_forget()`` is called. The connection string lives only in ``_dsn``,
    is never shown by ``repr`` and is dropped when the handle goes free.

    The pool can be rebuilt while the handle is open: the core does it for a
    driver that cannot abort one connection, when a query outlives its
    deadline (``drop_pool``, then ``restore_pool``). Such an adapter must
    close a pool at once in ``_terminate_pool``.

    Attributes:
        pool_failure: The redacted error of the last rebuild while no pool
            was built after it, or of the last lend from a rebuilt pool that
            has not lent yet; ``None`` otherwise.
    """

    def __init__(self, driver: "DriverBase", dsn_source: Dsn) -> None:
        """
        Build a free handle with no holder.

        Args:
            driver: the driver that owns this handle.
            dsn_source: the connection string, or a callable that returns it.
        """
        self._driver = driver
        self._source = dsn_source
        self._dsn: Optional[str] = None
        self._opened = False
        self._pool: Optional[P] = None
        self._holders = 0
        self._kept: Optional[float] = None
        self._creation = LoopLock()
        self._generation = 0
        self._unproven = False
        self.pool_failure: Optional[Exception] = None

    def __repr__(self) -> str:
        """Show the class and the state, never the string or its source."""
        return f"{type(self).__name__}(holders={self._holders}, open={self._opened})"

    def _same_source(self, other: Dsn) -> bool:
        """Tell whether ``other`` is this handle's source."""
        mine = self._source
        if isinstance(mine, str) and isinstance(other, str):
            return mine == other
        # A bound method is a new object at every read, so only the very same
        # callable counts as the same source.
        return mine is other

    # Hooks an adapter fills in.

    def _readable(self) -> bool:
        """
        Tell whether the driver can parse ``self._dsn``.

        Read from the attribute, never passed as an argument, so the string
        is in no local of a frame an error passes through.
        """
        return True

    @abstractmethod
    async def _create_pool(self) -> P:
        """Build the native pool from ``self._dsn`` and the options read now."""

    def _passes_through(self, error: Exception) -> bool:
        """Tell whether ``error`` of ``_create_pool`` must propagate unchanged."""
        return False

    @abstractmethod
    def _borrow(
        self,
        pool: P,
        timeout: Optional[float],
    ) -> AbstractAsyncContextManager[N]:
        """Lend one native connection, waiting at most ``timeout`` seconds."""

    @abstractmethod
    def _wrap(self, native: N) -> Connection:
        """Return the adapter's ``Connection`` over ``native``."""

    @abstractmethod
    async def _close_pool(self, pool: P, timeout: Optional[float]) -> None:
        """Close ``pool`` gracefully, giving up after ``timeout`` seconds."""

    def _terminate_pool(self, pool: P) -> None:
        """Close ``pool`` by force, after the graceful close ran out of time."""

    @abstractmethod
    def listener(self, channel: Identifier) -> Listener:
        """Build a listener for ``channel``."""

    # The behaviour.

    def _hold(self) -> None:
        self._holders += 1

    async def open(self) -> None:
        """
        Resolve the connection source and check it, for the first holder.

        Later calls do nothing. The pool is built by ``native_pool``.

        Raises:
            DatabaseConnectionError: with ``UNREADABLE_DSN``, no cause and no
                context, for a string the driver cannot read. The handle stays
                free.
        """
        if self._opened:
            return
        # The string goes straight into the attribute, and is checked there,
        # so no local of this frame holds it when the error below is raised.
        self._dsn = resolve_dsn(self._source, type(self).__name__)
        if is_ambiguous_uri(self._dsn) or not self._readable():
            self._dsn = None
            raise DatabaseConnectionError(UNREADABLE_DSN)
        self._opened = True

    def current_pool(self) -> Optional[P]:
        """Return the native pool, or ``None`` before it was created."""
        return self._pool

    @property
    def generation(self) -> int:
        """How many times the pool was dropped to be rebuilt."""
        return self._generation

    def drop_pool(self, pool: Optional[P]) -> bool:
        """
        Take ``pool`` out and close it at once, if it is still the handle's.

        Synchronous, so that nothing runs between the decision and the close:
        a connection given back after it goes to a closed pool, which drops
        it, and no lend that waited on that pool can get it. Connections lent
        from it keep working until they are given back. The next pool counts
        as unproven until it lends a connection (``pool_failure``).

        Args:
            pool: The pool that lent the caller its connection
                (``pooled_connection``). Any other pool means another call
                dropped that one already.

        Returns:
            ``True`` if the pool was dropped, ``False`` if it was not the
            caller's to drop.
        """
        if pool is None or pool is not self._pool:
            return False
        self._pool = None
        self._generation += 1
        self._unproven = True
        try:
            self._terminate_pool(pool)
        except Exception as error:
            # The pool is out already: nothing lends from it any more.
            logger.warning(
                "Closing a pool given up after a query deadline failed: %s",
                type(error).__name__,
            )
        return True

    async def restore_pool(self) -> None:
        """
        Build the pool again after ``drop_pool``; keep a failure, never raise it.

        A failure is kept in ``pool_failure`` and logged; the next lend tries
        to build the pool again. A pool that connects only when it lends
        (psqlpy's) builds without error even with the server gone, so its
        first lend is the proof: a failed lend from it is kept too, until a
        lend works.
        """
        if not self._opened:
            return
        try:
            await self.native_pool()
        except Exception as error:
            self._keep_failure(error)
            logger.error(
                "Rebuilding the pool after a query deadline failed: %s",
                self.pool_failure,
            )

    def _keep_failure(self, error: Exception) -> None:
        # Kept as a new, never-raised error: redacted, with no traceback whose
        # frames could hold the string, and no cause.
        self.pool_failure = self.redacted(error)

    @asynccontextmanager
    async def pooled_connection(
        self, *, timeout: Optional[float]
    ) -> AsyncGenerator[tuple[Connection, P], None]:
        """
        Lend one connection, with the pool that lent it.

        The pool is the one ``drop_pool`` takes. While the pool is unproven,
        a failed lend is kept in ``pool_failure``; a lend that works clears it.

        Args:
            timeout: seconds to wait for one, or ``None`` for no deadline.

        Yields:
            The adapter's ``Connection`` and the native pool.

        Raises:
            DatabaseConnectionError: if the handle is not open, and for what
                the adapter's ``_guard`` turns into one.
        """
        async with self._guard(), self._lease(timeout=timeout) as (native, pool):
            yield self._wrap(native), pool

    def _guard(self) -> AbstractAsyncContextManager[None]:
        """
        Return what every lend's block runs inside; nothing by default.

        An adapter whose errors of the block must come out as connection
        errors returns ``redacting(self.redacted, ...)`` here, so that
        ``connection`` and ``pooled_connection`` raise the same types.
        """
        return nullcontext()

    @asynccontextmanager
    async def _lease(
        self, *, timeout: Optional[float]
    ) -> AsyncGenerator[tuple[N, P], None]:
        """
        Lend one native connection with its pool; every lend goes through here.

        While the pool is unproven, a failed lend is kept in ``pool_failure``;
        a lend from the current pool that works clears it.
        """
        if not self._opened:
            raise DatabaseConnectionError(NOT_OPEN)
        pool = await self.native_pool()
        lent = False
        try:
            async with self._borrow(pool, timeout) as native:
                lent = True
                if pool is self._pool:
                    self._unproven = False
                    self.pool_failure = None
                yield native, pool
        except Exception as error:
            if not lent and self._unproven and pool is self._pool:
                self._keep_failure(error)
            raise

    async def native_pool(self) -> P:
        """
        Return the native pool, creating it on the first call.

        Two concurrent first calls create one pool.

        Raises:
            DatabaseConnectionError: if the handle is not open, or the driver
                failed to build the pool (the text has no connection string).
        """
        pool = self._pool
        if pool is not None:
            return pool
        async with self._creation.get():
            if self._pool is None:
                self._pool = await self._build()
                self.pool_failure = None
            return self._pool

    async def _build(self) -> P:
        if not self._opened:
            raise DatabaseConnectionError(NOT_OPEN)
        pool, failure = await self._attempt()
        if failure is not None:
            raise failure
        # _attempt returns a pool whenever failure is None. A cast, not an
        # ignore comment, because ty renames its rules between releases.
        return cast("P", pool)

    async def _attempt(self) -> "tuple[Optional[P], Optional[Exception]]":
        # The redacted error is returned and raised by the caller, outside
        # this except block: raised here, it would carry the driver's error,
        # and the frames of its connect, as context.
        try:
            return await self._create_pool(), None
        except Exception as error:
            if self._passes_through(error):
                raise
            return None, self.redacted(error)

    def redacted(self, error: Exception) -> DatabaseConnectionError:
        """
        Return ``error`` as a connection error without the string or password.

        The string is read here, in a frame that returns, so the caller keeps
        it in no local. The result has no cause; ``guarded`` and ``redacting``
        raise it (see ``taskiq_postgresql.core.port.errors``).
        """
        return connection_error(error, self._dsn or "")

    @asynccontextmanager
    async def borrow(self, *, timeout: Optional[float]) -> AsyncGenerator[N, None]:
        """
        Lend one native connection.

        Args:
            timeout: seconds to wait for one, or ``None`` for no deadline.

        Yields:
            The adapter's native connection.

        Raises:
            DatabaseConnectionError: if the handle is not open.
        """
        async with self._lease(timeout=timeout) as (native, _):
            yield native

    @asynccontextmanager
    async def connection(
        self, *, timeout: Optional[float]
    ) -> AsyncGenerator[Connection, None]:
        """
        Lend one connection, wrapped in the adapter's ``Connection``.

        Args:
            timeout: seconds to wait for one, or ``None`` for no deadline.

        Yields:
            The adapter's ``Connection``.

        Raises:
            DatabaseConnectionError: if the handle is not open, and for what
                the adapter's ``_guard`` turns into one.
        """
        async with self._guard(), self._lease(timeout=timeout) as (native, _):
            yield self._wrap(native)

    async def release(self, *, timeout: Optional[float]) -> None:
        """
        Let go of the handle; the last holder closes the pool.

        The close takes the largest deadline any holder asked for, so that a
        holder that waits longer is not cut short. A holder that asks for none
        does not remove the deadline of the one that closes: the last release
        decides whether the close has a bound, and with no deadline of its own
        the close has none. The pool is closed by force when the deadline runs
        out. It is gone and the handle free even if closing raises, and that
        error propagates.

        Args:
            timeout: seconds this holder is willing to wait for the close, or
                ``None`` for no deadline.
        """
        if self._holders == 0:
            return
        self._holders -= 1
        self._keep(timeout)
        if self._holders > 0:
            return
        pool, kept = self._pool, self._kept
        try:
            if pool is not None:
                # Without a deadline of its own, the last holder gets none; with
                # one, never none, whatever an earlier holder asked.
                await self._close(pool, None if timeout is None else kept)
        finally:
            self._forget()

    def _keep(self, timeout: Optional[float]) -> None:
        # Only a deadline is kept: a holder without one asks for nothing to wait.
        if timeout is not None:
            self._kept = timeout if self._kept is None else max(self._kept, timeout)

    async def _close(self, pool: P, timeout: Optional[float]) -> None:
        if timeout is None:
            await self._close_pool(pool, None)
            return
        try:
            await asyncio.wait_for(self._close_pool(pool, timeout), timeout)
        except asyncio.TimeoutError:
            self._terminate_pool(pool)

    def _forget(self) -> None:
        """Drop the pool and the holders without closing anything."""
        self._pool = None
        self._holders = 0
        self._opened = False
        self._dsn = None
        self._kept = None
        self._unproven = False
        self.pool_failure = None
        self._driver._drop(self)  # noqa: SLF001  # the driver and its handle are one unit


class DriverBase(ABC):
    """A driver of the port: it keeps at most one live handle."""

    name: str
    capabilities: Capabilities

    def __init__(self) -> None:
        """Build a driver with no handle."""
        self._handle: Optional[HandleBase[Any, Any]] = None

    def __repr__(self) -> str:
        """Show the class and the state, never a connection string."""
        handle = self._handle
        holders = 0 if handle is None else handle._holders  # noqa: SLF001
        opened = False if handle is None else handle._opened  # noqa: SLF001
        return f"{type(self).__name__}(holders={holders}, open={opened})"

    @abstractmethod
    def _new_handle(self, dsn_source: Dsn) -> HandleBase[Any, Any]:
        """Build a free handle for ``dsn_source``."""

    def acquire(self, dsn_source: Dsn) -> HandleBase[Any, Any]:
        """
        Return the live handle for ``dsn_source``, with one more holder.

        Args:
            dsn_source: a connection string, or a callable that returns one.
                Two strings are the same source when equal; two callables only
                when they are the same object.

        Returns:
            The handle, which the caller must ``release`` when done.

        Raises:
            ValueError: if a handle for another source is open.
        """
        handle = self._handle
        if handle is None:
            handle = self._handle = self._new_handle(dsn_source)
        elif not handle._same_source(dsn_source):  # noqa: SLF001
            msg = "a handle for another connection source is open"
            raise ValueError(msg)
        handle._hold()  # noqa: SLF001
        return handle

    def _drop(self, handle: HandleBase[Any, Any]) -> None:
        """Forget ``handle`` when it is the live one."""
        if self._handle is handle:
            self._handle = None
