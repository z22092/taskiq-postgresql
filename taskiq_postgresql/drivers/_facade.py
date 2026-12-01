"""
What the driver facades share when they run on the port handle.

A query facade keeps one handle for as long as it is entered (``HandleHold``);
a listen facade keeps one handle and its listener for as long as it listens
(``ListenHold``). Each takes a function that builds the adapter, called when
the hold has none, so the options the facade carries are read at that moment
and not when the facade was built. The connection string is read by the handle,
from the one callable the facade passes, when the handle opens.
"""

import asyncio
from collections.abc import Callable
from typing import Any, Final, Optional, Protocol

from taskiq_postgresql.core.port.errors import connection_error
from taskiq_postgresql.core.port.handle import DriverBase, HandleBase
from taskiq_postgresql.core.port.protocol import Driver, Listener
from taskiq_postgresql.core.sql import Identifier
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import Dsn

LISTEN_NOT_OPEN: Final = "the LISTEN connection is not open"


class _PortAdapter(Driver, Protocol):
    """An adapter the core drives: it encodes and decodes, and makes handles."""

    def acquire(self, dsn_source: Dsn) -> HandleBase[Any, Any]:
        """Return the handle for ``dsn_source``."""
        ...


class HandleHold:
    """The handle a query facade holds, and the adapter that made it."""

    def __init__(
        self,
        make_adapter: Callable[[], _PortAdapter],
        dsn_source: Dsn,
    ) -> None:
        """
        Build a hold with no handle.

        Args:
            make_adapter: builds the adapter, reading the facade's options now.
            dsn_source: the callable that returns the connection string; the
                same object each time, since a handle tells sources apart by
                identity.
        """
        self._make_adapter = make_adapter
        self._dsn_source = dsn_source
        self._handle: Optional[HandleBase[Any, Any]] = None
        self._adapter: Optional[_PortAdapter] = None
        self._lock: Optional[asyncio.Lock] = None
        self._lock_loop: Optional[asyncio.AbstractEventLoop] = None

    @property
    def handle(self) -> Optional[HandleBase[Any, Any]]:
        """The handle held, or ``None``."""
        return self._handle

    def current_pool(self) -> Optional[Any]:
        """Return the native pool, or ``None`` when none was made."""
        handle = self._handle
        return None if handle is None else handle.current_pool()

    def redacted(self, error: Exception) -> DatabaseConnectionError:
        """
        Return ``error`` as a connection error without the string or password.

        The string is read from the handle, in a frame that returns, so the
        caller keeps it in no local. The result has no cause; the caller
        raises it outside its ``except`` block.
        """
        handle = self._handle
        if handle is None:
            return connection_error(error, "")
        return handle._redacted(error)  # noqa: SLF001  # the hold and its handle are one unit

    async def enter(
        self,
        timeout: Optional[float],
    ) -> tuple[HandleBase[Any, Any], Driver]:
        """
        Hold a handle with its native pool made; do nothing when one is held.

        Concurrent first calls open one handle.

        Args:
            timeout: seconds a close may take, if opening fails and the
                holder is given back.

        Returns:
            The handle and the adapter that made it.

        Raises:
            DatabaseConnectionError: if the connection string is missing or
                unreadable, or the pool could not be made. Nothing is held
                then.
        """
        held = self._held()
        if held is not None:
            return held
        async with self._opening():
            held = self._held()
            if held is None:
                held = await self._open(timeout)
            return held

    def _held(self) -> Optional[tuple[HandleBase[Any, Any], Driver]]:
        handle, adapter = self._handle, self._adapter
        if handle is None or adapter is None:
            return None
        return handle, adapter

    def _opening(self) -> asyncio.Lock:
        # A lock made in another loop fails on Python 3.10, and the same
        # facade can be entered again from a new loop.
        loop = asyncio.get_running_loop()
        if self._lock is None or self._lock_loop is not loop:
            self._lock = asyncio.Lock()
            self._lock_loop = loop
        return self._lock

    async def _open(
        self,
        timeout: Optional[float],
    ) -> tuple[HandleBase[Any, Any], Driver]:
        adapter = self._make_adapter()
        handle = adapter.acquire(self._dsn_source)
        try:
            await handle.open()
            await handle.native_pool()
        except BaseException:
            # No holder may outlive a failed entry, or the next one would
            # find a handle that was never opened and a count above zero.
            await handle.release(timeout=timeout)
            raise
        self._handle, self._adapter = handle, adapter
        return handle, adapter

    async def release(self, timeout: Optional[float]) -> None:
        """
        Give the handle back, which closes its pool; do nothing when none is held.

        Args:
            timeout: seconds the close may take before the pool is closed by
                force.
        """
        handle = self._handle
        self._handle = self._adapter = None
        if handle is not None:
            await handle.release(timeout=timeout)

    def forget(self) -> None:
        """Let go of the handle and its pool without closing anything."""
        handle = self._handle
        self._handle = self._adapter = None
        if handle is not None:
            handle._forget()  # noqa: SLF001  # the hold and its handle are one unit


class ListenHold:
    """The handle and the listener a listen facade holds while it listens."""

    def __init__(
        self,
        make_adapter: Callable[[], DriverBase],
        dsn_source: Dsn,
    ) -> None:
        """
        Build a hold that is not listening.

        Args:
            make_adapter: builds the adapter, reading the facade's options now.
            dsn_source: the callable that returns the connection string.
        """
        self._make_adapter = make_adapter
        self._dsn_source = dsn_source
        self._handle: Optional[HandleBase[Any, Any]] = None
        self._listener: Optional[Listener] = None

    @property
    def listener(self) -> Optional[Listener]:
        """The listener held, or ``None`` when not listening."""
        return self._listener

    def native_connection(self) -> Optional[Any]:
        """Return the listener's own connection, or ``None`` when it has none."""
        # An attribute of each adapter's listener, outside the Listener
        # protocol: the core never reaches a driver's connection.
        return getattr(self._listener, "native_connection", None)

    async def start(self, channel: Identifier, timeout: Optional[float]) -> None:
        """
        Start listening on ``channel``; return once ``LISTEN`` is active.

        A hold that is listening already is stopped first, so a second start
        never leaves a connection behind.

        Args:
            channel: the channel to listen on.
            timeout: seconds a close may take.

        Raises:
            DatabaseConnectionError: if the connection string is missing or
                unreadable, or the connection or the ``LISTEN`` failed. Nothing
                is held then.
        """
        if self._handle is not None:
            await self.stop(timeout)
        handle = self._make_adapter().acquire(self._dsn_source)
        try:
            await handle.open()
            listener = handle.listener(channel)
            await listener.start()
        except BaseException:
            await handle.release(timeout=timeout)
            raise
        self._handle, self._listener = handle, listener

    async def stop(self, timeout: Optional[float]) -> None:
        """
        Close the listener, then give the handle back; do nothing when not listening.

        Args:
            timeout: seconds the close may take before it is done by force.
        """
        handle, listener = self._handle, self._listener
        self._handle = self._listener = None
        if handle is None:
            return
        try:
            if listener is not None:
                await listener.stop(timeout=timeout)
        finally:
            await handle.release(timeout=timeout)
