"""
What the core holds of a driver while it uses it.

``ListenHold`` keeps the handle and the listener of one ``LISTEN`` connection
for as long as it listens. It asks the driver for a handle of its own, so the
holders of one driver (a store and this hold) each give theirs back and the
last one closes the pool.

This module depends on the protocols of the port and on nothing a driver
defines.
"""

from collections.abc import AsyncGenerator
from math import inf
from typing import Any, Optional

from taskiq_postgresql.core.port.errors import LISTEN_NOT_OPEN
from taskiq_postgresql.core.port.health import notifications
from taskiq_postgresql.core.port.protocol import Driver, Handle, Listener
from taskiq_postgresql.core.sql import Identifier
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import Dsn


class ListenHold:
    """The handle and the listener a ``LISTEN`` connection holds while it listens."""

    def __init__(self, driver: Driver, dsn_source: Dsn) -> None:
        """
        Build a hold that is not listening.

        Args:
            driver: the driver that makes the handle of the listener.
            dsn_source: the connection string, or the callable that returns it.
        """
        self._driver = driver
        self._dsn_source = dsn_source
        self._handle: Optional[Handle] = None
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
        handle = self._driver.acquire(self._dsn_source)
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

    async def payloads(
        self,
        *,
        interval: Optional[float],
        timeout: Optional[float],
    ) -> AsyncGenerator[str, None]:
        """
        Yield each payload until the connection closes or fails a health check.

        The listener reads in rounds of ``interval`` seconds and the connection
        is checked between two rounds.

        Args:
            interval: seconds of silence before the connection is checked;
                ``None`` never checks.
            timeout: seconds the check and the close of a failed connection
                get; ``None`` waits for as long as it takes.

        Yields:
            Each payload, as the driver received it.

        Raises:
            DatabaseConnectionError: if the listener is not open, was closed
                or lost, or does not answer the health check.
        """
        listener = self._listener
        if listener is None:
            raise DatabaseConnectionError(LISTEN_NOT_OPEN)
        # None never checks; an interval that never ends says so to the listener.
        async for payload in notifications(
            listener,
            interval=inf if interval is None else interval,
            timeout=timeout,
        ):
            yield payload
