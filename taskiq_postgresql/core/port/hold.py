"""
What the core holds of a driver while it uses it.

``HandleHold`` keeps the handle of a store's pool for as long as the store is
open. ``ListenHold`` keeps the handle and the listener of one ``LISTEN``
connection for as long as it listens. Each asks the driver for a handle of its
own, so the holders of one driver (a store and a listener) each give theirs
back and the last one closes the pool.

This module depends on the protocols of the port and on nothing a driver
defines.
"""

import asyncio
import logging
from collections.abc import AsyncGenerator
from math import inf
from typing import Any, Final, Optional

from taskiq_postgresql.core.port.errors import LISTEN_NOT_OPEN, connection_error
from taskiq_postgresql.core.port.handle import HandleBase, LoopLock
from taskiq_postgresql.core.port.health import notifications
from taskiq_postgresql.core.port.protocol import Driver, Handle, Listener
from taskiq_postgresql.core.sql import Identifier
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import Dsn

logger = logging.getLogger(__name__)

_SQLSTATE_LENGTH: Final = 5


async def _finish(
    releasing: "asyncio.Future[None]",
    stopping: "Optional[asyncio.Future[None]]",
) -> Optional[asyncio.CancelledError]:
    """
    Wait until both futures are done, whatever happens to the caller.

    A cancelled caller cancels the listener's stop but still waits for the
    release, since an abandoned release leaves the pool open and its
    connections with it. ``asyncio.wait`` leaves its futures running when it is
    cancelled, so no task outlives this call.

    Returns:
        The cancellation the caller received, to raise once both are done, or
        ``None``.
    """
    cancelled: Optional[asyncio.CancelledError] = None
    pending = {future for future in (releasing, stopping) if future is not None}
    while pending:
        try:
            await asyncio.wait(pending)
        except asyncio.CancelledError as error:
            cancelled = error
            if stopping is not None:
                stopping.cancel()
        pending = {future for future in pending if not future.done()}
    return cancelled


def _error_of(future: "Optional[asyncio.Future[None]]") -> Optional[BaseException]:
    """
    Return the error a finished future ended with, or ``None``.

    A future its own coroutine cancelled ends with its ``CancelledError``,
    which counts as an error here: the caller was not the one to cancel it.
    """
    if future is None:
        return None
    try:
        return future.exception()
    except asyncio.CancelledError as error:
        return error


def _summary(error: BaseException) -> str:
    """
    Return the type of ``error`` and its SQLSTATE, and nothing it says.

    The text of a driver's error may carry the connection string, and the log
    is not the place the port's errors are redacted.
    """
    state = getattr(error, "sqlstate", None)
    if isinstance(state, str) and len(state) == _SQLSTATE_LENGTH:
        return f"{type(error).__name__} (SQLSTATE {state})"
    return type(error).__name__


class HandleHold:
    """The handle a store holds, and the driver that made it."""

    def __init__(self, driver: Driver, dsn_source: Dsn) -> None:
        """
        Build a hold with no handle.

        Args:
            driver: the driver that makes the handle.
            dsn_source: the connection string, or the callable that returns
                it; the same object each time, since a handle tells two
                callables apart by identity.
        """
        self._driver = driver
        self._dsn_source = dsn_source
        self._handle: Optional[Handle] = None
        self._opening = LoopLock()

    @property
    def handle(self) -> Optional[Handle]:
        """The handle held, or ``None``."""
        return self._handle

    def current_pool(self) -> Optional[Any]:
        """Return the native pool, or ``None`` when none was made."""
        handle = self._handle
        # The pool is the handle base's own: a handle that is not one has none
        # the core can see.
        return handle.current_pool() if isinstance(handle, HandleBase) else None

    def redacted(self, error: Exception) -> DatabaseConnectionError:
        """
        Return ``error`` as a connection error without the string or password.

        The string is read from the handle, in a frame that returns, so the
        caller keeps it in no local. The result has no cause; ``guarded`` and
        ``redacting`` raise it (see ``taskiq_postgresql.core.port.errors``).
        """
        handle = self._handle
        if isinstance(handle, HandleBase):
            return handle.redacted(error)
        return connection_error(error, "")

    async def enter(self, timeout: Optional[float]) -> tuple[Handle, Driver]:
        """
        Hold a handle with its native pool made; do nothing when one is held.

        Concurrent first calls open one handle.

        Args:
            timeout: seconds a close may take, if opening fails and the
                holder is given back.

        Returns:
            The handle and the driver that made it.

        Raises:
            DatabaseConnectionError: if the connection string is missing or
                unreadable, or the pool could not be made. Nothing is held
                then.
        """
        held = self._held()
        if held is not None:
            return held
        async with self._opening.get():
            held = self._held()
            if held is None:
                held = await self._open(timeout)
            return held

    def _held(self) -> Optional[tuple[Handle, Driver]]:
        handle = self._handle
        return None if handle is None else (handle, self._driver)

    async def _open(self, timeout: Optional[float]) -> tuple[Handle, Driver]:
        handle = self._driver.acquire(self._dsn_source)
        try:
            await handle.open()
            if isinstance(handle, HandleBase):
                # The pool is made now, where the first query would make it.
                await handle.native_pool()
        except BaseException:
            # No holder may outlive a failed entry, or the next one would
            # find a handle that was never opened and a count above zero.
            await handle.release(timeout=timeout)
            raise
        self._handle = handle
        return handle, self._driver

    async def release(self, timeout: Optional[float]) -> None:
        """
        Give the handle back, which closes its pool; do nothing when none is held.

        Args:
            timeout: seconds the close may take before the pool is closed by
                force.
        """
        handle, self._handle = self._handle, None
        if handle is not None:
            await handle.release(timeout=timeout)

    def forget(self) -> None:
        """Let go of the handle and its pool without closing anything."""
        handle, self._handle = self._handle, None
        if isinstance(handle, HandleBase):
            handle._forget()  # noqa: SLF001  # the hold and its handle are one unit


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
        Close the listener and give the handle back; do nothing when not listening.

        The two go at once: when this is the last holder of the handle, closing
        its pool and closing the connection of the listener each may take the
        whole ``timeout`` on a connection that does not answer, and one after
        the other they would take twice as long as the store's own close.

        The release always runs to the end, also when this call is cancelled:
        the cancellation stops the listener's close and is raised once the
        release is done. A ``CancelledError`` either child raises on its own
        is raised the same way, ahead of the other child's error. When both
        fail, the listener's error is raised with the release's error as its
        ``__cause__``, unless it has one of its own, and then the release's
        error is logged.

        Args:
            timeout: seconds the close may take before it is done by force.
        """
        handle, listener = self._handle, self._listener
        self._handle = self._listener = None
        if handle is None:
            return
        # The listener's close is scheduled first, so it takes its first step
        # before the release does, as it did under gather.
        stopping = (
            None
            if listener is None
            else asyncio.ensure_future(listener.stop(timeout=timeout))
        )
        releasing = asyncio.ensure_future(handle.release(timeout=timeout))
        cancelled = await _finish(releasing, stopping)
        listener_error = _error_of(stopping)
        release_error = _error_of(releasing)
        if cancelled is not None:
            raise cancelled
        # A cancellation a child raised on its own dominates the other child's
        # error, as one the caller sent does: it is not a failure to chain.
        for error in (listener_error, release_error):
            if isinstance(error, asyncio.CancelledError):
                raise error
        if listener_error is not None:
            if release_error is None:
                # Raised as it is, with its own cause and context.
                raise listener_error
            # The listener's error first, as when it was closed before the
            # release. The release's error rides on it as its cause, unless
            # it has one of its own, which is worth more: that one is logged.
            if listener_error.__cause__ is None:
                raise listener_error from release_error
            logger.warning(
                "the handle release failed too, after the listener stop: %s",
                _summary(release_error),
            )
            raise listener_error
        if release_error is not None:
            raise release_error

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
