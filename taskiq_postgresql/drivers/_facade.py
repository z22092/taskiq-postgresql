"""
What the driver facades share when they run on the port handle.

``PortQueryFacade`` and ``PortListenFacade`` hold the members the three query
facades and the three listen facades have in common; a facade supplies its
adapter (``_new_port``), its ``connection()`` and its own data methods.

A query facade keeps one handle for as long as it is entered (``HandleHold``);
a listen facade keeps one handle and its listener for as long as it listens
(``ListenHold``). Each takes a function that builds the adapter, called when
the hold has none, so the options the facade carries are read at that moment
and not when the facade was built. The connection string is read by the handle,
from the one callable the facade passes, when the handle opens.
"""

from abc import abstractmethod
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import AbstractAsyncContextManager
from math import inf
from types import TracebackType
from typing import Any, Generic, Optional, Protocol, TypeVar, Union

from typing_extensions import Self

from taskiq_postgresql.abc.driver import ListenDriver, QueryDriver
from taskiq_postgresql.core.port.errors import LISTEN_NOT_OPEN, connection_error
from taskiq_postgresql.core.port.facade import port_of
from taskiq_postgresql.core.port.handle import DriverBase, HandleBase, LoopLock
from taskiq_postgresql.core.port.health import notifications
from taskiq_postgresql.core.port.protocol import Driver, Listener
from taskiq_postgresql.core.sql import Identifier
from taskiq_postgresql.core.sql.catalog import AddedIndex, Column
from taskiq_postgresql.core.stores.startup import Session, start_driver, start_port
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import Dsn

PoolT = TypeVar("PoolT")
"""The native pool of a driver."""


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
        self._opening = LoopLock()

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
        caller keeps it in no local. The result has no cause; ``guarded`` and
        ``redacting`` raise it (see ``taskiq_postgresql.core.port.errors``).
        """
        handle = self._handle
        if handle is None:
            return connection_error(error, "")
        return handle.redacted(error)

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
        async with self._opening.get():
            held = self._held()
            if held is None:
                held = await self._open(timeout)
            return held

    def _held(self) -> Optional[tuple[HandleBase[Any, Any], Driver]]:
        handle, adapter = self._handle, self._adapter
        if handle is None or adapter is None:
            return None
        return handle, adapter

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


class PortQueryFacade(QueryDriver, Generic[PoolT]):
    """
    What the query facades of the three drivers share.

    A facade subclasses it with its native pool, decorates itself with
    ``port_facade``, and supplies ``_new_port``, ``_session``, ``connection()``
    and its data methods. Entering a facade makes the pool, so building one
    never connects.
    """

    def __init__(
        self,
        connection_string: str,
        table_name: Union[str, Identifier],
        columns: Sequence[Column],
        primary_key: Column,
        created_at: Optional[Column] = None,
        index_columns: Optional[Sequence[Column]] = None,
        run_migrations: bool = False,
        added_columns: Sequence[Column] = (),
        added_indexes: Sequence[AddedIndex] = (),
        **connection_kwargs: Any,
    ) -> None:
        """Initialize the backend."""
        super().__init__(
            connection_string,
            table_name,
            columns,
            primary_key,
            created_at,
            index_columns,
            run_migrations,
            added_columns,
            added_indexes,
            **connection_kwargs,
        )
        # Kept once: a bound method is a new object at every read, and a
        # handle tells two sources apart by identity.
        self._dsn_source = self._read_connection_string
        self._hold = HandleHold(self._new_port, self._dsn_source)

    def _read_connection_string(self) -> str:
        """Return the connection string; the handle reads it when it opens."""
        return self.connection_string

    @abstractmethod
    def _new_port(self) -> _PortAdapter:
        """Build the adapter, with the options as they are now."""

    @abstractmethod
    def _session(self) -> AbstractAsyncContextManager[Session]:
        """Lend one pooled connection in one transaction, for ``start_driver``."""

    @property
    def port_lease_timeout(self) -> Optional[float]:
        """
        Seconds a lend of a connection may wait, which the core reads.

        ``None``: the pool's own wait applies, or it has none. A facade whose
        pool takes the wait from ``query_timeout`` overrides this.
        """
        return None

    @property
    def port_encodes_before_lend(self) -> bool:
        """
        Whether this driver's own ``select`` shapes its values before the lend.

        ``False``: it shapes them inside the lend, where the lend converts the
        error. A facade whose ``select`` does it ahead overrides this.
        """
        return False

    @property
    def pool(self) -> Optional[PoolT]:
        """The native pool, or ``None`` while the driver holds none."""
        return self._hold.current_pool()

    @pool.setter
    def pool(self, value: Optional[PoolT]) -> None:
        # Only to let go of the pool without closing it.
        if value is not None:
            msg = "pool can only be set to None, which forgets it"
            raise TypeError(msg)
        self._hold.forget()

    async def __aenter__(self) -> Self:
        """Enter the context manager; the first entry makes the pool."""
        await self._hold.enter(self.query_timeout)
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        """Exit the context manager."""

    async def port_handle(self) -> tuple[HandleBase[Any, Any], Driver]:
        """
        Open the handle as entering the driver does, and return it.

        Returns:
            The handle and the adapter that made it, which a store drives.
        """
        return await self._hold.enter(self.query_timeout)

    async def on_startup(self) -> None:
        """Check the table, or migrate it; see ``QueryDriver.on_startup``."""
        # The port path is for the exact class: a subclass or a data method
        # swapped in keeps going through the driver's own methods.
        if port_of(self) is self:
            await start_port(self)
        else:
            await start_driver(self, self._session)

    async def on_shutdown(self) -> None:
        """
        Close the pool, if a query made it; nothing to close otherwise.

        By force once ``query_timeout`` runs out, where the driver can: see
        the adapter's ``_close_pool``.
        """
        await self._hold.release(self.query_timeout)


class PortListenFacade(ListenDriver):
    """
    What the listen facades of the three drivers share.

    A facade supplies ``_new_port`` and its ``connection`` property. The
    channel name is folded by the base class: ``LISTEN`` is sent with the
    folded one, so only that one receives the ``NOTIFY``.
    """

    def __init__(
        self,
        connection_string: str,
        channel_name: Union[str, Identifier],
        **connection_kwargs: Any,
    ) -> None:
        """Initialize the listen driver."""
        super().__init__(connection_string, channel_name, **connection_kwargs)
        # Kept once, see PortQueryFacade.
        self._dsn_source = self._read_connection_string
        self._hold = ListenHold(self._new_port, self._dsn_source)

    def _read_connection_string(self) -> str:
        """Return the connection string; the handle reads it when it opens."""
        return self.connection_string

    @abstractmethod
    def _new_port(self) -> DriverBase:
        """Build the adapter, with the options and the deadline as they are now."""

    async def on_startup(self) -> None:
        """Connect and ``LISTEN`` on the channel."""
        await self._hold.start(self.channel, self.query_timeout)

    async def on_shutdown(self) -> None:
        """
        Stop listening and close what listens.

        By force once ``query_timeout`` runs out, where the driver can.
        Nothing to do when it never opened or is already closed. Closing ends
        the ``LISTEN`` on the server, so there is no ``UNLISTEN`` round trip.
        """
        await self._hold.stop(self.query_timeout)

    async def __aiter__(self) -> AsyncGenerator[str, None]:
        """
        Yield each payload until the connection closes or fails a health check.

        The listener reads in rounds of ``health_check_interval`` seconds and
        checks the connection between two rounds.

        Raises:
            DatabaseConnectionError: if the listener is not open, was closed
                or lost, or does not answer the health check.
        """
        listener = self._hold.listener
        if listener is None:
            raise DatabaseConnectionError(LISTEN_NOT_OPEN)
        # None never checks; an interval that never ends says so to the listener.
        interval = self.health_check_interval
        async for payload in notifications(
            listener,
            interval=inf if interval is None else interval,
            timeout=self.query_timeout,
        ):
            yield payload
