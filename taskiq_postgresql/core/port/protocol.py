"""
The protocols of the driver port.

A ``Driver`` hands out a ``Handle`` for one connection string; a ``Handle``
lends ``Connection`` objects and builds ``Listener`` objects. The core sends
only ``Statement`` and ``Script`` objects, and binds only values it encoded
through ``Driver.encode``.

One signature differs from the driver contract of ADR 0007: ``Listener``
has ``receive(idle=...)`` where the ADR has ``__aiter__``. ``receive`` yields
each payload, and ``None`` after ``idle`` seconds without one, so that the
health check loop lives in the core (``health.notifications``) instead of in
each driver.

``timeout`` of ``connection``, ``stop``, ``ping`` and ``release`` is optional,
since a driver's ``query_timeout`` can be ``None``, which means no deadline.
"""

from collections.abc import AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager
from typing import (
    Any,
    Callable,
    NamedTuple,
    Optional,
    Protocol,
    Union,
    runtime_checkable,
)

from taskiq_postgresql.core.sql import Identifier, ParamType, Script, Statement

Row = dict[str, Any]
"""One result row, keyed by the column names of ``Statement.columns``."""


class Capabilities(NamedTuple):
    """What a driver can do beyond the common ground."""

    abort: bool
    """Whether one connection can be dropped without waiting for the server."""


class Connection(Protocol):
    """One connection, lent by a handle."""

    async def fetch(self, statement: Statement, params: Sequence[object]) -> list[Row]:
        """Run ``statement`` with ``params`` and return its rows."""
        ...

    async def execute(self, statement: Statement, params: Sequence[object]) -> None:
        """Run ``statement`` with ``params`` and discard its rows."""
        ...

    async def run_script(self, script: Script) -> None:
        """Run ``script``: DDL, with no parameters."""
        ...

    def transaction(self) -> AbstractAsyncContextManager["Connection"]:
        """Open a transaction on this connection."""
        ...

    async def abort(self) -> None:
        """
        Drop the connection without waiting for the server.

        Raises:
            NotImplementedError: unless ``Capabilities.abort`` is true.
        """
        ...


class Listener(Protocol):
    """A dedicated connection listening on one channel."""

    async def start(self) -> None:
        """Return once ``LISTEN`` is active."""
        ...

    async def stop(self, *, timeout: Optional[float]) -> None:
        """Close the connection, giving up the wait after ``timeout`` seconds."""
        ...

    async def ping(self, *, timeout: Optional[float]) -> None:
        """Repeat ``LISTEN`` to prove the connection answers within ``timeout``."""
        ...

    def receive(self, *, idle: float) -> AsyncIterator[Optional[str]]:
        """Yield each payload, and ``None`` after ``idle`` seconds without one."""
        ...


class Handle(Protocol):
    """What a driver keeps open for one connection string."""

    async def open(self) -> None:
        """Resolve the connection string and open the pool, for the first holder."""
        ...

    def connection(
        self,
        *,
        timeout: Optional[float],
    ) -> AbstractAsyncContextManager[Connection]:
        """
        Lend a connection, waiting at most ``timeout`` seconds for one.

        ``None`` waits for as long as it takes.
        """
        ...

    def listener(self, channel: Identifier) -> Listener:
        """Build a listener for ``channel``."""
        ...

    async def release(self, *, timeout: Optional[float]) -> None:
        """Let go of the handle; the last holder closes the pool."""
        ...


class Codec(Protocol):
    """The part of a driver that shapes values by type."""

    def encode(self, value: object, type_: ParamType) -> object:
        """Return ``value`` as the driver binds a parameter of ``type_``."""
        ...

    def decode(self, value: object, type_: ParamType) -> object:
        """Return a column of ``type_`` as the driver returned it, decoded."""
        ...


@runtime_checkable
class Driver(Codec, Protocol):
    """
    A PostgreSQL driver, as the core sees it.

    ``isinstance`` tells whether an object has the members of a driver: the
    names and types of its methods are not checked.
    """

    name: str
    capabilities: Capabilities

    def acquire(self, dsn_source: Union[str, Callable[[], str]]) -> Handle:
        """Return the handle for ``dsn_source``, a string or a callable."""
        ...
