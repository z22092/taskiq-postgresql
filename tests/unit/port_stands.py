"""
Stand-ins of each driver's pool and connection, put where the adapter looks them up.

Tests read what a hold or a link does with the handle: how many holders it
keeps, when it opens and closes the pool, and what it shows of the connection.
A driver is covered by adding a ``Stand`` to ``STANDS``; the ``rig`` fixture
runs a test once per installed driver.
"""

import asyncio
import importlib
import inspect
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from typing import Any, NamedTuple, Optional

import pytest

from taskiq_postgresql.core.port.hold import ListenHold

DSN = "postgresql://user@localhost/db"
QUERY_TIMEOUT = 2.5


class FakeConnection:
    """What a pool lends: it only records the wait it was asked for."""

    def __init__(self, timeout: Optional[float]) -> None:
        self.timeout = timeout


class FakePool:
    """A pool that connects to nothing and counts its closes."""

    def __init__(self, dsn: str, options: dict[str, Any]) -> None:
        self.dsn = dsn
        self.options = options
        self.closed = 0
        self.terminated = 0
        self.lent: list[FakeConnection] = []

    async def close(self) -> None:
        """Count a graceful close."""
        self.closed += 1

    def terminate(self) -> None:
        """Count a close by force."""
        self.terminated += 1

    @asynccontextmanager
    async def acquire(
        self,
        *,
        timeout: Optional[float] = None,
    ) -> AsyncGenerator[FakeConnection, None]:
        """Lend a connection that remembers the wait it was asked for."""
        connection = FakeConnection(timeout)
        self.lent.append(connection)
        yield connection


class Pools:
    """The pools the stand-in made, and the failure it should raise instead."""

    def __init__(self) -> None:
        self.made: list[FakePool] = []
        self.fail: Optional[Exception] = None

    async def create(self, dsn: str, **options: Any) -> FakePool:
        """Stand in for the driver's pool factory."""
        if self.fail is not None:
            raise self.fail
        pool = FakePool(dsn, options)
        self.made.append(pool)
        return pool


class FakeListening:
    """A LISTEN connection that connects to nothing."""

    def __init__(self, dsn: str, options: dict[str, Any]) -> None:
        self.dsn = dsn
        self.options = options
        self.closed = False
        self.terminated = False
        self.listening: list[str] = []
        self.hold_listen: Optional[asyncio.Event] = None
        self.fail_listen: Optional[Exception] = None

    def is_closed(self) -> bool:
        """Tell whether the connection was closed or terminated."""
        return self.closed or self.terminated

    async def add_listener(self, channel: str, callback: Any) -> None:
        """Record the channel, after the hold or the failure the test set."""
        if self.hold_listen is not None:
            await self.hold_listen.wait()
        if self.fail_listen is not None:
            raise self.fail_listen
        self.listening.append(channel)

    def add_termination_listener(self, callback: Any) -> None:
        """Accept the callback and never call it."""

    async def close(self, *, timeout: Optional[float] = None) -> None:
        """Close."""
        self.closed = True

    def terminate(self) -> None:
        """Close by force."""
        self.terminated = True


class FakePsycopgPool(FakePool):
    """psycopg's pool: made closed, opened by its first borrow."""

    def __init__(self, dsn: str, options: dict[str, Any]) -> None:
        super().__init__(dsn, options)
        self.opened = 0

    async def open(self) -> None:
        """Count an open; a pool already open ignores it."""
        self.opened += 1

    async def close(self, timeout: Optional[float] = None) -> None:  # type: ignore[override]
        """Count a close."""
        self.closed += 1

    def connection(self, *, timeout: Optional[float] = None) -> Any:
        """Lend a connection that remembers the wait it was asked for."""
        return self.acquire(timeout=timeout)


class FakePsycopgListening(FakeListening):
    """A psycopg connection that connects to nothing."""

    async def execute(self, text: str) -> None:
        """Record the channel of a ``LISTEN``."""
        await self.add_listener(text.removeprefix("LISTEN "), None)

    async def close(self) -> None:  # type: ignore[override]
        """Close."""
        self.closed = True


class FakePsqlpyListener:
    """A psqlpy listener whose connection connects to nothing."""

    def __init__(self, pool: "FakePsqlpyPool") -> None:
        self.pool = pool
        self.connection = self
        self.shut_down = False

    async def add_callback(self, channel: str, callback: Any) -> None:
        """Record the channel, after the hold or the failure the test set."""
        await self.pool.add_listener(channel, callback)

    async def startup(self) -> None:
        """Start."""

    async def execute(self, text: str) -> None:
        """Answer the ``LISTEN`` the adapter sends on the listener's connection."""

    async def shutdown(self) -> None:
        """Shut down."""
        self.shut_down = True

    async def __aiter__(self) -> AsyncGenerator[Any, None]:
        """Wait for a notification that never comes, until cancelled."""
        await asyncio.Event().wait()
        yield None


class FakePsqlpyPool(FakeListening, FakePool):
    """
    psqlpy's pool, built at once and closed without a round trip.

    The pool of a store's handle and the pool of a listener are the same
    stand-in: a pool counts its closes, and a listener of it records the
    channel it listens on.
    """

    def __init__(self, dsn: str, options: dict[str, Any]) -> None:
        FakePool.__init__(self, dsn, options)
        FakeListening.__init__(self, dsn, options)

    def close(self) -> None:  # type: ignore[override]
        """Count a close; ``closed`` is how many there were."""
        self.closed += 1  # type: ignore[assignment, operator]

    def is_closed(self) -> bool:
        """Tell whether the pool was closed."""
        return bool(self.closed)

    def listener(self) -> FakePsqlpyListener:
        """Build a listener on this pool."""
        return FakePsqlpyListener(self)


class Connections:
    """The LISTEN connections the stand-in made, and how the next one behaves."""

    def __init__(self) -> None:
        self.made: list[FakeListening] = []
        self.factory: Callable[[str, dict[str, Any]], FakeListening] = FakeListening
        self.fail: Optional[Exception] = None
        self.fail_listen: Optional[Exception] = None
        self.hold_listen: Optional[asyncio.Event] = None

    async def connect(self, dsn: str, **options: Any) -> FakeListening:
        """Stand in for the driver's connect."""
        if self.fail is not None:
            raise self.fail
        connection = self.factory(dsn, options)
        connection.fail_listen = self.fail_listen
        connection.hold_listen = self.hold_listen
        self.made.append(connection)
        return connection


class Stand(NamedTuple):
    """How one driver is put on stand-ins."""

    extra: str
    port_module: str
    port_class: str
    install: Callable[[pytest.MonkeyPatch], tuple[Pools, Connections]]
    # Whether the driver bounds its wait for a connection by ``query_timeout``:
    # asyncpg does. psqlpy's pool has no such wait, and psycopg's has its own
    # (the ``timeout`` option of the pool), which the driver leaves alone.
    bounds_the_wait: bool = True
    # Whether a read's values are shaped before the connection is lent: only
    # psqlpy's are.
    encodes_before_lend: bool = False


def _install_asyncpg(monkeypatch: pytest.MonkeyPatch) -> tuple[Pools, Connections]:
    module = importlib.import_module("taskiq_postgresql.drivers._asyncpg")
    pools, connections = Pools(), Connections()
    # Where the adapter looks them up, at the moment it makes a pool or a
    # connection.
    monkeypatch.setattr(module, "create_pool", pools.create)
    monkeypatch.setattr(module, "connect", connections.connect)
    return pools, connections


def _install_psycopg(monkeypatch: pytest.MonkeyPatch) -> tuple[Pools, Connections]:
    from psycopg import AsyncRawCursor  # noqa: PLC0415

    pools, connections = Pools(), Connections()
    connections.factory = FakePsycopgListening
    port_module = importlib.import_module("taskiq_postgresql.drivers._psycopg_port")

    def make_pool(
        dsn: str,
        *,
        kwargs: dict[str, Any],
        open: bool,
        **options: Any,
    ) -> FakePsycopgPool:
        # Entering the driver never connects: the pool is made closed.
        assert open is False
        assert kwargs == {"cursor_factory": AsyncRawCursor}
        if pools.fail is not None:
            raise pools.fail
        pool = FakePsycopgPool(dsn, options)
        pools.made.append(pool)
        return pool

    class Connecting:
        @staticmethod
        async def connect(dsn: str, **options: Any) -> FakeListening:
            assert options.pop("autocommit") is True
            assert options.pop("cursor_factory") is AsyncRawCursor
            return await connections.connect(dsn, **options)

    # Where the adapter looks them up, at the moment it makes a pool or a
    # connection.
    monkeypatch.setattr(port_module, "AsyncConnectionPool", make_pool)
    monkeypatch.setattr(port_module, "AsyncConnection", Connecting)
    return pools, connections


def _install_psqlpy(monkeypatch: pytest.MonkeyPatch) -> tuple[Pools, Connections]:
    from psqlpy.exceptions import ConnectionPoolBuildError  # noqa: PLC0415

    pools, connections = Pools(), Connections()
    port_module = importlib.import_module("taskiq_postgresql.drivers._psqlpy_port")

    def make_pool(dsn: str, **options: Any) -> FakePsqlpyPool:
        failure = pools.fail or connections.fail
        if failure is not None:
            # The one error psqlpy raises that can quote the string.
            raise ConnectionPoolBuildError(str(failure))
        pool = FakePsqlpyPool(dsn, options)
        pool.fail_listen = connections.fail_listen
        pool.hold_listen = connections.hold_listen
        pools.made.append(pool)
        connections.made.append(pool)
        return pool

    # Where the adapter looks it up, at the moment it makes a pool.
    monkeypatch.setattr(port_module, "ConnectionPool", make_pool)
    # psqlpy has no parser of its own: the handle builds a pool with no option
    # to read the string, which would count as one of the stand's pools. What
    # it does with a string psqlpy cannot read is covered, against psqlpy
    # itself, by test_unreadable_dsn.py.
    monkeypatch.setattr(port_module.PsqlpyHandle, "_readable", lambda self: True)
    # Every failure of the stand's pool is the error that quotes the string.
    monkeypatch.setattr(port_module, "is_dsn_parse_error", lambda error: True)
    return pools, connections


STANDS = [
    Stand(
        "asyncpg",
        "taskiq_postgresql.drivers._asyncpg_port",
        "AsyncpgDriver",
        _install_asyncpg,
    ),
    Stand(
        "psycopg",
        "taskiq_postgresql.drivers._psycopg_port",
        "PsycopgDriver",
        _install_psycopg,
        bounds_the_wait=False,
    ),
    Stand(
        "psqlpy",
        "taskiq_postgresql.drivers._psqlpy_port",
        "PsqlpyDriver",
        _install_psqlpy,
        bounds_the_wait=False,
        encodes_before_lend=True,
    ),
]


class Rig:
    """One driver's adapter and its stand-ins."""

    def __init__(
        self,
        stand: Stand,
        pools: Pools,
        connections: Connections,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        self.bounds_the_wait = stand.bounds_the_wait
        self.encodes_before_lend = stand.encodes_before_lend
        self.pools = pools
        self.connections = connections
        self.port_module = importlib.import_module(stand.port_module)
        self.adapters: list[Any] = []
        adapter_class = getattr(self.port_module, stand.port_class)
        adapters = self.adapters

        class Recording(adapter_class):  # type: ignore[misc, valid-type]
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                adapters.append(self)

        monkeypatch.setattr(self.port_module, stand.port_class, Recording)
        self.adapter_class = Recording
        # Without a deadline for the first LISTEN; asyncpg has no such option.
        self._no_probe_deadline: dict[str, Any] = (
            {"listen_probe_timeout": None}
            if "listen_probe_timeout" in inspect.signature(adapter_class).parameters
            else {}
        )

    def listen(self, dsn: str = DSN, **options: Any) -> ListenHold:
        """Build the hold of a listener, over an adapter that lists its holders."""
        adapter = self.adapter_class(
            listen_options=options,
            **self._no_probe_deadline,
        )
        return ListenHold(adapter, dsn)


@pytest.fixture(params=STANDS, ids=lambda stand: stand.extra)
def rig(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> Rig:
    stand: Stand = request.param
    pytest.importorskip(stand.extra)
    pools, connections = stand.install(monkeypatch)
    return Rig(stand, pools, connections, monkeypatch)


def holders(adapter: Any) -> int:
    """The holders of the handle an adapter keeps, 0 when it keeps none."""
    handle = adapter._handle
    return 0 if handle is None else handle._holders
