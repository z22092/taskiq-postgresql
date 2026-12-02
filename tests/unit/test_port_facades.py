"""
The query facades and the listen hold on the port handle, with no database.

Each runs on a stand-in of its driver's pool and connection, put where the
adapter looks them up, so every test reads what the facade or the hold does
with the handle: how many holders it keeps, when it opens and closes the pool,
and what it shows of the connection. A driver is covered by adding a ``Stand``
to ``STANDS``.
"""

import asyncio
import importlib
import inspect
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from types import ModuleType
from typing import Any, NamedTuple, Optional

import pytest

from taskiq_postgresql.abc.query import Column, PrimaryKeyColumn
from taskiq_postgresql.core.port.facade import port_of
from taskiq_postgresql.core.port.handle import NOT_OPEN
from taskiq_postgresql.core.port.hold import ListenHold
from taskiq_postgresql.core.sql.identifier import as_identifier
from taskiq_postgresql.exceptions import DatabaseConnectionError
from tests.helpers import build_component, word

DSN = "postgresql://user@localhost/db"
CHANNEL = as_identifier("channel", what="channel name")
LISTEN_NOT_OPEN = "the LISTEN connection is not open"
TWICE = 2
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

    The pool of a query facade and the pool of a listen facade are the same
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
    """How one driver's facades are put on stand-ins."""

    extra: str
    query: str
    port_module: str
    port_class: str
    install: Callable[[pytest.MonkeyPatch, ModuleType], tuple[Pools, Connections]]
    # Whether the facade bounds its wait for a connection by ``query_timeout``:
    # asyncpg does. psqlpy's pool has no such wait, and psycopg's has its own
    # (the ``timeout`` option of the pool), which the facade leaves alone.
    bounds_the_wait: bool = True
    # Whether the driver's own ``select`` shapes its values before it lends a
    # connection: only psqlpy's does.
    encodes_before_lend: bool = False


def _install_asyncpg(
    monkeypatch: pytest.MonkeyPatch,
    module: ModuleType,
) -> tuple[Pools, Connections]:
    pools, connections = Pools(), Connections()
    # Where the adapter looks them up, at the moment it makes a pool or a
    # connection.
    monkeypatch.setattr(module, "create_pool", pools.create)
    monkeypatch.setattr(module, "connect", connections.connect)
    return pools, connections


def _install_psycopg(
    monkeypatch: pytest.MonkeyPatch,
    module: ModuleType,
) -> tuple[Pools, Connections]:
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


def _install_psqlpy(
    monkeypatch: pytest.MonkeyPatch,
    module: ModuleType,
) -> tuple[Pools, Connections]:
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
        "AsyncpgDriver",
        "taskiq_postgresql.drivers._asyncpg_port",
        "AsyncpgPortDriver",
        _install_asyncpg,
    ),
    Stand(
        "psycopg",
        "PsycopgDriver",
        "taskiq_postgresql.drivers._psycopg_port",
        "PsycopgPortDriver",
        _install_psycopg,
        bounds_the_wait=False,
    ),
    Stand(
        "psqlpy",
        "PsqlpyDriver",
        "taskiq_postgresql.drivers._psqlpy_port",
        "PsqlpyPortDriver",
        _install_psqlpy,
        bounds_the_wait=False,
        encodes_before_lend=True,
    ),
]


class Facades:
    """The facades of one driver on their stand-ins."""

    def __init__(
        self,
        stand: Stand,
        module: ModuleType,
        pools: Pools,
        connections: Connections,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        self.module = module
        self.bounds_the_wait = stand.bounds_the_wait
        self.encodes_before_lend = stand.encodes_before_lend
        self.pools = pools
        self.connections = connections
        self.port_module = importlib.import_module(stand.port_module)
        self.query_class = getattr(module, stand.query)
        self.adapters: list[Any] = []
        adapter_class = getattr(self.port_module, stand.port_class)
        adapters = self.adapters

        class Recording(adapter_class):  # type: ignore[misc, valid-type]
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                adapters.append(self)

        monkeypatch.setattr(self.port_module, stand.port_class, Recording)
        self.adapter_class = Recording
        # Without a deadline for the first LISTEN, as a facade with no
        # query_timeout had none; asyncpg has no such option.
        self._no_probe_deadline: dict[str, Any] = (
            {"listen_probe_timeout": None}
            if "listen_probe_timeout" in inspect.signature(adapter_class).parameters
            else {}
        )

    def query(self, dsn: str = DSN, **options: Any) -> Any:
        """Build the query facade."""
        key = PrimaryKeyColumn()
        return self.query_class(
            dsn,
            "t",
            columns=[key, Column("v", "TEXT")],
            primary_key=key,
            **options,
        )

    def listen(self, dsn: str = DSN, **options: Any) -> ListenHold:
        """Build the hold of a listener, over an adapter that lists its holders."""
        adapter = self.adapter_class(
            listen_options=options,
            **self._no_probe_deadline,
        )
        return ListenHold(adapter, dsn)


@pytest.fixture(params=STANDS, ids=lambda stand: stand.extra)
def facades(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> Facades:
    stand: Stand = request.param
    pytest.importorskip(stand.extra)
    module = importlib.import_module(f"taskiq_postgresql.drivers._{stand.extra}")
    pools, connections = stand.install(monkeypatch, module)
    return Facades(stand, module, pools, connections, monkeypatch)


def holders(adapter: Any) -> int:
    """The holders of the handle an adapter keeps, 0 when it keeps none."""
    handle = adapter._handle
    return 0 if handle is None else handle._holders


# The query facade.


@pytest.mark.anyio
async def test_when_entered_twice__then_one_holder_and_one_pool(
    facades: Facades,
) -> None:
    driver = facades.query()

    async with driver:
        async with driver:
            pass
        await driver.__aenter__()

    assert len(facades.pools.made) == 1
    assert len(facades.adapters) == 1
    assert holders(facades.adapters[0]) == 1
    await driver.on_shutdown()


@pytest.mark.anyio
async def test_when_entered_at_once__then_one_pool_is_made(facades: Facades) -> None:
    driver = facades.query()

    await asyncio.gather(*(driver.__aenter__() for _ in range(5)))

    assert len(facades.pools.made) == 1
    assert holders(facades.adapters[0]) == 1
    await driver.on_shutdown()


def test_when_entered_under_two_event_loops__then_each_gets_its_own_pool(
    facades: Facades,
) -> None:
    driver = facades.query()

    async def enter_and_shut_down() -> None:
        async with driver:
            assert driver.pool is not None
        await driver.on_shutdown()

    # The lock that serializes the first entry is made for the running loop: one
    # made in the constructor would be bound to the first loop on Python 3.10.
    asyncio.run(enter_and_shut_down())
    asyncio.run(enter_and_shut_down())

    assert len(facades.pools.made) == TWICE
    assert [pool.closed for pool in facades.pools.made] == [1, 1]


@pytest.mark.anyio
async def test_when_the_string_is_unreadable__then_nothing_is_held_and_entry_can_retry(
    facades: Facades,
) -> None:
    halves = (word(), word())
    driver = facades.query(f"postgresql://u:{halves[0]}@{halves[1]}@localhost/d")

    with pytest.raises(DatabaseConnectionError) as raised:
        await driver.__aenter__()

    assert halves[0] not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert holders(facades.adapters[0]) == 0
    assert driver.pool is None
    assert facades.pools.made == []
    driver.connection_string = DSN
    async with driver:
        assert driver.pool is facades.pools.made[0]
    assert holders(facades.adapters[1]) == 1
    await driver.on_shutdown()


@pytest.mark.anyio
async def test_when_the_pool_cannot_be_made__then_nothing_is_held_and_entry_can_retry(
    facades: Facades,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    driver = facades.query(dsn)
    facades.pools.fail = OSError(f"cannot connect with {dsn} as {password}")

    with pytest.raises(DatabaseConnectionError) as raised:
        await driver.__aenter__()

    assert str(raised.value) == "cannot connect with <connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert holders(facades.adapters[0]) == 0
    assert driver.pool is None
    facades.pools.fail = None
    async with driver:
        assert driver.pool is facades.pools.made[0]
    assert holders(facades.adapters[1]) == 1
    await driver.on_shutdown()


@pytest.mark.anyio
async def test_when_there_is_no_connection_string_yet__then_its_text_reaches_the_caller(
    facades: Facades,
) -> None:
    driver = facades.query("")

    with pytest.raises(DatabaseConnectionError, match="No connection string yet"):
        await driver.__aenter__()

    assert holders(facades.adapters[0]) == 0
    driver.connection_string = DSN
    async with driver:
        assert facades.pools.made[0].dsn == DSN
    await driver.on_shutdown()


@pytest.mark.anyio
async def test_the_options_are_read_when_the_pool_is_made(facades: Facades) -> None:
    driver = facades.query()
    driver.connection_kwargs.update(min_size=3)

    async with driver:
        pass

    assert facades.pools.made[0].options == {"min_size": 3}
    await driver.on_shutdown()


@pytest.mark.anyio
async def test_the_pool_is_the_one_the_handle_holds(facades: Facades) -> None:
    driver = facades.query()
    assert driver.pool is None

    async with driver:
        assert driver.pool is facades.pools.made[0]
    assert driver.pool is facades.pools.made[0]

    await driver.on_shutdown()
    assert driver.pool is None


@pytest.mark.anyio
async def test_when_the_pool_is_set_to_none__then_it_is_forgotten_not_closed(
    facades: Facades,
) -> None:
    driver = facades.query()
    async with driver:
        pass

    driver.pool = None

    assert driver.pool is None
    assert facades.pools.made[0].closed == 0
    assert facades.pools.made[0].terminated == 0
    await driver.on_shutdown()
    assert facades.pools.made[0].closed == 0
    async with driver:
        assert driver.pool is facades.pools.made[1]
    await driver.on_shutdown()


@pytest.mark.anyio
async def test_when_the_pool_is_set_to_anything_else__then_it_raises(
    facades: Facades,
) -> None:
    driver = facades.query()
    async with driver:
        pass

    with pytest.raises(TypeError):
        driver.pool = object()

    assert driver.pool is facades.pools.made[0]
    await driver.on_shutdown()


@pytest.mark.anyio
async def test_when_shut_down__then_the_pool_closes_once(facades: Facades) -> None:
    driver = facades.query()
    async with driver:
        pass

    await driver.on_shutdown()
    await driver.on_shutdown()

    assert facades.pools.made[0].closed == 1
    assert driver.pool is None


@pytest.mark.anyio
async def test_when_never_entered__then_shutdown_does_nothing(
    facades: Facades,
) -> None:
    driver = facades.query()

    await driver.on_shutdown()

    assert facades.pools.made == []
    assert driver.pool is None


@pytest.mark.anyio
async def test_when_an_entry_failed__then_shutdown_does_nothing(
    facades: Facades,
) -> None:
    driver = facades.query("")
    with pytest.raises(DatabaseConnectionError):
        await driver.__aenter__()

    await driver.on_shutdown()

    assert facades.pools.made == []


@pytest.mark.anyio
async def test_a_connection_is_lent_for_query_timeout(facades: Facades) -> None:
    driver = facades.query()
    driver.query_timeout = QUERY_TIMEOUT
    async with driver, driver.connection() as connection:
        assert connection is facades.pools.made[0].lent[0]
        # A pool that has its own wait, or none, is asked for none: ``None``,
        # not a deadline that would be new.
        assert connection.timeout == (
            QUERY_TIMEOUT if facades.bounds_the_wait else None
        )
    await driver.on_shutdown()


@pytest.mark.anyio
async def test_both_paths_ask_the_pool_for_the_same_wait(facades: Facades) -> None:
    driver = facades.query()
    driver.query_timeout = QUERY_TIMEOUT
    expected = QUERY_TIMEOUT if facades.bounds_the_wait else None

    async with driver:
        # The driver's own path, then the port's, with the wait the facade
        # tells the core to lend for.
        async with driver.connection():
            pass
        handle, _ = await driver.port_handle()
        async with handle.connection(timeout=driver.port_lease_timeout):
            pass

    assert driver.port_lease_timeout == expected
    assert [lent.timeout for lent in facades.pools.made[0].lent] == [expected] * TWICE
    await driver.on_shutdown()


@pytest.mark.anyio
async def test_the_facade_declares_where_its_select_encodes(facades: Facades) -> None:
    driver = facades.query()

    assert driver.port_encodes_before_lend is facades.encodes_before_lend


@pytest.mark.anyio
async def test_when_the_pool_is_not_open__then_connection_refuses(
    facades: Facades,
) -> None:
    driver = facades.query()

    with pytest.raises(DatabaseConnectionError) as raised:
        async with driver.connection():
            pass

    assert str(raised.value) == NOT_OPEN
    assert facades.pools.made == []


@pytest.mark.anyio
async def test_port_handle_opens_the_handle_and_returns_it_with_its_adapter(
    facades: Facades,
) -> None:
    driver = facades.query()

    handle, adapter = await driver.port_handle()
    again, same_adapter = await driver.port_handle()

    assert (again, same_adapter) == (handle, adapter)
    assert adapter is facades.adapters[0]
    assert handle.current_pool() is driver.pool is facades.pools.made[0]
    assert holders(adapter) == 1
    await driver.on_shutdown()
    assert driver.pool is None


def test_the_facade_is_its_own_port_and_a_subclass_is_not(facades: Facades) -> None:
    driver = facades.query()

    class Child(facades.query_class):  # type: ignore[name-defined]
        pass

    assert port_of(driver) is driver
    assert (
        port_of(
            Child(
                DSN,
                "t",
                columns=[],
                primary_key=PrimaryKeyColumn(),
            ),
        )
        is None
    )


# The listen facade.


@pytest.mark.anyio
async def test_before_it_starts__the_connection_is_none_and_read_only(
    facades: Facades,
) -> None:
    hold = facades.listen()

    assert hold.native_connection() is None


@pytest.mark.anyio
async def test_before_it_starts__iterating_says_the_connection_is_not_open(
    facades: Facades,
) -> None:
    store = build_component("broker")._store

    with pytest.raises(DatabaseConnectionError) as raised:
        await store.payloads().__anext__()

    assert str(raised.value) == LISTEN_NOT_OPEN


@pytest.mark.anyio
async def test_when_started__the_connection_is_the_listeners_and_stopping_closes_it(
    facades: Facades,
) -> None:
    hold = facades.listen(application_name="x")

    await hold.start(CHANNEL, 1.0)

    connection = facades.connections.made[0]
    assert hold.native_connection() is connection
    assert connection.listening == ["channel"]
    assert connection.dsn == DSN
    assert connection.options == {"application_name": "x"}
    await hold.stop(1.0)
    assert connection.closed
    assert hold.native_connection() is None
    await hold.stop(1.0)
    assert len(facades.connections.made) == 1


@pytest.mark.anyio
async def test_it_starts_again_after_it_was_shut_down(facades: Facades) -> None:
    hold = facades.listen()

    await hold.start(CHANNEL, None)
    await hold.stop(None)
    await hold.start(CHANNEL, None)

    assert len(facades.connections.made) == TWICE
    assert hold.native_connection() is facades.connections.made[1]
    assert holders(facades.adapters[0]) == 1
    await hold.stop(None)


@pytest.mark.anyio
async def test_when_started_twice__then_the_first_connection_is_closed(
    facades: Facades,
) -> None:
    hold = facades.listen()

    await hold.start(CHANNEL, None)
    await hold.start(CHANNEL, None)

    first, second = facades.connections.made
    assert first.closed
    assert not second.is_closed()
    assert hold.native_connection() is second
    await hold.stop(None)


@pytest.mark.anyio
async def test_when_the_string_is_unreadable__then_the_listener_holds_nothing(
    facades: Facades,
) -> None:
    halves = (word(), word())
    hold = facades.listen(f"postgresql://u:{halves[0]}@{halves[1]}@localhost/d")

    with pytest.raises(DatabaseConnectionError) as raised:
        await hold.start(CHANNEL, None)

    assert halves[0] not in str(raised.value)
    assert raised.value.__context__ is None
    assert holders(facades.adapters[0]) == 0
    assert facades.connections.made == []
    assert hold.native_connection() is None
    await hold.stop(None)


@pytest.mark.anyio
async def test_when_the_connection_fails__then_the_error_is_redacted_and_nothing_held(
    facades: Facades,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    hold = facades.listen(dsn)
    facades.connections.fail = OSError(f"cannot connect with {dsn} as {password}")

    with pytest.raises(DatabaseConnectionError) as raised:
        await hold.start(CHANNEL, None)

    assert str(raised.value) == "cannot connect with <connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert holders(facades.adapters[0]) == 0
    assert hold.native_connection() is None
    facades.connections.fail = None
    await hold.start(CHANNEL, None)
    assert hold.native_connection() is facades.connections.made[0]
    await hold.stop(None)


@pytest.mark.anyio
async def test_when_listen_fails__then_the_connection_is_closed_and_nothing_is_held(
    facades: Facades,
) -> None:
    password = word()
    hold = facades.listen(f"postgresql://u:{password}@localhost/d")
    facades.connections.fail_listen = RuntimeError(f"refused for {password}")

    with pytest.raises(DatabaseConnectionError) as raised:
        await hold.start(CHANNEL, None)

    assert password not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert facades.connections.made[0].is_closed()
    assert holders(facades.adapters[0]) == 0
    assert hold.native_connection() is None


@pytest.mark.anyio
async def test_when_the_start_is_cancelled__then_the_connection_is_closed_and_none_held(
    facades: Facades,
) -> None:
    hold = facades.listen()
    facades.connections.hold_listen = asyncio.Event()

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(hold.start(CHANNEL, None), 0.05)

    assert facades.connections.made[0].is_closed()
    assert holders(facades.adapters[0]) == 0
    assert hold.native_connection() is None
