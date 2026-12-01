"""
What only the psqlpy facades do, with no database.

The pool and the listener are stand-ins put where the adapter looks them up.
``test_port_facades.py`` covers what every facade does with its handle; here
are the errors the query facade converts, the wait for a connection that has no
deadline, the pool options psqlpy refuses, and the errors of the listen
facade's pool and listener, which psqlpy raises from places the other drivers
do not have.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, Optional

import pytest

pytest.importorskip("psqlpy")

from psqlpy.exceptions import ConnectionExecuteError, ConnectionPoolBuildError

from taskiq_postgresql.abc.query import Column, PrimaryKeyColumn
from taskiq_postgresql.drivers import _psqlpy, _psqlpy_port
from taskiq_postgresql.exceptions import DatabaseConnectionError
from tests.helpers import word
from tests.unit.test_port_facades import (
    FakePsqlpyListener,
    FakePsqlpyPool,
    _install_psqlpy,
)

pytestmark = pytest.mark.anyio

DSN = "postgresql://user@localhost/db"
SOON = 0.3
# The LISTEN of the start and the first probe.
PROBES_THAT_ANSWER = 2


class LendingPool(FakePsqlpyPool):
    """A pool that lends a connection, fails to, or waits until it is told to."""

    def __init__(self, dsn: str, options: dict[str, Any]) -> None:
        super().__init__(dsn, options)
        self.fail: Optional[Exception] = None
        self.wait: Optional[asyncio.Event] = None

    @asynccontextmanager  # type: ignore[override]
    async def acquire(  # type: ignore[override]
        self,
    ) -> AsyncGenerator[object, None]:
        """Lend a connection, or fail as the pool does when it cannot."""
        if self.wait is not None:
            await self.wait.wait()
        if self.fail is not None:
            raise self.fail
        connection = object()
        self.lent.append(connection)  # type: ignore[arg-type]
        yield connection


class EndingListener(FakePsqlpyListener):
    """A listener whose iteration ends, or fails, as the server ended it."""

    def __init__(self, pool: FakePsqlpyPool, ending: Optional[Exception]) -> None:
        super().__init__(pool)
        self.ending = ending

    async def __aiter__(self) -> AsyncGenerator[Any, None]:  # type: ignore[override]
        """End the iteration at once, with the error the test set, if any."""
        if self.ending is not None:
            raise self.ending
        return
        yield


class Stand:
    """The psqlpy facades on stand-ins."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.pools, self.connections = _install_psqlpy(monkeypatch, _psqlpy)
        self.monkeypatch = monkeypatch
        self.fail: Optional[Exception] = None
        self.wait: Optional[asyncio.Event] = None
        self.ending: Optional[Exception] = None
        self.ends = False
        self._make_pool = _psqlpy_port.ConnectionPool
        monkeypatch.setattr(_psqlpy_port, "ConnectionPool", self._lending)

    def _lending(self, dsn: str, **options: Any) -> LendingPool:
        made = self._make_pool(dsn, **options)
        pool = LendingPool(dsn, made.options)
        pool.fail, pool.wait = self.fail, self.wait
        pool.fail_listen, pool.hold_listen = (
            made.fail_listen,
            made.hold_listen,
        )
        if self.ends:
            ending = self.ending
            pool.listener = lambda: EndingListener(pool, ending)  # type: ignore[method-assign]
        self.pools.made[-1] = pool
        self.connections.made[-1] = pool
        return pool

    def refuse_pools(self, error: Exception) -> None:
        """Make psqlpy raise ``error`` when a pool is built."""

        def make(dsn: str, **options: Any) -> None:
            raise error

        self.monkeypatch.setattr(_psqlpy_port, "ConnectionPool", make)

    def query(self, dsn: str = DSN, **options: Any) -> Any:
        """Build the query facade."""
        key = PrimaryKeyColumn()
        return _psqlpy.PsqlpyDriver(
            dsn,
            "t",
            columns=[key, Column("v", "TEXT")],
            primary_key=key,
            **options,
        )

    def listen(self, dsn: str = DSN, **options: Any) -> Any:
        """Build the listen facade."""
        return _psqlpy.PsqlpyListenDriver(dsn, "channel", **options)


@pytest.fixture
def stand(monkeypatch: pytest.MonkeyPatch) -> Stand:
    return Stand(monkeypatch)


# The pool options psqlpy refuses.


async def test_when_psqlpy_refuses_an_option__then_its_error_is_kept() -> None:
    driver = _psqlpy.PsqlpyDriver(
        DSN,
        "t",
        columns=[PrimaryKeyColumn()],
        primary_key=PrimaryKeyColumn(),
        max_db_pool_size=0,
    )

    with pytest.raises(Exception, match="Maximum database pool size") as raised:
        await driver.__aenter__()

    assert not isinstance(raised.value, DatabaseConnectionError)
    assert driver.pool is None
    assert driver._hold.handle is None
    driver.connection_kwargs.update(max_db_pool_size=2)
    async with driver:
        assert driver.pool is not None
    await driver.on_shutdown()
    assert driver.pool is None


# The errors raised inside the block of connection().


async def test_an_error_inside_the_block__is_a_connection_error_without_the_string(
    stand: Stand,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    driver = stand.query(dsn)
    failed = ConnectionExecuteError(f"connection to {dsn} as {password} refused")

    with pytest.raises(DatabaseConnectionError) as raised:
        async with driver, driver.connection():
            raise failed

    error = raised.value
    assert type(error) is DatabaseConnectionError
    assert str(error) == "connection to <connection string> as *** refused"
    # Not chained: the converted error is shown alone. The context itself is
    # set by the generator that received the original, and hidden by ``from None``.
    assert error.__cause__ is None
    assert error.__suppress_context__ is True
    for text in (str(error), repr(error), *map(str, error.args)):
        assert password not in text
        assert dsn not in text
    await driver.on_shutdown()


async def test_an_error_that_is_not_the_drivers__is_converted_the_same_way(
    stand: Stand,
) -> None:
    driver = stand.query()

    with pytest.raises(DatabaseConnectionError, match="not a number") as raised:
        async with driver, driver.connection():
            msg = "not a number"
            raise ValueError(msg)

    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ is True
    await driver.on_shutdown()


async def test_a_timeout_inside_the_block__is_converted_like_any_other_error(
    stand: Stand,
) -> None:
    driver = stand.query()

    # psqlpy has no deadline of its own to tell apart, so, as always, one that
    # reaches the block is an error of the connection.
    with pytest.raises(DatabaseConnectionError) as raised:
        async with driver, driver.connection():
            raise asyncio.TimeoutError

    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ is True
    await driver.on_shutdown()


async def test_an_error_that_is_already_a_connection_error__passes_through_unchanged(
    stand: Stand,
) -> None:
    driver = stand.query()
    failed = DatabaseConnectionError("already redacted")

    with pytest.raises(DatabaseConnectionError) as raised:
        async with driver, driver.connection():
            raise failed

    assert raised.value is failed
    await driver.on_shutdown()


async def test_when_the_pool_cannot_lend__then_the_error_is_redacted_and_not_chained(
    stand: Stand,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    stand.fail = ConnectionExecuteError(f"timeout reaching {dsn} as {password}")
    driver = stand.query(dsn)

    with pytest.raises(DatabaseConnectionError) as raised:
        async with driver, driver.connection():
            pass

    assert str(raised.value) == "timeout reaching <connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    await driver.on_shutdown()


async def test_the_wait_for_a_connection_has_no_deadline(stand: Stand) -> None:
    stand.wait = asyncio.Event()
    driver = stand.query()
    driver.query_timeout = 0.05

    async def borrow() -> object:
        async with driver.connection() as connection:
            return connection

    async with driver:
        borrowing = asyncio.create_task(borrow())
        done, _ = await asyncio.wait({borrowing}, timeout=SOON)
        # Well past query_timeout, and still waiting: psqlpy's acquire has no
        # deadline, so the facade does not add one.
        assert not done
        # The control: the same borrow ends once the pool has a connection.
        stand.wait.set()
        assert await asyncio.wait_for(borrowing, SOON) is stand.pools.made[0].lent[0]
    await driver.on_shutdown()


# The pool and the listener of the listen facade.


@pytest.mark.parametrize(
    "make_error",
    [
        pytest.param(ConnectionPoolBuildError, id="the-pool-is-refused"),
        pytest.param(RuntimeError, id="any-other-error"),
    ],
)
async def test_when_the_pool_cannot_be_built__then_the_error_is_redacted_unchained(
    stand: Stand,
    make_error: type[Exception],
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    driver = stand.listen(dsn)
    stand.refuse_pools(make_error(f"refused {dsn} as {password}"))

    with pytest.raises(DatabaseConnectionError) as raised:
        await driver.on_startup()

    assert type(raised.value) is DatabaseConnectionError
    assert str(raised.value) == "refused <connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert driver.connection is None
    await driver.on_shutdown()


async def test_when_the_listener_fails_to_start__then_the_pool_is_closed_and_redacted(
    stand: Stand,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    driver = stand.listen(dsn)
    stand.connections.fail_listen = ConnectionExecuteError(f"{dsn} as {password}")

    with pytest.raises(DatabaseConnectionError) as raised:
        await driver.on_startup()

    assert str(raised.value) == "<connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert stand.connections.made[0].is_closed()
    assert driver.connection is None


async def test_the_connection_is_the_pool_of_the_listener(stand: Stand) -> None:
    driver = stand.listen()

    await driver.on_startup()

    assert driver.connection is stand.connections.made[0]
    await driver.on_shutdown()
    assert driver.connection is None
    assert stand.connections.made[0].is_closed()


async def test_the_listener_is_the_psqlpy_listener_and_read_only(
    stand: Stand,
) -> None:
    driver = stand.listen()
    assert driver.listener is None
    with pytest.raises(AttributeError):
        driver.listener = object()

    await driver.on_startup()

    assert isinstance(driver.listener, FakePsqlpyListener)
    assert driver.listener.pool is driver.connection
    await driver.on_shutdown()
    assert driver.listener is None


# The end of the listener, as the iterator tells it.


async def test_when_the_server_ends_the_connection__then_iterating_raises_redacted(
    stand: Stand,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    stand.ends = True
    stand.ending = ConnectionExecuteError(f"terminated {dsn} as {password}")
    driver = stand.listen(dsn)
    await driver.on_startup()

    with pytest.raises(DatabaseConnectionError) as raised:
        await asyncio.wait_for(driver.__aiter__().__anext__(), SOON)

    assert type(raised.value) is DatabaseConnectionError
    assert str(raised.value) == "terminated <connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    await driver.on_shutdown()


async def test_when_the_listener_just_ends__then_iterating_raises_a_connection_error(
    stand: Stand,
) -> None:
    stand.ends = True
    driver = stand.listen()
    await driver.on_startup()

    with pytest.raises(DatabaseConnectionError, match="LISTEN connection was closed"):
        await asyncio.wait_for(driver.__aiter__().__anext__(), SOON)

    await driver.on_shutdown()


async def test_when_it_is_shut_down__then_a_running_iteration_ends_at_once(
    stand: Stand,
) -> None:
    driver = stand.listen()
    # A quiet connection: the iteration would wait for an hour.
    driver.health_check_interval = 3600.0
    await driver.on_startup()
    iterating = asyncio.create_task(driver.__aiter__().__anext__())
    await asyncio.sleep(0.05)
    assert not iterating.done()

    await driver.on_shutdown()

    with pytest.raises(DatabaseConnectionError):
        await asyncio.wait_for(iterating, SOON)


async def test_when_it_is_quiet__then_the_listener_is_probed_on_its_own_connection(
    stand: Stand,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    driver = stand.listen(dsn)
    driver.health_check_interval = 0.02
    driver.query_timeout = 1.0
    probes: list[str] = []

    async def execute(self: FakePsqlpyListener, text: str) -> None:
        probes.append(text)
        # The LISTEN of the start, then one probe that answers, then one that
        # does not.
        if len(probes) > PROBES_THAT_ANSWER:
            msg = f"lost {dsn} as {password}"
            raise ConnectionExecuteError(msg)

    stand.monkeypatch.setattr(FakePsqlpyListener, "execute", execute)
    await driver.on_startup()

    with pytest.raises(DatabaseConnectionError) as raised:
        await asyncio.wait_for(driver.__aiter__().__anext__(), SOON * 10)

    assert str(raised.value).startswith("the LISTEN connection failed its health check")
    for text in (str(raised.value), repr(raised.value), *map(str, raised.value.args)):
        assert password not in text
        assert dsn not in text
    # The same LISTEN every time, and the pool of the listener was given up.
    assert len(probes) == PROBES_THAT_ANSWER + 1
    assert len(set(probes)) == 1
    assert stand.connections.made[0].is_closed()
    await driver.on_shutdown()


# The first LISTEN of the listen facade.


async def test_when_the_first_listen_gets_no_answer__then_it_is_given_up_in_time(
    stand: Stand,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    driver = stand.listen(dsn)
    driver.query_timeout = 0.05
    never = asyncio.Event()

    async def execute(self: FakePsqlpyListener, text: str) -> None:
        await never.wait()

    stand.monkeypatch.setattr(FakePsqlpyListener, "execute", execute)

    started = asyncio.get_running_loop().time()
    with pytest.raises(DatabaseConnectionError) as raised:
        # The outer bound only keeps a facade without a deadline from hanging
        # the test; it is not the deadline under test.
        await asyncio.wait_for(driver.on_startup(), SOON * 10)
    elapsed = asyncio.get_running_loop().time() - started

    assert elapsed < SOON
    # An error type the broker already handles, with a text that says what
    # went wrong and holds no connection string.
    assert str(raised.value) == "the first LISTEN got no answer within 0.05 s"
    assert password not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    (pool,) = stand.connections.made
    assert pool.is_closed()
    assert driver.connection is None
    assert driver._hold._handle is None
    await driver.on_shutdown()


def record_listeners(stand: Stand) -> list[FakePsqlpyListener]:
    """Make every pool of the stand keep the listeners it builds."""
    made: list[FakePsqlpyListener] = []
    build = FakePsqlpyPool.listener

    def listener(self: FakePsqlpyPool) -> FakePsqlpyListener:
        native = build(self)
        made.append(native)
        return native

    stand.monkeypatch.setattr(FakePsqlpyPool, "listener", listener)
    return made


async def test_when_the_first_listen_fails__then_the_started_listener_is_shut_down(
    stand: Stand,
) -> None:
    made = record_listeners(stand)
    driver = stand.listen()

    async def execute(self: FakePsqlpyListener, text: str) -> None:
        msg = "the probe failed"
        raise ConnectionExecuteError(msg)

    stand.monkeypatch.setattr(FakePsqlpyListener, "execute", execute)

    with pytest.raises(DatabaseConnectionError, match="the probe failed"):
        await driver.on_startup()

    # Its connection is not the pool's to close: a listener left running keeps
    # it open until it is collected.
    (native,) = made
    assert native.shut_down
    assert stand.connections.made[0].is_closed()
    assert driver.listener is None


async def test_when_the_start_is_cancelled__then_the_started_listener_is_shut_down(
    stand: Stand,
) -> None:
    made = record_listeners(stand)
    driver = stand.listen()
    never = asyncio.Event()

    async def execute(self: FakePsqlpyListener, text: str) -> None:
        await never.wait()

    stand.monkeypatch.setattr(FakePsqlpyListener, "execute", execute)

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(driver.on_startup(), 0.05)

    (native,) = made
    assert native.shut_down
    assert stand.connections.made[0].is_closed()
    assert driver.listener is None


async def test_when_the_native_startup_fails__then_the_listener_is_shut_down(
    stand: Stand,
) -> None:
    made = record_listeners(stand)
    driver = stand.listen()

    async def startup(self: FakePsqlpyListener) -> None:
        msg = "the startup failed"
        raise ConnectionExecuteError(msg)

    stand.monkeypatch.setattr(FakePsqlpyListener, "startup", startup)

    with pytest.raises(DatabaseConnectionError, match="the startup failed") as raised:
        await driver.on_startup()

    # The listener exists before its startup returns: a failure in between
    # must not leave it to be collected with its connection open.
    (native,) = made
    assert native.shut_down
    assert type(raised.value) is DatabaseConnectionError
    assert raised.value.__context__ is None
    assert stand.connections.made[0].is_closed()
    assert driver.listener is None


async def test_when_the_native_startup_is_cancelled__then_the_listener_is_shut_down(
    stand: Stand,
) -> None:
    made = record_listeners(stand)
    driver = stand.listen()
    never = asyncio.Event()

    async def startup(self: FakePsqlpyListener) -> None:
        await never.wait()

    stand.monkeypatch.setattr(FakePsqlpyListener, "startup", startup)

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(driver.on_startup(), 0.05)

    (native,) = made
    assert native.shut_down
    assert stand.connections.made[0].is_closed()
    assert driver.listener is None


async def test_when_there_is_no_query_timeout__then_the_first_listen_waits(
    stand: Stand,
) -> None:
    stand.connections.hold_listen = asyncio.Event()
    driver = stand.listen()

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(driver.on_startup(), 0.1)

    assert stand.connections.made[0].is_closed()
    assert driver.connection is None
