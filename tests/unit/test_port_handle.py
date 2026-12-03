"""``HandleBase`` and ``DriverBase``: holders, sources and closing, no database."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import TracebackType
from typing import Any, Callable, Optional

import pytest

from taskiq_postgresql.core.port.handle import DriverBase, HandleBase
from taskiq_postgresql.core.port.protocol import Capabilities, Connection, Listener
from taskiq_postgresql.core.sql import Identifier
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.utils.dsn import UNREADABLE_DSN
from tests.helpers import word

pytestmark = pytest.mark.anyio

# Made up at run time, so that no literal looks like a credential.
PASSWORD = word()
DSN = "postgresql://user:" + PASSWORD + "@localhost:5432/db"
OTHER_DSN = "postgresql://user:" + PASSWORD + "x@localhost:5432/other"
AMBIGUOUS = "postgresql://user:" + PASSWORD + "@x@localhost/db"
NOT_OPEN = "The pool is not open: enter `async with driver` first."
TWO = 2
SHORT = 0.1
LONG = 0.5
SLOW_CLOSE = 2.0


class FakePool:
    """A native pool that only remembers how it was closed."""

    def __init__(self) -> None:
        self.closed = False
        self.terminated = False


class FakeNative:
    """A native connection."""


class FakeConnection:
    """The adapter's ``Connection`` over a native one; only the identity matters."""

    def __init__(self, native: FakeNative) -> None:
        self.native = native


class Plain(Exception):  # noqa: N818
    """A native error that must propagate as it was raised."""


class FakeHandle(HandleBase[FakePool, FakeNative]):
    """A handle whose behaviour the owning ``FakeDriver`` scripts."""

    def __init__(self, driver: "FakeDriver", source: Any) -> None:
        super().__init__(driver, source)
        self.fake = driver

    def _readable(self) -> bool:
        return self.fake.readable

    async def _create_pool(self) -> FakePool:
        self.fake.create_calls += 1
        await asyncio.sleep(self.fake.create_delay)
        if self.fake.create_error is not None:
            raise self.fake.create_error
        pool = FakePool()
        self.fake.pools.append(pool)
        return pool

    def _passes_through(self, error: Exception) -> bool:
        return isinstance(error, Plain)

    @asynccontextmanager
    async def _lend(
        self,
        pool: FakePool,
        timeout: Optional[float],
    ) -> AsyncIterator[FakeNative]:
        self.fake.borrow_timeouts.append(timeout)
        yield FakeNative()

    def _borrow(self, pool: FakePool, timeout: Optional[float]) -> Any:
        return self._lend(pool, timeout)

    def _wrap(self, native: FakeNative) -> Connection:
        return FakeConnection(native)  # ty: ignore[invalid-return-type]  # a stand-in

    async def _close_pool(self, pool: FakePool, timeout: Optional[float]) -> None:
        self.fake.close_timeouts.append(timeout)
        if self.fake.close_mode == "hang":
            await asyncio.Event().wait()
        if self.fake.close_mode == "slow":
            # Long enough to tell a bounded close from one that waits it out,
            # and short enough that a close nobody bounds still ends the test.
            await asyncio.sleep(SLOW_CLOSE)
        if self.fake.close_mode == "raise":
            msg = "close failed"
            raise RuntimeError(msg)
        pool.closed = True

    def _terminate_pool(self, pool: FakePool) -> None:
        pool.terminated = True

    def listener(self, channel: Identifier) -> Listener:
        """Not used by these tests."""
        raise NotImplementedError


class FakeDriver(DriverBase):
    """A driver that builds ``FakeHandle`` and scripts what they do."""

    name = "fake"
    capabilities = Capabilities(abort=False)

    def __init__(self) -> None:
        super().__init__()
        self.readable = True
        self.create_error: Optional[Exception] = None
        self.create_delay = 0.0
        self.create_calls = 0
        self.close_mode = "ok"
        self.pools: list[FakePool] = []
        self.close_timeouts: list[Optional[float]] = []
        self.borrow_timeouts: list[Optional[float]] = []
        self.new_handles = 0

    def _new_handle(self, dsn_source: Any) -> FakeHandle:
        self.new_handles += 1
        return FakeHandle(self, dsn_source)


class Source:
    """An object whose bound method is a new callable at every read."""

    def __init__(self, dsn: str = DSN) -> None:
        self.dsn = dsn
        self.calls = 0

    def read(self) -> str:
        """Return the string, counting the calls."""
        self.calls += 1
        return self.dsn


@pytest.fixture
def driver() -> FakeDriver:
    return FakeDriver()


async def opened(driver: FakeDriver, source: Any = DSN) -> FakeHandle:
    handle = driver.acquire(source)
    await handle.open()
    assert isinstance(handle, FakeHandle)
    return handle


def frame_values(error: BaseException) -> list[str]:
    """Every local of every frame the traceback passes through, after the first."""
    values: list[str] = []
    traceback: Optional[TracebackType] = error.__traceback__
    traceback = traceback.tb_next if traceback is not None else None
    while traceback is not None:
        for value in traceback.tb_frame.f_locals.values():
            values.append(value if isinstance(value, str) else repr(value))
        traceback = traceback.tb_next
    return values


def assert_clean(error: BaseException) -> None:
    texts = [str(error), repr(error), *map(str, error.args), *frame_values(error)]
    for text in texts:
        assert PASSWORD not in text
        assert "localhost" not in text


def test_the_frame_walk_sees_a_planted_local() -> None:
    def inner() -> None:
        planted = DSN  # noqa: F841
        raise ValueError

    def outer() -> None:
        inner()

    with pytest.raises(ValueError) as raised:
        outer()

    assert any(PASSWORD in text for text in frame_values(raised.value))


async def test_the_same_string_shares_the_handle(driver: FakeDriver) -> None:
    first = driver.acquire(DSN)
    second = driver.acquire("".join([DSN]))

    assert first is second
    assert driver.new_handles == 1
    assert first._holders == TWO


async def test_the_same_callable_shares_the_handle(driver: FakeDriver) -> None:
    source = Source()
    read = source.read

    first = driver.acquire(read)
    second = driver.acquire(read)

    assert first is second
    assert first._holders == TWO


async def test_an_equal_but_different_callable_is_another_source(
    driver: FakeDriver,
) -> None:
    source = Source()
    driver.acquire(source.read)

    with pytest.raises(ValueError, match="another connection source") as raised:
        driver.acquire(source.read)

    error = raised.value
    assert str(error) == "a handle for another connection source is open"
    for text in (str(error), repr(error), *map(str, error.args)):
        assert PASSWORD not in text
        assert "localhost" not in text


async def test_another_string_is_another_source(driver: FakeDriver) -> None:
    driver.acquire(DSN)

    with pytest.raises(ValueError, match="another connection source"):
        driver.acquire(OTHER_DSN)


async def test_a_callable_source_is_resolved_once_across_holders(
    driver: FakeDriver,
) -> None:
    source = Source()
    read = source.read
    first = driver.acquire(read)
    second = driver.acquire(read)

    await first.open()
    await second.open()

    assert source.calls == 1


async def test_open_is_idempotent(driver: FakeDriver) -> None:
    handle = driver.acquire(DSN)

    await handle.open()
    await handle.open()
    await handle.native_pool()
    await handle.native_pool()

    assert driver.create_calls == 1


@pytest.mark.parametrize("why", ["ambiguous", "unreadable"])
async def test_an_unreadable_string_is_refused_and_leaves_the_handle_free(
    driver: FakeDriver,
    why: str,
) -> None:
    driver.readable = why != "unreadable"
    handle = driver.acquire(AMBIGUOUS if why == "ambiguous" else DSN)

    with pytest.raises(DatabaseConnectionError) as raised:
        await handle.open()

    error = raised.value
    assert str(error) == UNREADABLE_DSN
    assert error.__cause__ is None
    assert error.__context__ is None
    assert_clean(error)
    assert handle._dsn is None
    assert handle.current_pool() is None
    with pytest.raises(DatabaseConnectionError, match="pool is not open"):
        async with handle.connection(timeout=SHORT):
            pass
    assert driver.create_calls == 0


async def test_a_failing_pool_is_a_connection_error_without_the_string(
    driver: FakeDriver,
) -> None:
    driver.create_error = RuntimeError(f"could not connect to {DSN}")
    handle = await opened(driver)

    with pytest.raises(DatabaseConnectionError) as raised:
        await handle.native_pool()

    error = raised.value
    assert error.__cause__ is None
    assert error.__context__ is None
    assert_clean(error)
    assert "could not connect" in str(error)
    assert handle.current_pool() is None


async def test_an_error_the_adapter_passes_through_is_unchanged(
    driver: FakeDriver,
) -> None:
    native = Plain("bad option")
    driver.create_error = native
    handle = await opened(driver)

    with pytest.raises(Plain) as raised:
        await handle.native_pool()

    assert raised.value is native


async def test_a_connection_before_open_says_the_pool_is_not_open(
    driver: FakeDriver,
) -> None:
    handle = driver.acquire(DSN)

    with pytest.raises(DatabaseConnectionError) as raised:
        async with handle.connection(timeout=SHORT):
            pass

    assert str(raised.value) == NOT_OPEN
    assert driver.create_calls == 0


async def test_a_connection_wraps_the_native_one_and_borrow_yields_it(
    driver: FakeDriver,
) -> None:
    handle = await opened(driver)

    async with handle.connection(timeout=SHORT) as connection:
        assert isinstance(connection, FakeConnection)
        assert isinstance(connection.native, FakeNative)
    async with handle.borrow(timeout=None) as native:
        assert isinstance(native, FakeNative)

    assert driver.borrow_timeouts == [SHORT, None]


async def test_two_concurrent_first_connections_create_one_pool(
    driver: FakeDriver,
) -> None:
    driver.create_delay = 0.05
    handle = await opened(driver)

    async def use() -> None:
        async with handle.connection(timeout=SHORT):
            pass

    await asyncio.gather(use(), use())

    assert driver.create_calls == 1
    assert len(driver.pools) == 1


async def test_current_pool_reads_without_creating(driver: FakeDriver) -> None:
    handle = await opened(driver)

    assert handle.current_pool() is None
    pool = await handle.native_pool()
    assert handle.current_pool() is pool


async def test_a_release_that_is_not_the_last_does_not_close(
    driver: FakeDriver,
) -> None:
    handle = await opened(driver)
    driver.acquire(DSN)
    await handle.native_pool()

    await handle.release(timeout=SHORT)

    assert driver.close_timeouts == []
    assert not driver.pools[0].closed
    assert handle.current_pool() is driver.pools[0]


async def test_the_last_release_closes_once_with_the_largest_timeout(
    driver: FakeDriver,
) -> None:
    handle = await opened(driver)
    driver.acquire(DSN)
    pool = await handle.native_pool()

    await handle.release(timeout=SHORT)
    await handle.release(timeout=LONG)

    assert driver.close_timeouts == [LONG]
    assert pool.closed
    assert handle.current_pool() is None
    assert handle._dsn is None


async def test_a_larger_timeout_asked_first_is_kept(driver: FakeDriver) -> None:
    handle = await opened(driver)
    driver.acquire(DSN)
    await handle.native_pool()

    await handle.release(timeout=LONG)
    await handle.release(timeout=SHORT)

    assert driver.close_timeouts == [LONG]


async def test_a_last_release_without_a_deadline_closes_without_one(
    driver: FakeDriver,
) -> None:
    handle = await opened(driver)
    driver.acquire(DSN)
    driver.acquire(DSN)
    await handle.native_pool()

    await handle.release(timeout=SHORT)
    await handle.release(timeout=LONG)
    await handle.release(timeout=None)

    assert driver.close_timeouts == [None]


async def test_the_last_release_s_deadline_bounds_the_close_though_none_came_first(
    driver: FakeDriver,
) -> None:
    handle = await opened(driver)
    driver.acquire(DSN)
    driver.acquire(DSN)
    await handle.native_pool()

    await handle.release(timeout=None)
    await handle.release(timeout=SHORT)
    await handle.release(timeout=LONG)

    # The first holder wanted no deadline, but the one that closes asked for
    # one: the close gets the largest of the deadlines asked, not none.
    assert driver.close_timeouts == [LONG]


async def test_a_slow_close_after_a_holder_without_a_deadline_is_forced(
    driver: FakeDriver,
) -> None:
    driver.close_mode = "slow"
    handle = await opened(driver)
    driver.acquire(DSN)
    pool = await handle.native_pool()
    loop = asyncio.get_running_loop()

    await handle.release(timeout=None)
    started = loop.time()
    await handle.release(timeout=SHORT)
    took = loop.time() - started

    # Bounded by the last release's own deadline, then closed by force.
    assert took < SLOW_CLOSE / 2
    assert pool.terminated
    assert not pool.closed
    assert handle.current_pool() is None


async def test_a_hanging_close_is_followed_by_the_forced_one(
    driver: FakeDriver,
) -> None:
    driver.close_mode = "hang"
    handle = await opened(driver)
    pool = await handle.native_pool()

    await handle.release(timeout=0.05)

    assert pool.terminated
    assert not pool.closed
    assert handle.current_pool() is None


async def test_a_raising_close_drops_the_pool_and_propagates(
    driver: FakeDriver,
) -> None:
    driver.close_mode = "raise"
    handle = await opened(driver)
    pool = await handle.native_pool()

    with pytest.raises(RuntimeError, match="close failed"):
        await handle.release(timeout=SHORT)

    assert not pool.terminated
    assert handle.current_pool() is None
    assert handle._dsn is None
    assert driver.acquire(OTHER_DSN) is not handle


async def test_a_release_without_a_holder_does_nothing(driver: FakeDriver) -> None:
    handle = await opened(driver)
    await handle.native_pool()
    await handle.release(timeout=SHORT)
    driver.close_timeouts.clear()

    await handle.release(timeout=SHORT)

    assert driver.close_timeouts == []


async def test_after_the_last_release_another_source_can_be_acquired(
    driver: FakeDriver,
) -> None:
    handle = await opened(driver)
    await handle.release(timeout=SHORT)

    again = driver.acquire(OTHER_DSN)

    assert again is not handle
    assert driver.new_handles == TWO


async def test_a_release_without_a_pool_closes_nothing(driver: FakeDriver) -> None:
    handle = await opened(driver)

    await handle.release(timeout=SHORT)

    assert driver.close_timeouts == []
    assert driver.acquire(OTHER_DSN) is not handle


async def test_forget_drops_the_pool_without_closing_it(driver: FakeDriver) -> None:
    handle = await opened(driver)
    driver.acquire(DSN)
    pool = await handle.native_pool()

    handle._forget()

    assert handle.current_pool() is None
    assert driver.close_timeouts == []
    assert not pool.closed
    assert not pool.terminated
    assert driver.acquire(OTHER_DSN) is not handle
    await handle.release(timeout=SHORT)
    assert driver.close_timeouts == []


async def test_a_pool_is_recreated_after_a_full_cycle(driver: FakeDriver) -> None:
    handle = await opened(driver)
    await handle.native_pool()
    await handle.release(timeout=SHORT)

    again = await opened(driver)
    await again.native_pool()

    assert len(driver.pools) == TWO


def test_the_lock_is_made_for_the_running_loop() -> None:
    def run() -> FakeHandle:
        driver = FakeDriver()
        handle = driver.acquire(DSN)

        async def first() -> None:
            await handle.open()
            await handle.native_pool()

        asyncio.run(first())
        return handle  # ty: ignore[invalid-return-type]  # FakeHandle

    handle = run()
    handle._forget()
    driver = handle.fake

    async def second() -> None:
        again = driver.acquire(DSN)
        await again.open()
        await again.native_pool()

    asyncio.run(second())

    assert len(driver.pools) == TWO


def test_repr_shows_the_state_and_neither_the_string_nor_the_source() -> None:
    driver = FakeDriver()
    handle = driver.acquire(DSN)

    for text in (repr(handle), repr(driver)):
        assert PASSWORD not in text
        assert "localhost" not in text
    assert "FakeHandle" in repr(handle)
    assert "holders=1" in repr(handle)
    assert "FakeDriver" in repr(driver)


async def test_repr_after_open_still_hides_the_string(driver: FakeDriver) -> None:
    handle = await opened(driver)
    await handle.native_pool()

    for text in (repr(handle), repr(driver)):
        assert PASSWORD not in text
        assert "localhost" not in text
    assert "open=True" in repr(handle)


def test_a_callable_source_is_never_read_by_repr() -> None:
    source = Source()
    driver = FakeDriver()
    reader: Callable[[], str] = source.read

    driver.acquire(reader)
    repr(driver)

    assert source.calls == 0
