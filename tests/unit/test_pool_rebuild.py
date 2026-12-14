"""
A query deadline on a driver that cannot abort: the core rebuilds the pool.

No database: a ``HandleBase`` stand-in lends connections whose queries wait
until the test lets them answer. A driver that cannot abort one connection
gets ``query_timeout`` anyway when its handle is a ``HandleBase``: the core
stops waiting, closes the pool at once so the stuck connection is never lent
again, builds a new one and raises ``asyncio.TimeoutError``.
"""

import asyncio
import logging
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, Optional

import pytest

from taskiq_postgresql.core.port.errors import redacting
from taskiq_postgresql.core.port.handle import DriverBase, HandleBase
from taskiq_postgresql.core.port.health import notifications
from taskiq_postgresql.core.port.hold import ListenHold
from taskiq_postgresql.core.port.protocol import (
    Capabilities,
    Connection,
    Listener,
    Row,
)
from taskiq_postgresql.core.sql import Identifier, ParamType, Script, Statement
from taskiq_postgresql.core.sql.catalog import RelationsExistQuery
from taskiq_postgresql.core.stores import port_calls
from taskiq_postgresql.core.stores.port_calls import PortLink, claim_first, fetch_first
from taskiq_postgresql.exceptions import DatabaseConnectionError

pytestmark = pytest.mark.anyio

DSN = "postgresql://user@localhost/db"
DEADLINE = 0.2
# What a loaded machine adds on top of the deadline.
SLACK = 2.0
STATEMENT = RelationsExistQuery("t").statement(None)
VALUES = ["t"]
ANSWER: list[Row] = [{"?column?": True}]
TWO = 2
BAD_VALUE = "not-a-uuid"
# The first pool, the rebuild that failed and the build of the next lend.
BUILDS_AFTER_A_FAILED_REBUILD = 3


class PassingError(Exception):
    """An error of the pool's build that the adapter passes through unredacted."""


class StandPool:
    """A pool whose queries wait for ``answer``; it records how it ended."""

    def __init__(
        self,
        events: list[str],
        number: int,
        sent: Optional[asyncio.Event] = None,
    ) -> None:
        self.events = events
        self.number = number
        self.answer = asyncio.Event()
        # Set once a query of this pool, or of any pool of the driver, was sent.
        self.fetching = asyncio.Event()
        self.sent = asyncio.Event() if sent is None else sent
        # A transaction of this pool fails as it ends.
        self.failing_end = False
        self.terminated = 0
        self.closed = 0
        self.given_back = 0


class StandConnection:
    """A lent connection; a query waits until its pool may answer."""

    def __init__(self, pool: StandPool, *, abort: bool) -> None:
        self._pool = pool
        self._abort = abort
        self.aborted = False

    async def fetch(self, statement: Statement, params: Sequence[object]) -> list[Row]:
        """Wait until the pool answers, or the connection is aborted."""
        self._pool.fetching.set()
        self._pool.sent.set()
        await self._pool.answer.wait()
        if self.aborted:
            msg = "aborted"
            raise ConnectionError(msg)
        return list(ANSWER)

    async def execute(self, statement: Statement, params: Sequence[object]) -> None:
        """Not used here."""
        await self.fetch(statement, params)

    async def run_script(self, script: Script) -> None:
        """Not used here."""

    def transaction(self) -> AbstractAsyncContextManager[Connection]:
        """A transaction that only wraps this connection."""
        return self._in_transaction()

    @asynccontextmanager
    async def _in_transaction(self) -> AsyncIterator[Connection]:
        try:
            yield self  # ty: ignore[invalid-yield]  # a stand-in
        finally:
            if self._pool.failing_end:
                # The driver's own error, as a ROLLBACK on a dead socket raises.
                msg = f"transaction end failed on {DSN}"
                raise RuntimeError(msg)

    async def abort(self) -> None:
        """Wake the waiting query up with an error, if the driver can."""
        if not self._abort:
            raise NotImplementedError
        self.aborted = True
        self._pool.answer.set()


class StandHandle(HandleBase[StandPool, StandConnection]):
    """A handle whose pools the owning ``StandDriver`` scripts."""

    def __init__(self, driver: "StandDriver", source: Any) -> None:
        super().__init__(driver, source)
        self.stand = driver

    async def _create_pool(self) -> StandPool:
        self.stand.builds += 1
        if self.stand.failing_builds:
            self.stand.failing_builds -= 1
            msg = "no pool"
            raise self.stand.build_error(msg)
        pool = StandPool(self.stand.events, len(self.stand.pools), self.stand.sent)
        self.stand.pools.append(pool)
        return pool

    @asynccontextmanager
    async def _lend(self, pool: StandPool) -> AsyncIterator[StandConnection]:
        await self.stand.lend_gate.wait()
        if self.stand.failing_lends:
            self.stand.failing_lends -= 1
            msg = "no connection"
            raise OSError(msg)
        try:
            yield StandConnection(pool, abort=self.stand.capabilities.abort)
        finally:
            await self.stand.give_back_gate.wait()
            pool.given_back += 1
            self.stand.events.append(f"given back to pool {pool.number}")

    def _passes_through(self, error: Exception) -> bool:
        return isinstance(error, PassingError)

    def _guard(self) -> AbstractAsyncContextManager[None]:
        # Like psqlpy's: every error of a lend's block is a connection error.
        if self.stand.guarded:
            return redacting(self.redacted)
        return super()._guard()

    def _borrow(
        self,
        pool: StandPool,
        timeout: Optional[float],
    ) -> AbstractAsyncContextManager[StandConnection]:
        return self._lend(pool)

    def _wrap(self, native: StandConnection) -> Connection:
        return native  # ty: ignore[invalid-return-type]  # a stand-in

    async def _close_pool(self, pool: StandPool, timeout: Optional[float]) -> None:
        pool.closed += 1

    def _terminate_pool(self, pool: StandPool) -> None:
        pool.terminated += 1
        self.stand.events.append(f"pool {pool.number} closed")

    def listener(self, channel: Identifier) -> Listener:
        """Build a listener that is always idle."""
        return StandListener()  # ty: ignore[invalid-return-type]  # a stand-in


class StandDriver(DriverBase):
    """A driver of ``StandHandle``; it cannot abort unless told."""

    name = "stand"

    def __init__(self, *, abort: bool = False) -> None:
        super().__init__()
        self.capabilities = Capabilities(abort=abort)
        self.events: list[str] = []
        self.pools: list[StandPool] = []
        self.builds = 0
        self.failing_builds = 0
        self.build_error: type[Exception] = OSError
        self.failing_lends = 0
        self.guarded = False
        self.lend_gate = asyncio.Event()
        self.lend_gate.set()
        self.give_back_gate = asyncio.Event()
        self.give_back_gate.set()
        # Set when a query of any pool is sent; a test clears it to wait for one.
        self.sent = asyncio.Event()

    def encode(self, value: object, type_: ParamType) -> object:
        """Bind a value as it is, but refuse ``BAD_VALUE`` as psqlpy does."""
        if value == BAD_VALUE:
            msg = "not a value of that type"
            raise ValueError(msg)
        return value

    def decode(self, value: object, type_: ParamType) -> object:
        """Read a column as it is."""
        return value

    def _new_handle(self, dsn_source: Any) -> StandHandle:
        return StandHandle(self, dsn_source)


class StandListener:
    """A listener that is always idle and always answers its probe."""

    async def start(self) -> None:
        """Nothing to start."""

    async def stop(self, *, timeout: Optional[float]) -> None:
        """Nothing to stop."""

    async def ping(self, *, timeout: Optional[float]) -> None:
        """Answer at once."""

    async def receive(self, *, idle: float) -> AsyncGenerator[Optional[str], None]:
        """Report idle, again and again."""
        while True:
            await asyncio.sleep(0)
            yield None


def link_of(driver: DriverBase) -> PortLink:
    """A link with a deadline, bound to the stand-in."""
    link = PortLink(lambda: driver, DSN)
    link.query_timeout = DEADLINE
    return link


async def handle_of(link: PortLink) -> StandHandle:
    handle, _ = await link.port_handle()
    assert isinstance(handle, StandHandle)
    return handle


@pytest.mark.parametrize("call", [fetch_first, claim_first], ids=["fetch", "claim"])
async def test_a_query_past_its_deadline_raises_and_the_pool_is_rebuilt(
    call: Any,
) -> None:
    driver = StandDriver()
    link = link_of(driver)
    loop = asyncio.get_running_loop()
    try:
        started = loop.time()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(call(link, STATEMENT, VALUES), DEADLINE + SLACK)
        elapsed = loop.time() - started

        handle = await handle_of(link)
        assert DEADLINE <= elapsed < DEADLINE + SLACK
        assert link.deadline_expiries == 1
        stuck, fresh = driver.pools
        assert stuck.terminated == 1
        assert handle.current_pool() is fresh
        assert handle.generation == 1
        assert handle.pool_failure is None

        fresh.answer.set()
        assert await call(link, STATEMENT, VALUES) == ANSWER[0]
        assert fresh.terminated == 0
    finally:
        driver.pools[0].answer.set()
        await link.release()


async def test_the_stuck_connection_comes_back_only_to_a_closed_pool() -> None:
    driver = StandDriver()
    link = link_of(driver)
    try:
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)
        # The given-up query is left to end on its own; once it does, its
        # connection goes back to a pool that was closed before that.
        driver.pools[0].answer.set()
        for _ in range(10):
            await asyncio.sleep(0)
        assert driver.events == ["pool 0 closed", "given back to pool 0"]
    finally:
        await link.release()


async def test_two_queries_past_their_deadline_together_rebuild_once() -> None:
    driver = StandDriver()
    link = link_of(driver)
    try:
        results = await asyncio.gather(
            fetch_first(link, STATEMENT, VALUES),
            claim_first(link, STATEMENT, VALUES),
            return_exceptions=True,
        )

        assert [type(result) for result in results] == [asyncio.TimeoutError] * TWO
        assert link.deadline_expiries == TWO
        # The first pool and one rebuild, not two.
        assert len(driver.pools) == TWO
        assert driver.pools[0].terminated == 1
        assert (await handle_of(link)).generation == 1
    finally:
        driver.pools[0].answer.set()
        await link.release()


async def test_a_rebuild_that_fails_is_kept_and_the_next_lend_builds_again() -> None:
    driver = StandDriver()
    link = link_of(driver)
    try:
        await (await handle_of(link)).native_pool()
        driver.failing_builds = 1
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)

        handle = await handle_of(link)
        assert isinstance(handle.pool_failure, DatabaseConnectionError)
        assert handle.current_pool() is None

        driver.sent.clear()
        pending = asyncio.ensure_future(fetch_first(link, STATEMENT, VALUES))
        await driver.sent.wait()
        driver.pools[-1].answer.set()
        assert await pending == ANSWER[0]
        assert handle.pool_failure is None
        assert driver.builds == BUILDS_AFTER_A_FAILED_REBUILD
    finally:
        driver.pools[0].answer.set()
        await link.release()


async def test_the_wait_for_a_connection_is_not_part_of_the_deadline() -> None:
    driver = StandDriver()
    link = link_of(driver)
    driver.lend_gate.clear()
    try:
        pending = asyncio.ensure_future(fetch_first(link, STATEMENT, VALUES))
        await asyncio.sleep(3 * DEADLINE)
        assert not pending.done()
        driver.lend_gate.set()
        await driver.pools[0].fetching.wait()
        driver.pools[0].answer.set()

        assert await pending == ANSWER[0]
        assert link.deadline_expiries == 0
        assert driver.pools[0].terminated == 0
    finally:
        driver.pools[0].answer.set()
        await link.release()


async def test_a_driver_that_can_abort_counts_its_expiry_and_keeps_its_pool() -> None:
    driver = StandDriver(abort=True)
    link = link_of(driver)
    try:
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)

        assert link.deadline_expiries == 1
        assert len(driver.pools) == 1
        assert driver.pools[0].terminated == 0
        assert (await handle_of(link)).generation == 0
    finally:
        await link.release()


async def test_a_handle_that_cannot_rebuild_keeps_no_deadline() -> None:
    """A third-party handle, not a ``HandleBase``, that cannot abort: no deadline."""
    pool = StandPool([], 0)

    class OwnHandle:
        async def open(self) -> None:
            """Nothing to open."""

        @asynccontextmanager
        async def connection(
            self,
            *,
            timeout: Optional[float],
        ) -> AsyncIterator[StandConnection]:
            yield StandConnection(pool, abort=False)

        async def release(self, *, timeout: Optional[float]) -> None:
            """Nothing to close."""

    class OwnDriver:
        name = "own"
        capabilities = Capabilities(abort=False)

        def encode(self, value: object, type_: ParamType) -> object:
            return value

        def decode(self, value: object, type_: ParamType) -> object:
            return value

        def acquire(self, dsn_source: Any) -> OwnHandle:
            return OwnHandle()

    driver = OwnDriver()
    link = PortLink(lambda: driver, DSN)  # ty: ignore[invalid-argument-type]
    link.query_timeout = DEADLINE
    pending = asyncio.ensure_future(fetch_first(link, STATEMENT, VALUES))
    await asyncio.sleep(3 * DEADLINE)
    assert not pending.done()
    pool.answer.set()

    assert await pending == ANSWER[0]
    assert link.deadline_expiries == 0


async def test_a_failed_rebuild_fails_the_health_check() -> None:
    driver = StandDriver()
    link = link_of(driver)
    listening = ListenHold(driver, DSN)
    try:
        await (await handle_of(link)).native_pool()
        driver.failing_builds = 1
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)
        await listening.start(Identifier.parse("chan", what="channel"), DEADLINE)

        with pytest.raises(DatabaseConnectionError, match="pool"):
            async for _ in listening.payloads(interval=DEADLINE, timeout=DEADLINE):
                pass
    finally:
        driver.pools[0].answer.set()
        await listening.stop(DEADLINE)
        await link.release()


async def test_a_health_check_with_no_failure_goes_on() -> None:
    listener = StandListener()
    checks = 0

    def failure() -> Optional[Exception]:
        nonlocal checks
        checks += 1
        return None

    async def read() -> None:
        async for _ in notifications(
            listener,  # ty: ignore[invalid-argument-type]  # a stand-in
            interval=DEADLINE,
            timeout=DEADLINE,
            failure=failure,
        ):
            pass

    reading = asyncio.ensure_future(read())
    await asyncio.sleep(0.05)
    reading.cancel()
    await asyncio.gather(reading, return_exceptions=True)
    assert checks > 1


@pytest.mark.parametrize("call", [fetch_first, claim_first], ids=["fetch", "claim"])
async def test_a_result_read_before_a_slow_give_back_is_delivered(call: Any) -> None:
    """The deadline bounds the query, not the giving back of its connection."""
    driver = StandDriver()
    link = link_of(driver)
    driver.give_back_gate.clear()
    try:
        await (await handle_of(link)).native_pool()
        driver.pools[0].answer.set()
        pending = asyncio.ensure_future(call(link, STATEMENT, VALUES))
        await driver.pools[0].fetching.wait()
        # The give-back is held past the deadline, then let go.
        await asyncio.sleep(2 * DEADLINE)
        driver.give_back_gate.set()

        assert await pending == ANSWER[0]
        assert link.deadline_expiries == 0
        assert driver.pools[0].terminated == 0
    finally:
        driver.give_back_gate.set()
        await link.release()


async def test_a_rebuild_before_the_lend_does_not_spare_the_pool_that_lent() -> None:
    """The pool dropped at the deadline is the one that lent, not the one before."""
    driver = StandDriver()
    link = link_of(driver)
    handle = await handle_of(link)
    first = await handle.native_pool()
    builds = handle.native_pool
    rebuilt = False

    async def rebuilt_first() -> StandPool:
        # Another call's rebuild, which lands after this call read its state
        # and before its lend takes a pool.
        nonlocal rebuilt
        if not rebuilt:
            rebuilt = True
            handle.drop_pool(handle.current_pool())
            await handle.restore_pool()
        return await builds()

    handle.native_pool = rebuilt_first  # ty: ignore[invalid-assignment]
    try:
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)

        lent_from = driver.pools[1]
        assert first.terminated == 1
        assert lent_from.fetching.is_set()
        assert lent_from.terminated == 1, "the pool that lent the stuck connection"
    finally:
        for pool in driver.pools:
            pool.answer.set()
        await link.release()


async def test_a_caller_cancelled_while_its_query_runs_drops_the_pool() -> None:
    driver = StandDriver()
    link = link_of(driver)
    link.query_timeout = 60.0
    try:
        await (await handle_of(link)).native_pool()
        pending = asyncio.ensure_future(fetch_first(link, STATEMENT, VALUES))
        await driver.pools[0].fetching.wait()
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)

        assert pending.cancelled()
        assert driver.pools[0].terminated == 1
        assert (await handle_of(link)).generation == 1
        assert link.deadline_expiries == 0
    finally:
        driver.pools[0].answer.set()
        await link.release()


async def test_a_caller_cancelled_before_its_lend_keeps_the_pool() -> None:
    driver = StandDriver()
    link = link_of(driver)
    try:
        await (await handle_of(link)).native_pool()
        driver.lend_gate.clear()
        pending = asyncio.ensure_future(fetch_first(link, STATEMENT, VALUES))
        await asyncio.sleep(0)
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)

        assert driver.pools[0].terminated == 0
        assert (await handle_of(link)).generation == 0
    finally:
        driver.lend_gate.set()
        await link.release()


async def test_a_task_left_to_end_is_held_until_it_ends() -> None:
    driver = StandDriver()
    link = link_of(driver)
    # The task given up is still giving its connection back.
    driver.give_back_gate.clear()
    try:
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)
        assert len(port_calls._abandoned) == 1

        driver.give_back_gate.set()
        for _ in range(10):
            await asyncio.sleep(0)
        assert len(port_calls._abandoned) == 0
    finally:
        driver.give_back_gate.set()
        driver.pools[0].answer.set()
        await link.release()


async def test_a_build_error_passed_through_is_kept_redacted_with_no_traceback() -> (
    None
):
    driver = StandDriver()
    link = link_of(driver)
    try:
        await (await handle_of(link)).native_pool()
        driver.failing_builds = 1
        driver.build_error = PassingError
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)

        failure = (await handle_of(link)).pool_failure
        assert isinstance(failure, DatabaseConnectionError)
        assert failure.__traceback__ is None
        assert failure.__cause__ is None
    finally:
        driver.pools[0].answer.set()
        await link.release()


async def test_a_rebuilt_pool_that_cannot_lend_fails_the_health_until_it_lends() -> (
    None
):
    """Psqlpy builds a pool without connecting, so its first lend is the proof."""
    driver = StandDriver()
    link = link_of(driver)
    try:
        await (await handle_of(link)).native_pool()
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)
        handle = await handle_of(link)
        assert handle.pool_failure is None

        driver.failing_lends = 1
        with pytest.raises(OSError, match="no connection"):
            await fetch_first(link, STATEMENT, VALUES)
        assert isinstance(handle.pool_failure, DatabaseConnectionError)
        assert handle.pool_failure.__traceback__ is None

        driver.pools[1].answer.set()
        assert await fetch_first(link, STATEMENT, VALUES) == ANSWER[0]
        assert handle.pool_failure is None
    finally:
        driver.pools[0].answer.set()
        await link.release()


async def test_a_pool_that_lent_once_does_not_fail_the_health_on_a_failed_lend() -> (
    None
):
    driver = StandDriver()
    link = link_of(driver)
    try:
        await (await handle_of(link)).native_pool()
        driver.pools[0].answer.set()
        assert await fetch_first(link, STATEMENT, VALUES) == ANSWER[0]

        driver.failing_lends = 1
        with pytest.raises(OSError, match="no connection"):
            await fetch_first(link, STATEMENT, VALUES)
        assert (await handle_of(link)).pool_failure is None
    finally:
        await link.release()


@pytest.mark.parametrize("deadline", [None, DEADLINE], ids=["no-deadline", "deadline"])
@pytest.mark.parametrize("call", [fetch_first, claim_first], ids=["fetch", "claim"])
async def test_a_bad_bind_is_a_connection_error_with_or_without_a_deadline(
    call: Any,
    deadline: Optional[float],
) -> None:
    """The adapter's guard of a lend's block holds on both lend paths."""
    driver = StandDriver()
    driver.guarded = True
    link = link_of(driver)
    link.query_timeout = deadline
    try:
        with pytest.raises(DatabaseConnectionError):
            await call(link, STATEMENT, [BAD_VALUE])
    finally:
        await link.release()


@pytest.mark.parametrize("deadline", [None, DEADLINE], ids=["no-deadline", "deadline"])
async def test_a_failed_transaction_end_is_redacted_with_or_without_a_deadline(
    deadline: Optional[float],
) -> None:
    driver = StandDriver()
    driver.guarded = True
    link = link_of(driver)
    link.query_timeout = deadline
    try:
        await (await handle_of(link)).native_pool()
        driver.pools[0].answer.set()
        driver.pools[0].failing_end = True
        with pytest.raises(DatabaseConnectionError) as raised:
            await claim_first(link, STATEMENT, VALUES)
        assert DSN not in str(raised.value)
        assert raised.value.__cause__ is None
    finally:
        await link.release()


async def test_a_lend_by_connection_clears_a_stale_failure_of_an_unproven_pool() -> (
    None
):
    driver = StandDriver()
    link = link_of(driver)
    try:
        await (await handle_of(link)).native_pool()
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)
        handle = await handle_of(link)
        driver.failing_lends = 1
        with pytest.raises(OSError, match="no connection"):
            await fetch_first(link, STATEMENT, VALUES)
        assert handle.pool_failure is not None

        # Another component of the driver lends with no deadline.
        async with handle.connection(timeout=None):
            pass
        assert handle.pool_failure is None
    finally:
        driver.pools[0].answer.set()
        await link.release()


async def test_a_failed_borrow_from_an_unproven_pool_is_kept() -> None:
    driver = StandDriver()
    link = link_of(driver)
    try:
        await (await handle_of(link)).native_pool()
        with pytest.raises(asyncio.TimeoutError):
            await fetch_first(link, STATEMENT, VALUES)
        handle = await handle_of(link)
        driver.failing_lends = 1
        with pytest.raises(OSError, match="no connection"):
            async with handle.borrow(timeout=None):
                pass
        assert isinstance(handle.pool_failure, DatabaseConnectionError)
    finally:
        driver.pools[0].answer.set()
        await link.release()


@pytest.mark.parametrize("failing", ["lend", "work"])
async def test_an_error_before_the_deadline_is_not_logged_as_given_up(
    failing: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    driver = StandDriver()
    link = link_of(driver)
    link.query_timeout = 60.0
    try:
        await (await handle_of(link)).native_pool()
        driver.pools[0].answer.set()
        if failing == "lend":
            driver.failing_lends = 1
            values: list[object] = list(VALUES)
        else:
            values = [BAD_VALUE]
        with (
            caplog.at_level(logging.DEBUG, logger=port_calls.__name__),
            pytest.raises((OSError, ValueError)),
        ):
            await fetch_first(link, STATEMENT, values)
        assert "given up" not in caplog.text
        assert port_calls._abandoned == set()
    finally:
        await link.release()
