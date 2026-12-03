"""
What only the psycopg adapter does, on stand-ins of its pool and connections.

``test_port_hold.py`` and ``test_listen_hold.py`` cover what every driver does
with its handle; here are the errors the handle's lend converts and the first
``LISTEN`` of the listen hold, which the other drivers do not have.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, Optional

import pytest
from typing_extensions import Self

pytest.importorskip("psycopg")

from psycopg import OperationalError

from taskiq_postgresql.core.port.hold import HandleHold, ListenHold
from taskiq_postgresql.core.sql import ParamType, Statement
from taskiq_postgresql.core.sql.identifier import as_identifier
from taskiq_postgresql.core.stores.port_calls import PortLink, fetch_first
from taskiq_postgresql.drivers import _psycopg_port
from taskiq_postgresql.exceptions import DatabaseConnectionError
from tests.helpers import word
from tests.unit.port_stands import FakePsycopgPool, _install_psycopg

pytestmark = pytest.mark.anyio

DSN = "postgresql://user@localhost/db"
CHANNEL = as_identifier("channel", what="channel name")
ONE_ROW = Statement("SELECT 1 AS v", (), (("v", ParamType.TEXT),))


class Cursor:
    """A cursor whose ``execute`` answers with a row, or never does."""

    def __init__(self, connection: "Connection") -> None:
        self._connection = connection
        self.rownumber: Optional[int] = None

    async def execute(self, query: str, params: Any = None) -> "Cursor":
        """Wait until the connection is shut down, or answer with the row."""
        if self._connection.hangs:
            await self._connection.woken.wait()
            msg = "the socket was shut down"
            raise OSError(msg)
        self.rownumber = 0
        return self

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def fetchall(self) -> list[dict[str, Any]]:
        """Return the rows."""
        return [{"v": "x"}]


class Connection:
    """A borrowed connection that records what is done to it."""

    def __init__(self, events: list[str], *, hangs: bool) -> None:
        self.events = events
        self.hangs = hangs
        self.woken = asyncio.Event()
        self.closed = False

    def cursor(self, *, row_factory: Any = None) -> Cursor:
        """Return a cursor."""
        return Cursor(self)

    async def commit(self) -> None:
        """Commit."""
        self.events.append("commit")

    async def close(self) -> None:
        """Close."""
        self.closed = True
        self.events.append("close")


class LendingPool(FakePsycopgPool):
    """A pool that lends one ``Connection`` and says when it takes it back."""

    def __init__(self, dsn: str, options: dict[str, Any]) -> None:
        super().__init__(dsn, options)
        self.events: list[str] = []
        self.hangs = False
        self.fail: Optional[Exception] = None

    @asynccontextmanager
    async def acquire(
        self,
        *,
        timeout: Optional[float] = None,
    ) -> AsyncGenerator[Connection, None]:
        """Lend a connection, or fail as the pool does when it cannot."""
        if self.fail is not None:
            raise self.fail
        connection = Connection(self.events, hangs=self.hangs)
        self.lent.append(connection)  # type: ignore[arg-type]
        try:
            yield connection
        finally:
            self.events.append("returned")


class Stand:
    """The psycopg adapter on stand-ins."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.pools, self.connections = _install_psycopg(monkeypatch)
        self.shut_down: list[Any] = []
        self.hang_listen: Optional[asyncio.Event] = None

        def shut_down(connection: Any) -> None:
            self.shut_down.append(connection)
            if isinstance(connection, Connection):
                connection.events.append("shut_down")
                connection.woken.set()
            elif self.hang_listen is not None:
                # A socket that was shut down fails the LISTEN waiting on it;
                # it does not answer it.
                connection.fail_listen = OSError("the socket was shut down")
                self.hang_listen.set()

        monkeypatch.setattr(_psycopg_port, "_shut_down", shut_down)
        # The stand's pools lend ``Connection``, which records what is done.
        self._make_pool = _psycopg_port.AsyncConnectionPool
        monkeypatch.setattr(_psycopg_port, "AsyncConnectionPool", self._lending)
        self.hangs = False
        self.fail: Optional[Exception] = None

    def _lending(self, dsn: str, **options: Any) -> LendingPool:
        made = self._make_pool(dsn, **options)
        pool = LendingPool(dsn, made.options)
        pool.hangs, pool.fail = self.hangs, self.fail
        self.pools.made[-1] = pool
        return pool

    def hold(self, dsn: str = DSN) -> HandleHold:
        """Build the hold of a store's handle."""
        return HandleHold(_psycopg_port.PsycopgDriver(), dsn)

    def link(self, query_timeout: Optional[float]) -> PortLink:
        """Build the link a store sends its statements through."""
        driver = _psycopg_port.PsycopgDriver()
        link = PortLink(lambda: driver, DSN)
        link.query_timeout = query_timeout
        return link

    def listen(
        self,
        dsn: str = DSN,
        probe: Optional[float] = None,
    ) -> ListenHold:
        """
        Build the hold of a listener.

        Args:
            dsn: the connection string.
            probe: seconds the first ``LISTEN`` may take; none by default.
        """
        adapter = _psycopg_port.PsycopgDriver(listen_probe_timeout=probe)
        return ListenHold(adapter, dsn)


@pytest.fixture
def stand(monkeypatch: pytest.MonkeyPatch) -> Stand:
    return Stand(monkeypatch)


# The pool.


async def test_the_pool_is_made_closed_and_opened_by_the_first_borrow(
    stand: Stand,
) -> None:
    hold = stand.hold()
    handle, _ = await hold.enter(None)

    (pool,) = stand.pools.made
    assert pool.opened == 0
    async with handle.connection(timeout=None):
        pass
    async with handle.connection(timeout=None):
        pass

    assert pool.opened == 2  # noqa: PLR2004  # once per borrow: open() is a no-op when open
    await hold.release(None)


async def test_when_the_pool_cannot_open__then_the_borrow_fails_redacted(
    stand: Stand,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    hold = stand.hold(dsn)
    handle, _ = await hold.enter(None)
    stand.pools.made[0].open = _failing_open(dsn, password)  # type: ignore[method-assign]

    with pytest.raises(DatabaseConnectionError) as raised:
        async with handle.connection(timeout=None):
            pass

    assert str(raised.value) == "no worker for <connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    await hold.release(None)


def _failing_open(dsn: str, password: str) -> Any:
    async def open_(*args: Any, **kwargs: Any) -> None:
        msg = f"no worker for {dsn} as {password}"
        raise OperationalError(msg)

    return open_


# The errors raised inside the block of the handle's connection().


async def test_an_error_inside_the_block__is_a_connection_error_without_the_string(
    stand: Stand,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    hold = stand.hold(dsn)
    handle, _ = await hold.enter(None)
    failed = OperationalError(f"server closed the connection for {dsn} as {password}")

    with pytest.raises(DatabaseConnectionError) as raised:
        async with handle.connection(timeout=None):
            raise failed

    error = raised.value
    assert type(error) is DatabaseConnectionError
    assert str(error) == "server closed the connection for <connection string> as ***"
    # Not chained: the converted error is shown alone. The context itself is
    # set by the generator that received the original, and hidden by ``from None``.
    assert error.__cause__ is None
    assert error.__suppress_context__ is True
    for text in (str(error), repr(error), *map(str, error.args)):
        assert password not in text
        assert dsn not in text
    await hold.release(None)


async def test_an_error_that_is_not_the_drivers__is_converted_the_same_way(
    stand: Stand,
) -> None:
    hold = stand.hold()
    handle, _ = await hold.enter(None)

    with pytest.raises(DatabaseConnectionError, match="not a number") as raised:
        async with handle.connection(timeout=None):
            msg = "not a number"
            raise ValueError(msg)

    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ is True
    await hold.release(None)


async def test_a_query_that_got_no_answer__passes_through_unchanged(
    stand: Stand,
) -> None:
    hold = stand.hold()
    handle, _ = await hold.enter(None)
    timeout = asyncio.TimeoutError()

    with pytest.raises(asyncio.TimeoutError) as raised:
        async with handle.connection(timeout=None):
            raise timeout

    assert raised.value is timeout
    await hold.release(None)


async def test_an_error_that_is_already_a_connection_error__passes_through_unchanged(
    stand: Stand,
) -> None:
    hold = stand.hold()
    handle, _ = await hold.enter(None)
    failed = DatabaseConnectionError("already redacted")

    with pytest.raises(DatabaseConnectionError) as raised:
        async with handle.connection(timeout=None):
            raise failed

    assert raised.value is failed
    await hold.release(None)


async def test_when_the_pool_cannot_lend__then_the_error_is_redacted_and_not_chained(
    stand: Stand,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    stand.fail = OperationalError(f"timeout reaching {dsn} as {password}")
    hold = stand.hold(dsn)
    handle, _ = await hold.enter(None)

    with pytest.raises(DatabaseConnectionError) as raised:
        async with handle.connection(timeout=None):
            pass

    assert str(raised.value) == "timeout reaching <connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    await hold.release(None)


# A statement sent through the link, and its deadline.


async def test_when_the_query_answers__then_the_row_comes_and_nothing_is_aborted(
    stand: Stand,
) -> None:
    link = stand.link(1.0)

    row = await fetch_first(link, ONE_ROW, [])

    assert row == {"v": "x"}
    assert stand.shut_down == []
    assert stand.pools.made[0].events == ["commit", "returned"]
    await link.release()


async def test_when_the_query_gets_no_answer__then_the_socket_is_shut_down_first(
    stand: Stand,
) -> None:
    stand.hangs = True
    link = stand.link(0.05)

    with pytest.raises(asyncio.TimeoutError):
        await fetch_first(link, ONE_ROW, [])

    pool = stand.pools.made[0]
    (connection,) = pool.lent
    # The two phases: the shutdown wakes the wait, and the connection is
    # closed only once the wait has ended, before the pool can lend it again.
    assert pool.events == ["shut_down", "close", "returned"]
    assert stand.shut_down == [connection]
    assert connection.closed
    await link.release()


async def test_a_query_that_got_no_answer__is_not_a_connection_error(
    stand: Stand,
) -> None:
    stand.hangs = True
    link = stand.link(0.05)

    with pytest.raises(asyncio.TimeoutError) as raised:
        await fetch_first(link, ONE_ROW, [])

    # The query's own timeout, which callers tell from a connection error.
    assert not isinstance(raised.value, DatabaseConnectionError)
    await link.release()


# The first LISTEN of the listen hold.


async def test_when_the_first_listen_gets_no_answer__then_it_is_given_up_in_time(
    stand: Stand,
) -> None:
    stand.hang_listen = stand.connections.hold_listen = asyncio.Event()
    # The deadline of the first LISTEN, which the driver was given.
    hold = stand.listen(probe=0.05)

    with pytest.raises(DatabaseConnectionError) as raised:
        await hold.start(CHANNEL, 0.05)

    (connection,) = stand.connections.made
    assert connection.is_closed()
    assert stand.shut_down == [connection]
    assert hold.native_connection() is None
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    # An error type the broker already handles, with a text that says what
    # went wrong and holds no connection string.
    assert str(raised.value) == "the first LISTEN got no answer within 0.05 s"
    await hold.stop(0.05)


async def test_when_there_is_no_query_timeout__then_the_first_listen_waits(
    stand: Stand,
) -> None:
    stand.connections.hold_listen = asyncio.Event()
    # No deadline, asked for: the default of a driver is 30 seconds.
    hold = stand.listen(probe=None)

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(hold.start(CHANNEL, None), 0.1)

    assert stand.shut_down == []
    assert stand.connections.made[0].is_closed()
