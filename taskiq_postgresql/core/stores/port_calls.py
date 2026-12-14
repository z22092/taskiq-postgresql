"""
One statement on the driver port, as the stores and the startup flow send it.

A ``PortLink`` joins the driver of a component to the connection string it
uses and holds the handle between them; a call lends one connection, encodes
the values by the types of the statement, runs it and decodes the rows. The
module names no driver.
"""

from __future__ import annotations

import asyncio
import logging
from asyncio import FIRST_COMPLETED, ensure_future, wait
from asyncio import TimeoutError as AsyncTimeoutError
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, Optional, TypeVar

from taskiq_postgresql.core.port.codec import binds, rows
from taskiq_postgresql.core.port.deadlines import bounded
from taskiq_postgresql.core.port.handle import HandleBase
from taskiq_postgresql.core.port.hold import HandleHold
from taskiq_postgresql.core.port.protocol import Connection, Driver, Handle, Row
from taskiq_postgresql.core.sql import Statement
from taskiq_postgresql.core.sql.identifier import excerpt
from taskiq_postgresql.exceptions import DatabaseConnectionError

logger = logging.getLogger(__name__)

NO_DSN_YET = (
    "No connection string yet: a callable DSN is resolved by "
    "startup(), so call startup() before using the component."
)
"""What a link says when asked for a connection before the string is bound."""

# What the first row is until the query has returned, None being an answer too.
_NOT_READ: Any = object()

T = TypeVar("T")


class PortLink:
    """
    The driver a component uses, the connection string and the handle held.

    The driver is read at each use, so a driver a component is given instead is
    the one used; a handle is held for one driver and one string.

    Attributes:
        query_timeout: Seconds a query and a close may take before the
            connection is given up; ``None`` for no deadline. The broker sets
            it; the other components leave it ``None``.
        dsn: The connection string, as the component bound it.
        deadline_expiries: How many queries of the link ran out of
            ``query_timeout``.
    """

    def __init__(self, driver_of: Callable[[], Driver], dsn: str = "") -> None:
        """
        Build a link that holds no handle.

        Args:
            driver_of: Returns the driver in use.
            dsn: The connection string until the component binds another one.
        """
        self._driver_of = driver_of
        self.query_timeout: Optional[float] = None
        self.dsn = dsn
        self.deadline_expiries = 0
        self._hold: Optional[HandleHold] = None
        self._made_for: Optional[tuple[Driver, str]] = None
        # The holds a swapped driver left behind while they held a handle: the
        # link no longer reads them, but their pools are still open until
        # release() gives them back.
        self._replaced: list[HandleHold] = []

    @property
    def driver(self) -> Driver:
        """The driver in use."""
        return self._driver_of()

    def _current(self) -> HandleHold:
        """Return the hold of the driver and the string in use."""
        driver, dsn = self._driver_of(), self.dsn
        hold, made = self._hold, self._made_for
        # A hold that has a handle keeps it, as a pool stays open for the
        # string it was made with; one without is made again for what is now.
        if (
            hold is None
            or made is None
            or made[0] is not driver
            or (hold.handle is None and made[1] != dsn)
        ):
            if self._hold is not None and self._hold.handle is not None:
                self._replaced.append(self._hold)
            hold = self._hold = HandleHold(driver, dsn)
            self._made_for = (driver, dsn)
        return hold

    @property
    def port_lease_timeout(self) -> Optional[float]:
        """
        Seconds the lend of a connection may wait.

        ``query_timeout`` for a driver whose pool takes its wait from it
        (``lease_follows_query_timeout``, an internal trait of the driver's
        class); ``None``, the pool's own wait, for any other.
        """
        follows = getattr(self.driver, "lease_follows_query_timeout", False)
        return self.query_timeout if follows else None

    @property
    def port_encodes_before_lend(self) -> bool:
        """Whether the driver wants a read's values encoded before the lend."""
        return bool(getattr(self.driver, "encodes_before_lend", False))

    def ensure_bound(self) -> None:
        """
        Refuse to go on while the link has no connection string.

        An empty string would make a driver connect to the local defaults.

        Raises:
            DatabaseConnectionError: if the string is empty: a callable DSN is
                resolved by ``startup()``.
        """
        if not self.dsn:
            raise DatabaseConnectionError(NO_DSN_YET)

    async def port_handle(self) -> tuple[Handle, Driver]:
        """
        Open the handle, if it is not open, and return it with the driver.

        Raises:
            DatabaseConnectionError: if the link has no connection string yet,
                or the handle could not be opened.
        """
        self.ensure_bound()
        return await self._current().enter(self.query_timeout)

    def current_pool(self) -> Optional[Any]:
        """Return the native pool, or ``None`` while none is open."""
        hold = self._hold
        return None if hold is None else hold.current_pool()

    async def release(self) -> None:
        """
        Give the handle back, which closes the pool unless a listener holds one.

        By force once ``query_timeout`` runs out, where the driver can. The
        handle of a driver the component swapped out goes back too, oldest
        first and each with the same wait, then the current one; one that fails
        does not keep the others from going back, and the first error is
        raised.
        """
        failure: Optional[Exception] = None
        # Taken off the list one at a time, so that a call cancelled midway
        # leaves the rest for the next one.
        while self._replaced:
            hold = self._replaced.pop(0)
            try:
                await hold.release(self.query_timeout)
            except Exception as error:
                failure = failure or error
        current = self._hold
        if current is not None:
            try:
                await current.release(self.query_timeout)
            except Exception as error:
                failure = failure or error
        if failure is not None:
            raise failure


async def fetch_first(
    link: PortLink,
    statement: Statement,
    values: Sequence[object],
) -> Optional[Row]:
    """
    Run ``statement`` on one lent connection and return its first row.

    The values are encoded inside the lend, so an error they raise is the one
    the lend gives. The query is bounded by ``query_timeout``, see
    ``_answer``. A row read before the connection is given back is delivered
    even if giving it back fails: the query is done, and a write it made has
    already committed (the cleanup's ``CleanupQuery`` has deleted the rows it
    counts).

    Args:
        link: The store's link to its driver, which lends the connection.
        statement: The statement of the catalog.
        values: The values to bind, in the order of ``statement.params``.

    Returns:
        The first row, decoded, or ``None`` when the statement returned none.

    Raises:
        asyncio.TimeoutError: if the query got no answer within
            ``query_timeout``.
        ValueError: if ``values`` do not match the binds of ``statement``.
    """
    handle, port = await link.port_handle()

    async def first(connection: Connection) -> Optional[Row]:
        found = await connection.fetch(statement, binds(port, statement, values))
        decoded = rows(port, statement, found[:1])
        return decoded[0] if decoded else None

    return await _answer(link, handle, port, first)


async def claim_first(
    link: PortLink,
    statement: Statement,
    values: Sequence[object],
) -> Optional[Row]:
    """
    Run a claim in a transaction that commits only once its row is read.

    The claim takes its row (a ``DELETE ... RETURNING``), and the transaction
    commits only after the row has come back, so the row leaves the table
    only once the caller has it. The whole transaction, from ``BEGIN`` to
    ``COMMIT``, is bounded by ``query_timeout`` (see ``_answer``): a claim
    given up before its ``COMMIT`` drops its connection, or the pool that lent
    it, and the server rolls the ``DELETE`` back, so the row stays for the
    next claim.

    A ``COMMIT`` whose answer never came is a doubt no client can settle: the
    server may have committed it. The row is not delivered then, so it is
    delivered at most once. A ``COMMIT`` that fails raises its error and
    delivers nothing too.

    Once the transaction has committed, the row is delivered even if giving
    the connection back to the pool fails, which is logged as a warning: the
    ``DELETE`` has already taken the row, and dropping it there would lose
    the message. The row is decoded after the ``COMMIT``, so a row the codec
    cannot read raises without being rolled back to be claimed again.

    Args:
        link: The store's link to its driver, which lends the connection.
        statement: The claim, from the catalog.
        values: The values to bind, in the order of ``statement.params``.

    Returns:
        The first row, decoded, or ``None`` when the claim took none.

    Raises:
        asyncio.TimeoutError: if the transaction did not commit within
            ``query_timeout``.
        ValueError: if ``values`` do not match the binds of ``statement``.
    """
    handle, port = await link.port_handle()

    def claiming(connection: Connection) -> Awaitable[list[Row]]:
        return _in_transaction(connection, statement, binds(port, statement, values))

    found = await _answer(link, handle, port, claiming)
    # Decoded after the COMMIT, as before: a row the codec cannot read is not
    # rolled back to be claimed, and fail, again and again.
    decoded = rows(port, statement, found[:1])
    return decoded[0] if decoded else None


async def _in_transaction(
    connection: Connection,
    statement: Statement,
    args: Sequence[object],
) -> list[Row]:
    """Run ``statement`` in a transaction of ``connection``; return once committed."""
    async with connection.transaction() as inside:
        return await inside.fetch(statement, args)


async def fetch_rows(
    link: PortLink,
    statement: Statement,
    values: Sequence[object],
) -> list[Row]:
    """
    Run ``statement`` on one lent connection and return every row, with no deadline.

    The values are encoded inside the lend, as the driver's own ``exists``
    does.

    Args:
        link: The store's link to its driver, which lends the connection.
        statement: The statement of the catalog.
        values: The values to bind, in the order of ``statement.params``.

    Returns:
        The rows, decoded, in the order the statement returned them.

    Raises:
        ValueError: if ``values`` do not match the binds of ``statement``.
    """
    return await _fetch_rows(link, statement, values, early=False, decode=True)


async def select_rows(
    link: PortLink,
    statement: Statement,
    values: Sequence[object],
    *,
    decode: bool = True,
) -> list[Row]:
    """
    Run a ``SELECT`` on one lent connection and return every row, with no deadline.

    Where the values are encoded is the link's to say (``port_encodes_before_lend``):
    ahead of the lend or inside it, as the driver's own binding wants.

    Args:
        link: The store's link to its driver, which lends the connection.
        statement: The statement of the catalog.
        values: The values to bind, in the order of ``statement.params``.
        decode: Decode each column by its type; ``False`` returns the driver's
            native value for each, as the driver's own ``select`` does (asyncpg
            hands JSONB back as text), for a caller that reads it from there.

    Returns:
        The rows, in the order the statement returned them.

    Raises:
        ValueError: if ``values`` do not match the binds of ``statement``.
    """
    return await _fetch_rows(
        link,
        statement,
        values,
        early=link.port_encodes_before_lend,
        decode=decode,
    )


async def _fetch_rows(
    link: PortLink,
    statement: Statement,
    values: Sequence[object],
    *,
    early: bool,
    decode: bool,
) -> list[Row]:
    handle, port = await link.port_handle()
    ahead = binds(port, statement, values) if early else None
    async with handle.connection(timeout=link.port_lease_timeout) as connection:
        args = binds(port, statement, values) if ahead is None else ahead
        found = await connection.fetch(statement, args)
        return rows(port, statement, found) if decode else found


async def execute_statement(
    link: PortLink,
    statement: Statement,
    values: Sequence[object],
) -> None:
    """
    Run ``statement`` on one lent connection and discard its rows, with no deadline.

    Args:
        link: The store's link to its driver, which lends the connection.
        statement: The statement of the catalog.
        values: The values to bind, in the order of ``statement.params``.

    Raises:
        ValueError: if ``values`` do not match the binds of ``statement``.
    """
    handle, port = await link.port_handle()
    async with handle.connection(timeout=link.port_lease_timeout) as connection:
        await connection.execute(statement, binds(port, statement, values))


async def _answer(
    link: PortLink,
    handle: Handle,
    port: Driver,
    work: Callable[[Connection], Awaitable[T]],
) -> T:
    """
    Run ``work`` on one lent connection, bounded by ``query_timeout``.

    A driver that can abort one connection bounds the work with ``bounded``
    and its ``abort``. One that cannot gets the same deadline when its handle
    is a ``HandleBase``, whose pool the core can rebuild (``_rebuild_bound``).
    Any other runs with no deadline: a connection given up and not dropped
    would be lent again with the query still running on it. Each deadline
    that runs out counts in ``link.deadline_expiries``.

    Raises:
        asyncio.TimeoutError: if ``work`` got no answer within
            ``query_timeout``.
    """
    timeout = link.query_timeout
    if port.capabilities.abort:
        return await _lend(link, handle, work, abort=True)
    if timeout is None or not isinstance(handle, HandleBase):
        return await _lend(link, handle, work, abort=False)
    return await _rebuild_bound(link, handle, work, timeout)


async def _lend(
    link: PortLink,
    handle: Handle,
    work: Callable[[Connection], Awaitable[T]],
    *,
    abort: bool,
    lent: Optional[asyncio.Event] = None,
) -> T:
    """
    Lend a connection, run ``work`` on it and give it back.

    What ``work`` returned is delivered even if giving the connection back
    fails, which is logged as a warning: the query is done, and a write it
    made has committed.

    Args:
        link: The store's link, which has the deadline and the lend's wait.
        handle: The handle that lends the connection.
        work: What to run on the connection.
        abort: Bound ``work`` by ``query_timeout`` with the connection's
            ``abort``.
        lent: Set once the connection is lent, for a caller whose deadline
            starts then.
    """
    found: Any = _NOT_READ
    try:
        async with handle.connection(timeout=link.port_lease_timeout) as connection:
            if lent is not None:
                lent.set()
            answer = work(connection)
            if not abort:
                found = await answer
            else:
                try:
                    found = await bounded(answer, link.query_timeout, connection.abort)
                except AsyncTimeoutError:
                    link.deadline_expiries += 1
                    raise
    except Exception as error:
        if found is _NOT_READ:
            raise
        logger.warning(
            "Releasing a connection to the pool failed after its query (%s)",
            excerpt(repr(error)),
        )
    return found


async def _rebuild_bound(
    link: PortLink,
    handle: HandleBase[Any, Any],
    work: Callable[[Connection], Awaitable[T]],
    timeout: float,
) -> T:
    """
    Bound ``work`` on a driver that cannot abort, and rebuild its pool.

    The lend, the work and the giving back run in a task of their own, so
    the task holds the connection until the server answers: psqlpy cannot
    drop one connection, and a transaction told to stop still waits for the
    server to roll it back. The deadline starts once the connection is lent,
    as the abort of the other drivers bounds only the work. When it runs out,
    the pool that lent the connection is closed at once (``drop_pool``), so
    the connection is dropped when it comes back, never lent again. Then the
    task is told to stop and left to end on its own, and a new pool is built
    (``restore_pool``).

    Raises:
        asyncio.TimeoutError: if ``work`` did not end within ``timeout``.
    """
    generation = handle.generation
    lent = asyncio.Event()
    task = ensure_future(_lend(link, handle, work, abort=False, lent=lent))
    try:
        await _until_lent(task, lent)
        await wait({task}, timeout=timeout)
    except BaseException:
        # The caller was cancelled: the query is not known to be stuck, so the
        # pool stays; the task is stopped and left to end on its own.
        _leave(task)
        raise
    # No await from here to the cancel: a task that ended in between would
    # see its rows dropped, and a claim's row taken for nobody.
    if task.done():
        return task.result()
    handle.drop_pool(generation)
    _leave(task)
    link.deadline_expiries += 1
    await handle.restore_pool()
    raise AsyncTimeoutError


async def _until_lent(task: "asyncio.Future[Any]", lent: asyncio.Event) -> None:
    """Wait, with no deadline, until ``task`` has a connection or has ended."""
    waiting = ensure_future(lent.wait())
    try:
        await wait({task, waiting}, return_when=FIRST_COMPLETED)
    finally:
        waiting.cancel()


def _leave(task: "asyncio.Future[Any]") -> None:
    """Cancel ``task`` and let it end on its own; its error is read, not raised."""
    task.cancel()
    task.add_done_callback(_read_error)


def _read_error(task: "asyncio.Future[Any]") -> None:
    """Read the error of a task left to end, so asyncio does not report it."""
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        logger.debug(
            "A query given up at its deadline ended with %s",
            type(error).__name__,
        )
