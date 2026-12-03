"""
One driver instance shared by components: its last release is always bounded.

Components given the same driver instance share one handle, so the component
that lets go last closes the pool whatever the others asked for. The stand-in
below has a pool whose close outlasts every deadline in these tests.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from typing import Any, Optional

import pytest

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.core.port.handle import DriverBase, HandleBase
from taskiq_postgresql.core.port.hold import HandleHold, ListenHold
from taskiq_postgresql.core.port.protocol import Capabilities, Connection, Listener
from taskiq_postgresql.core.sql import Identifier, ParamType
from taskiq_postgresql.core.sql.identifier import as_identifier
from taskiq_postgresql.result_backend import PostgresqlResultBackend

pytestmark = pytest.mark.anyio

DSN = "postgresql://u@localhost/db"
QUERY_TIMEOUT = 0.2
# A close that no deadline here covers: a bound that is not applied shows as
# a run that lasts this long, and the test still ends.
SLOW_CLOSE = 3.0


class SlowPool:
    """A native pool that records how it was closed."""

    def __init__(self) -> None:
        self.closed = False
        self.terminated = False


class QuietListener:
    """A listener that has nothing to say and closes at once."""

    async def start(self) -> None:
        """Start listening."""

    async def stop(self, *, timeout: Optional[float]) -> None:
        """Close at once."""

    async def ping(self, *, timeout: Optional[float]) -> None:
        """Answer at once."""

    def receive(self, *, idle: float) -> AsyncIterator[Optional[str]]:
        """Not read by these tests."""
        raise NotImplementedError


class SlowHandle(HandleBase[SlowPool, object]):
    """A handle whose pool takes ``SLOW_CLOSE`` seconds to close."""

    async def _create_pool(self) -> SlowPool:
        return SlowPool()

    def _borrow(
        self,
        pool: SlowPool,
        timeout: Optional[float],
    ) -> AbstractAsyncContextManager[object]:
        raise NotImplementedError

    def _wrap(self, native: object) -> Connection:
        raise NotImplementedError

    async def _close_pool(self, pool: SlowPool, timeout: Optional[float]) -> None:
        await asyncio.sleep(SLOW_CLOSE)
        pool.closed = True

    def _terminate_pool(self, pool: SlowPool) -> None:
        pool.terminated = True

    def listener(self, channel: Identifier) -> Listener:
        """Return a listener that does nothing."""
        return QuietListener()


class SlowDriver(DriverBase):
    """A driver of the port whose handles close slowly."""

    name = "slow"
    capabilities = Capabilities(abort=True)

    def _new_handle(self, dsn_source: Any) -> SlowHandle:
        return SlowHandle(self, dsn_source)

    def encode(self, value: object, type_: ParamType) -> object:
        """Return ``value`` as it is."""
        return value

    def decode(self, value: object, type_: ParamType) -> object:
        """Return ``value`` as it is."""
        return value


def channel() -> Identifier:
    return as_identifier("channel", what="channel name")


async def test_the_last_release_of_a_shared_driver_is_bounded_and_forced() -> None:
    driver = SlowDriver()
    backend, store, listening = (
        HandleHold(driver, DSN),
        HandleHold(driver, DSN),
        ListenHold(driver, DSN),
    )
    await backend.enter(None)
    await store.enter(QUERY_TIMEOUT)
    await listening.start(channel(), QUERY_TIMEOUT)
    pool = backend.current_pool()
    assert isinstance(pool, SlowPool)
    loop = asyncio.get_running_loop()

    # The holder without a deadline lets go first, and the listener last.
    await backend.release(None)
    await store.release(QUERY_TIMEOUT)
    started = loop.time()
    await listening.stop(QUERY_TIMEOUT)
    took = loop.time() - started

    assert took < SLOW_CLOSE / 2
    assert pool.terminated
    assert not pool.closed


async def test_a_broker_shutdown_on_a_shared_driver_ends_within_its_deadline() -> None:
    driver = SlowDriver()
    backend: PostgresqlResultBackend[Any] = PostgresqlResultBackend(DSN, driver=driver)
    broker = PostgresqlBroker(
        DSN,
        driver=driver,
        result_backend=backend,
        query_timeout=QUERY_TIMEOUT,
    )
    # What startup() opens, without a database: the backend's pool, the
    # broker's pool and its LISTEN connection, three holders of one handle.
    await backend._store.link.port_handle()
    await broker._store.link.port_handle()
    await broker._store.listen_start(broker._channel)
    pool = backend._store.link.current_pool()
    assert isinstance(pool, SlowPool)
    loop = asyncio.get_running_loop()

    # shutdown() lets the result backend go first, and it has no deadline.
    started = loop.time()
    await broker.shutdown()
    took = loop.time() - started

    # Twice query_timeout bounds each close; the slack is for a busy machine.
    assert took < SLOW_CLOSE / 2
    assert pool.terminated
    assert not pool.closed
