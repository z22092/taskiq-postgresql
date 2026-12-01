"""
What every adapter of the driver port must do with a listener, on a real PostgreSQL.

The listener half of ``test_port_conformance.py``, which holds the helpers and
the fixtures these tests use: each takes the ``driver`` fixture, so it runs
once per driver, and a test skips only for a capability the adapter declares,
never for a driver's name.
"""

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any, Optional

import pytest

from taskiq_postgresql.core.port.codec import binds
from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from taskiq_postgresql.core.port.errors import passwords
from taskiq_postgresql.core.port.handle import NOT_OPEN, HandleBase
from taskiq_postgresql.core.port.protocol import Listener
from taskiq_postgresql.core.sql import Identifier
from taskiq_postgresql.core.sql.catalog import notify_statement
from taskiq_postgresql.exceptions import DatabaseConnectionError
from tests import test_port_conformance as conformance
from tests.helpers import (
    NOTIFY_DELIVERS_WITHIN,
    listen_backends,
    terminate_backends,
    with_sslmode_allow,
    word,
)
from tests.silent_proxy import SilentProxy
from tests.test_port_conformance import (
    ACQUIRE_WAIT,
    IDLE,
    SILENT_DEADLINE,
    SLACK,
    assert_nothing_leaked,
    open_handle,
    skips_keyed_on_a_driver,
)

pytestmark = pytest.mark.anyio

# The fixtures of the conformance module, under their own names: a fixture
# imported by name would be shadowed by the parameter that asks for it.
adapter_class = conformance.adapter_class
make_port = conformance.make_port


async def next_payload(
    incoming: AsyncIterator[Optional[str]],
    within: float,
) -> Optional[str]:
    """The next item of ``incoming``, which is a payload or ``None`` for idle."""
    return await asyncio.wait_for(anext(incoming), within)


async def notify(
    port: Any,
    handle: HandleBase[Any, Any],
    channel: str,
    payload: str,
) -> None:
    """Send ``payload`` on ``channel`` through a connection of ``handle``."""
    statement = notify_statement()
    async with handle.connection(timeout=ACQUIRE_WAIT) as connection:
        await connection.execute(statement, binds(port, statement, [channel, payload]))


async def stopped(listener: Listener) -> None:
    """Stop ``listener`` within the time a test allows."""
    await listener.stop(timeout=ACQUIRE_WAIT)


async def test_a_notification_sent_after_start_is_received(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    channel, payload = word(), word()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(channel, what="channel name"))

    try:
        await listener.start()
        await notify(port, handle, channel, payload)
        incoming = listener.receive(idle=IDLE)
        received = None
        deadline = time.monotonic() + NOTIFY_DELIVERS_WITHIN
        while received is None and time.monotonic() < deadline:
            received = await next_payload(incoming, NOTIFY_DELIVERS_WITHIN)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)

    assert received == payload


async def test_a_quiet_listener_reports_idle_and_goes_on_receiving(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    channel, payload = word(), word()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(channel, what="channel name"))

    try:
        await listener.start()
        incoming = listener.receive(idle=IDLE)
        quiet = await next_payload(incoming, IDLE + SLACK)
        await notify(port, handle, channel, payload)
        later = None
        deadline = time.monotonic() + NOTIFY_DELIVERS_WITHIN
        while later is None and time.monotonic() < deadline:
            later = await next_payload(incoming, NOTIFY_DELIVERS_WITHIN)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)

    assert quiet is None
    assert later == payload


async def test_a_lost_listener_connection_makes_receive_raise(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
    postgres_table: str,
) -> None:
    port = make_port()
    channel = f"{word()}{postgres_table}"
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(channel, what="channel name"))

    try:
        await listener.start()
        pids = await listen_backends(postgresql_dsn, channel)
        assert pids
        await terminate_backends(postgresql_dsn, pids)
        incoming = listener.receive(idle=IDLE)

        async def until_it_raises() -> None:
            while True:
                await anext(incoming)

        with pytest.raises(DatabaseConnectionError):
            await asyncio.wait_for(until_it_raises(), ACQUIRE_WAIT)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)


async def test_a_ping_on_a_healthy_listener_returns(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(word(), what="channel name"))

    try:
        await listener.start()
        await asyncio.wait_for(listener.ping(timeout=ACQUIRE_WAIT), ACQUIRE_WAIT)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)


async def test_a_ping_through_a_silent_path_raises_within_its_deadline(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()

    async with SilentProxy(postgresql_dsn) as proxy:
        handle = await open_handle(port, with_sslmode_allow(proxy.dsn))
        listener = handle.listener(Identifier.parse(word(), what="channel name"))
        try:
            await listener.start()
            assert proxy.silence(listen=True) >= 1

            started = time.monotonic()
            with pytest.raises((asyncio.TimeoutError, DatabaseConnectionError)):
                await listener.ping(timeout=SILENT_DEADLINE)
            elapsed = time.monotonic() - started
        finally:
            await listener.stop(timeout=SILENT_DEADLINE)
            await handle.release(timeout=ACQUIRE_WAIT)

    assert elapsed < SILENT_DEADLINE + ABORT_WAIT + SLACK


async def test_stopping_a_listener_on_a_silent_path_returns_within_its_deadline(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()

    async with SilentProxy(postgresql_dsn) as proxy:
        handle = await open_handle(port, with_sslmode_allow(proxy.dsn))
        listener = handle.listener(Identifier.parse(word(), what="channel name"))
        try:
            await listener.start()
            assert proxy.silence(listen=True) >= 1

            started = time.monotonic()
            await listener.stop(timeout=SILENT_DEADLINE)
            elapsed = time.monotonic() - started
        finally:
            await handle.release(timeout=ACQUIRE_WAIT)

    assert elapsed < SILENT_DEADLINE + ABORT_WAIT + SLACK


async def test_stopping_a_healthy_listener_returns_at_once(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(word(), what="channel name"))

    try:
        await listener.start()
        started = time.monotonic()
        await listener.stop(timeout=ACQUIRE_WAIT)
        elapsed = time.monotonic() - started
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    assert elapsed < SLACK


async def test_a_listener_that_cannot_connect_raises_without_the_string_or_the_password(
    connection_failure_dsn: str,
    make_port: Callable[[], Any],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    port = make_port()
    handle = port.acquire(connection_failure_dsn)
    error: Optional[Exception] = None

    try:
        try:
            # A driver that parses the string itself (psycopg) refuses one it
            # cannot read when the handle opens, before any listener exists.
            await handle.open()
            listener = handle.listener(Identifier.parse(word(), what="channel name"))
            await listener.start()
        except Exception as raised:
            error = raised
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    # The error is raised at all: without that, nothing below proves anything.
    assert isinstance(error, DatabaseConnectionError)
    secrets = {connection_failure_dsn, *passwords(connection_failure_dsn)}
    assert_nothing_leaked(error, caplog, secrets)


async def test_a_listener_of_a_handle_that_is_not_open_cannot_start(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = port.acquire(postgresql_dsn)
    listener = handle.listener(Identifier.parse(word(), what="channel name"))

    try:
        with pytest.raises(DatabaseConnectionError) as raised:
            await listener.start()
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)

    assert str(raised.value) == NOT_OPEN


async def test_a_listener_that_was_not_started_refuses_to_ping_and_to_receive(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(word(), what="channel name"))

    try:
        with pytest.raises(DatabaseConnectionError):
            await listener.ping(timeout=ACQUIRE_WAIT)
        with pytest.raises(DatabaseConnectionError):
            await next_payload(listener.receive(idle=IDLE), ACQUIRE_WAIT)
    finally:
        await handle.release(timeout=ACQUIRE_WAIT)


async def test_starting_a_listener_twice_listens_once(
    postgresql_dsn: str,
    make_port: Callable[[], Any],
) -> None:
    port = make_port()
    channel = word()
    handle = await open_handle(port, postgresql_dsn)
    listener = handle.listener(Identifier.parse(channel, what="channel name"))

    try:
        await listener.start()
        await listener.start()
        backends = await listen_backends(postgresql_dsn, channel)
    finally:
        await stopped(listener)
        await handle.release(timeout=ACQUIRE_WAIT)

    assert len(backends) == 1


# No skip is keyed on a driver's name.


def test_no_skip_of_this_module_is_keyed_on_a_driver() -> None:
    source = Path(__file__).read_text(encoding="utf-8")

    assert skips_keyed_on_a_driver(source) == []
