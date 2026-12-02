"""
The listen hold on the stand-ins of each driver's connection, with no database.

``ListenHold`` is what a ``LISTEN`` connection holds while it listens: the
handle and the listener. Each test reads what the hold does with them: when it
connects, what it shows of the connection, and what it leaves held when it
fails. The stand-ins are the ones of ``port_stands``.
"""

import asyncio

import pytest

from taskiq_postgresql.core.sql.identifier import as_identifier
from taskiq_postgresql.exceptions import DatabaseConnectionError
from tests.helpers import build_component, word
from tests.unit.port_stands import DSN, Rig, holders, rig

__all__ = ["rig"]

CHANNEL = as_identifier("channel", what="channel name")
LISTEN_NOT_OPEN = "the LISTEN connection is not open"
TWICE = 2


@pytest.mark.anyio
async def test_before_it_starts__the_connection_is_none_and_read_only(
    rig: Rig,
) -> None:
    hold = rig.listen()

    assert hold.native_connection() is None


@pytest.mark.anyio
async def test_before_it_starts__iterating_says_the_connection_is_not_open(
    rig: Rig,
) -> None:
    store = build_component("broker")._store

    with pytest.raises(DatabaseConnectionError) as raised:
        await store.payloads().__anext__()

    assert str(raised.value) == LISTEN_NOT_OPEN


@pytest.mark.anyio
async def test_when_started__the_connection_is_the_listeners_and_stopping_closes_it(
    rig: Rig,
) -> None:
    hold = rig.listen(application_name="x")

    await hold.start(CHANNEL, 1.0)

    connection = rig.connections.made[0]
    assert hold.native_connection() is connection
    assert connection.listening == ["channel"]
    assert connection.dsn == DSN
    assert connection.options == {"application_name": "x"}
    await hold.stop(1.0)
    assert connection.closed
    assert hold.native_connection() is None
    await hold.stop(1.0)
    assert len(rig.connections.made) == 1


@pytest.mark.anyio
async def test_it_starts_again_after_it_was_shut_down(rig: Rig) -> None:
    hold = rig.listen()

    await hold.start(CHANNEL, None)
    await hold.stop(None)
    await hold.start(CHANNEL, None)

    assert len(rig.connections.made) == TWICE
    assert hold.native_connection() is rig.connections.made[1]
    assert holders(rig.adapters[0]) == 1
    await hold.stop(None)


@pytest.mark.anyio
async def test_when_started_twice__then_the_first_connection_is_closed(
    rig: Rig,
) -> None:
    hold = rig.listen()

    await hold.start(CHANNEL, None)
    await hold.start(CHANNEL, None)

    first, second = rig.connections.made
    assert first.closed
    assert not second.is_closed()
    assert hold.native_connection() is second
    await hold.stop(None)


@pytest.mark.anyio
async def test_when_the_string_is_unreadable__then_the_listener_holds_nothing(
    rig: Rig,
) -> None:
    halves = (word(), word())
    hold = rig.listen(f"postgresql://u:{halves[0]}@{halves[1]}@localhost/d")

    with pytest.raises(DatabaseConnectionError) as raised:
        await hold.start(CHANNEL, None)

    assert halves[0] not in str(raised.value)
    assert raised.value.__context__ is None
    assert holders(rig.adapters[0]) == 0
    assert rig.connections.made == []
    assert hold.native_connection() is None
    await hold.stop(None)


@pytest.mark.anyio
async def test_when_the_connection_fails__then_the_error_is_redacted_and_nothing_held(
    rig: Rig,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    hold = rig.listen(dsn)
    rig.connections.fail = OSError(f"cannot connect with {dsn} as {password}")

    with pytest.raises(DatabaseConnectionError) as raised:
        await hold.start(CHANNEL, None)

    assert str(raised.value) == "cannot connect with <connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert holders(rig.adapters[0]) == 0
    assert hold.native_connection() is None
    rig.connections.fail = None
    await hold.start(CHANNEL, None)
    assert hold.native_connection() is rig.connections.made[0]
    await hold.stop(None)


@pytest.mark.anyio
async def test_when_listen_fails__then_the_connection_is_closed_and_nothing_is_held(
    rig: Rig,
) -> None:
    password = word()
    hold = rig.listen(f"postgresql://u:{password}@localhost/d")
    rig.connections.fail_listen = RuntimeError(f"refused for {password}")

    with pytest.raises(DatabaseConnectionError) as raised:
        await hold.start(CHANNEL, None)

    assert password not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert rig.connections.made[0].is_closed()
    assert holders(rig.adapters[0]) == 0
    assert hold.native_connection() is None


@pytest.mark.anyio
async def test_when_the_start_is_cancelled__then_the_connection_is_closed_and_none_held(
    rig: Rig,
) -> None:
    hold = rig.listen()
    rig.connections.hold_listen = asyncio.Event()

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(hold.start(CHANNEL, None), 0.05)

    assert rig.connections.made[0].is_closed()
    assert holders(rig.adapters[0]) == 0
    assert hold.native_connection() is None
