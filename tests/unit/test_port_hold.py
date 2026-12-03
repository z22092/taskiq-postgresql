"""
The handle a store holds, on the stand-ins of each driver's pool, with no database.

How many holders a handle keeps, when it makes and closes the pool, what an
error says and what the lend of a connection waits for are proved here of
``HandleHold`` and ``PortLink``, which the stores use. The stand-ins are the
ones of ``port_stands``.
"""

import asyncio
import logging
from typing import Any

import pytest

from taskiq_postgresql.core.port import hold as hold_module
from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from taskiq_postgresql.core.port.hold import HandleHold, ListenHold
from taskiq_postgresql.core.sql.identifier import as_identifier
from tests.helpers import word
from tests.unit.fake_port import FakePort
from tests.unit.port_stands import DSN, QUERY_TIMEOUT, Rig, holders, rig

__all__ = ["rig"]

TWICE = 2


def hold_over(rig: Rig, dsn: str = DSN, **options: Any) -> HandleHold:
    """Build a hold over an adapter that lists its holders."""
    return HandleHold(rig.adapter_class(**options), dsn)


@pytest.mark.anyio
async def test_when_entered_twice__then_one_holder_and_one_pool(
    rig: Rig,
) -> None:
    hold = hold_over(rig)

    first = await hold.enter(None)
    second = await hold.enter(None)

    assert first == second
    assert len(rig.pools.made) == 1
    assert len(rig.adapters) == 1
    assert holders(rig.adapters[0]) == 1
    await hold.release(None)


@pytest.mark.anyio
async def test_when_entered_at_once__then_one_pool_is_made(rig: Rig) -> None:
    hold = hold_over(rig)

    await asyncio.gather(*(hold.enter(None) for _ in range(5)))

    assert len(rig.pools.made) == 1
    assert holders(rig.adapters[0]) == 1
    await hold.release(None)


def test_when_entered_under_two_event_loops__then_each_gets_its_own_pool(
    rig: Rig,
) -> None:
    hold = hold_over(rig)

    async def enter_and_release() -> None:
        await hold.enter(None)
        assert hold.current_pool() is not None
        await hold.release(None)

    # The lock that serializes the first entry is made for the running loop: one
    # made in the constructor would be bound to the first loop on Python 3.10.
    asyncio.run(enter_and_release())
    asyncio.run(enter_and_release())

    assert len(rig.pools.made) == TWICE
    assert [pool.closed for pool in rig.pools.made] == [1, 1]


@pytest.mark.anyio
async def test_when_the_string_is_unreadable__then_nothing_is_held_and_entry_can_retry(
    rig: Rig,
) -> None:
    from taskiq_postgresql.exceptions import DatabaseConnectionError  # noqa: PLC0415

    halves = (word(), word())
    adapter = rig.adapter_class()
    hold = HandleHold(adapter, f"postgresql://u:{halves[0]}@{halves[1]}@localhost/d")

    with pytest.raises(DatabaseConnectionError) as raised:
        await hold.enter(None)

    assert halves[0] not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert holders(adapter) == 0
    assert hold.current_pool() is None
    assert rig.pools.made == []
    retry = HandleHold(adapter, DSN)
    await retry.enter(None)
    assert retry.current_pool() is rig.pools.made[0]
    assert holders(adapter) == 1
    await retry.release(None)


@pytest.mark.anyio
async def test_when_the_pool_cannot_be_made__then_nothing_is_held_and_entry_can_retry(
    rig: Rig,
) -> None:
    from taskiq_postgresql.exceptions import DatabaseConnectionError  # noqa: PLC0415

    password = word()
    dsn = f"postgresql://u:{password}@localhost/d"
    adapter = rig.adapter_class()
    hold = HandleHold(adapter, dsn)
    rig.pools.fail = OSError(f"cannot connect with {dsn} as {password}")

    with pytest.raises(DatabaseConnectionError) as raised:
        await hold.enter(None)

    assert str(raised.value) == "cannot connect with <connection string> as ***"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert holders(adapter) == 0
    assert hold.current_pool() is None
    rig.pools.fail = None
    await hold.enter(None)
    assert hold.current_pool() is rig.pools.made[0]
    assert holders(adapter) == 1
    await hold.release(None)


@pytest.mark.anyio
async def test_when_there_is_no_connection_string_yet__then_its_text_reaches_the_caller(
    rig: Rig,
) -> None:
    from taskiq_postgresql.core.stores.port_calls import PortLink  # noqa: PLC0415
    from taskiq_postgresql.exceptions import DatabaseConnectionError  # noqa: PLC0415

    adapter = rig.adapter_class()
    link = PortLink(lambda: adapter, "")

    with pytest.raises(DatabaseConnectionError, match="No connection string yet"):
        await link.port_handle()

    assert holders(adapter) == 0
    assert link.current_pool() is None
    link.dsn = DSN
    await link.port_handle()
    assert rig.pools.made[0].dsn == DSN
    await link.release()


@pytest.mark.anyio
async def test_a_connection_is_lent_for_query_timeout(rig: Rig) -> None:
    from taskiq_postgresql.core.stores.port_calls import PortLink  # noqa: PLC0415

    adapter = rig.adapter_class()
    link = PortLink(lambda: adapter, DSN)
    link.query_timeout = QUERY_TIMEOUT

    handle, _ = await link.port_handle()
    async with handle.connection(timeout=link.port_lease_timeout):
        pass

    # A pool that has its own wait, or none, is asked for none: ``None``, not a
    # deadline that would be new.
    assert rig.pools.made[0].lent[0].timeout == (
        QUERY_TIMEOUT if rig.bounds_the_wait else None
    )
    await link.release()


@pytest.mark.anyio
async def test_the_link_asks_the_pool_for_the_wait_it_tells_the_core_to_lend_for(
    rig: Rig,
) -> None:
    from taskiq_postgresql.core.stores.port_calls import PortLink  # noqa: PLC0415

    adapter = rig.adapter_class()
    link = PortLink(lambda: adapter, DSN)
    link.query_timeout = QUERY_TIMEOUT
    expected = QUERY_TIMEOUT if rig.bounds_the_wait else None

    handle, _ = await link.port_handle()
    for _ in range(TWICE):
        async with handle.connection(timeout=link.port_lease_timeout):
            pass

    assert link.port_lease_timeout == expected
    assert [lent.timeout for lent in rig.pools.made[0].lent] == [expected] * TWICE
    await link.release()


@pytest.mark.anyio
async def test_the_link_declares_where_a_select_encodes(rig: Rig) -> None:
    from taskiq_postgresql.core.stores.port_calls import PortLink  # noqa: PLC0415

    adapter = rig.adapter_class()
    link = PortLink(lambda: adapter, DSN)

    assert link.port_encodes_before_lend is rig.encodes_before_lend


@pytest.mark.anyio
async def test_port_handle_opens_the_handle_and_returns_it_with_its_adapter(
    rig: Rig,
) -> None:
    from taskiq_postgresql.core.stores.port_calls import PortLink  # noqa: PLC0415

    adapter = rig.adapter_class()
    link = PortLink(lambda: adapter, DSN)

    handle, held_by = await link.port_handle()
    again, same_adapter = await link.port_handle()

    assert (again, same_adapter) == (handle, held_by)
    assert held_by is adapter is rig.adapters[0]
    assert handle.current_pool() is link.current_pool() is rig.pools.made[0]
    assert holders(adapter) == 1
    await link.release()
    assert link.current_pool() is None


@pytest.mark.anyio
async def test_the_options_are_read_when_the_pool_is_made(rig: Rig) -> None:
    hold = hold_over(rig, min_size=3)

    await hold.enter(None)

    assert rig.pools.made[0].options == {"min_size": 3}
    await hold.release(None)


@pytest.mark.anyio
async def test_the_pool_is_the_one_the_handle_holds(rig: Rig) -> None:
    hold = hold_over(rig)
    assert hold.current_pool() is None

    await hold.enter(None)
    assert hold.current_pool() is rig.pools.made[0]

    await hold.release(None)
    assert hold.current_pool() is None


@pytest.mark.anyio
async def test_when_released__then_the_pool_closes_once(rig: Rig) -> None:
    hold = hold_over(rig)
    await hold.enter(None)

    await hold.release(None)
    await hold.release(None)

    assert rig.pools.made[0].closed == 1
    assert hold.current_pool() is None


@pytest.mark.anyio
async def test_when_never_entered__then_release_does_nothing(
    rig: Rig,
) -> None:
    hold = hold_over(rig)

    await hold.release(None)

    assert rig.pools.made == []
    assert hold.current_pool() is None


@pytest.mark.anyio
async def test_when_an_entry_failed__then_release_does_nothing(
    rig: Rig,
) -> None:
    from taskiq_postgresql.exceptions import DatabaseConnectionError  # noqa: PLC0415

    hold = HandleHold(rig.adapter_class(), "postgresql://u@h:x@h2/d")
    with pytest.raises(DatabaseConnectionError):
        await hold.enter(None)

    await hold.release(None)

    assert rig.pools.made == []


@pytest.mark.anyio
async def test_a_second_hold_of_one_driver_holds_its_own_handle_and_the_last_closes(
    rig: Rig,
) -> None:
    adapter = rig.adapter_class()
    store, listener = HandleHold(adapter, DSN), HandleHold(adapter, DSN)

    await store.enter(None)
    await listener.enter(None)
    await store.release(None)

    assert holders(adapter) == 1
    assert rig.pools.made[0].closed == 0
    await listener.release(None)
    assert rig.pools.made[0].closed == 1


def _slow_listen_hold(delay: float) -> tuple[ListenHold, FakePort]:
    """A hold whose listener and handle each take ``delay`` seconds to let go."""
    port = FakePort()
    real_release = port.handle.release

    async def slow_release(*, timeout: Any) -> None:
        await asyncio.sleep(delay)
        await real_release(timeout=timeout)

    port.handle.release = slow_release  # type: ignore[method-assign]
    return ListenHold(port, DSN), port


@pytest.mark.anyio
async def test_the_listener_and_the_last_handle_close_at_once() -> None:
    delay = 0.3
    hold, port = _slow_listen_hold(delay)
    await hold.start(as_identifier("channel", what="channel name"), None)
    listener = hold.listener
    assert listener is not None
    real_stop = listener.stop

    async def slow_stop(*, timeout: Any) -> None:
        await asyncio.sleep(delay)
        await real_stop(timeout=timeout)

    listener.stop = slow_stop  # type: ignore[method-assign]
    loop = asyncio.get_running_loop()

    started = loop.time()
    await hold.stop(1.0)
    took = loop.time() - started

    # One after the other they would take twice the delay.
    assert took < delay * 1.5
    assert port.handle.holders == 0
    assert port.events.index("listen.on_shutdown") < port.events.index("pool.closed")


@pytest.mark.anyio
async def test_when_the_listener_fails_to_stop__then_the_handle_goes_back() -> None:
    hold, port = _slow_listen_hold(0.0)
    await hold.start(as_identifier("channel", what="channel name"), None)
    listener = hold.listener
    assert listener is not None

    async def failing_stop(*, timeout: Any) -> None:
        raise RuntimeError("could not close")

    listener.stop = failing_stop  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="could not close"):
        await hold.stop(None)

    assert port.handle.holders == 0
    assert hold.listener is None


def _channel() -> Any:
    return as_identifier("channel", what="channel name")


@pytest.mark.anyio
async def test_when_the_stop_is_cancelled__then_the_release_still_finishes() -> None:
    delay = 0.2
    hold, port = _slow_listen_hold(delay)
    await hold.start(_channel(), None)
    listener = hold.listener
    assert listener is not None
    real_stop = listener.stop

    async def slow_stop(*, timeout: Any) -> None:
        await asyncio.sleep(delay)
        await real_stop(timeout=timeout)

    listener.stop = slow_stop  # type: ignore[method-assign]
    before = asyncio.all_tasks()

    stopping = asyncio.ensure_future(hold.stop(1.0))
    # Both children are in flight: neither has finished its sleep.
    await asyncio.sleep(delay / 4)
    assert port.handle.holders == 1
    stopping.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stopping

    # The pool closes though the caller gave up: an abandoned release would
    # leave it open until the process ends.
    assert port.handle.holders == 0
    assert "pool.closed" in port.events
    assert hold.listener is None
    assert asyncio.all_tasks() - before == set()


@pytest.mark.anyio
async def test_when_the_stop_is_cancelled_twice__then_the_release_still_finishes() -> (
    None
):
    delay = 0.2
    hold, port = _slow_listen_hold(delay)
    await hold.start(_channel(), None)
    before = asyncio.all_tasks()

    stopping = asyncio.ensure_future(hold.stop(1.0))
    await asyncio.sleep(delay / 4)
    stopping.cancel()
    await asyncio.sleep(delay / 8)
    stopping.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stopping

    assert port.handle.holders == 0
    assert "pool.closed" in port.events
    assert asyncio.all_tasks() - before == set()


@pytest.mark.anyio
async def test_when_the_listener_and_the_release_both_fail__then_both_errors_are_kept() -> (  # noqa: E501
    None
):
    hold, port = _slow_listen_hold(0.0)
    await hold.start(_channel(), None)
    listener = hold.listener
    assert listener is not None
    release_error = OSError("could not release")

    async def failing_stop(*, timeout: Any) -> None:
        raise RuntimeError("could not close")

    finished: list[str] = []

    async def failing_release(*, timeout: Any) -> None:
        # A real release closes the pool, which takes a while, and then fails.
        await asyncio.sleep(0.05)
        finished.append("release")
        raise release_error

    listener.stop = failing_stop  # type: ignore[method-assign]
    port.handle.release = failing_release  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="could not close") as raised:
        await hold.stop(None)

    # The listener's error is the one raised; the release's error rides on it.
    assert raised.value.__cause__ is release_error
    assert hold.listener is None
    # The release ran to the end before the error was raised.
    assert finished == ["release"]


class _SqlstateError(Exception):
    """An error that carries a SQLSTATE, as the drivers' own errors do."""

    def __init__(self, text: str, sqlstate: str) -> None:
        super().__init__(text)
        self.sqlstate = sqlstate


def _error_with_cause() -> RuntimeError:
    try:
        try:
            raise ValueError("inner")
        except ValueError as inner:
            raise RuntimeError("could not close") from inner
    except RuntimeError as error:
        return error


def _error_with_context() -> RuntimeError:
    try:
        try:
            raise ValueError("inner")
        except ValueError:
            raise RuntimeError("could not close")  # noqa: B904
    except RuntimeError as error:
        return error


@pytest.mark.anyio
@pytest.mark.parametrize("make", [_error_with_cause, _error_with_context])
async def test_when_only_the_listener_fails__then_its_own_chain_is_kept(
    make: Any,
) -> None:
    hold, port = _slow_listen_hold(0.0)
    await hold.start(_channel(), None)
    listener = hold.listener
    assert listener is not None
    failure = make()
    cause, context = failure.__cause__, failure.__context__
    suppressed = failure.__suppress_context__

    async def failing_stop(*, timeout: Any) -> None:
        raise failure

    listener.stop = failing_stop  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="could not close") as raised:
        await hold.stop(None)

    assert raised.value is failure
    assert raised.value.__cause__ is cause
    assert raised.value.__context__ is context
    assert raised.value.__suppress_context__ is suppressed
    assert port.handle.holders == 0


@pytest.mark.anyio
async def test_when_both_fail_and_the_listener_error_has_a_cause__then_it_is_kept_and_the_release_is_logged(  # noqa: E501
    caplog: pytest.LogCaptureFixture,
) -> None:
    hold, port = _slow_listen_hold(0.0)
    await hold.start(_channel(), None)
    listener = hold.listener
    assert listener is not None
    failure = _error_with_cause()
    cause = failure.__cause__
    secret = word()
    state = "57P01"
    finished: list[str] = []

    async def failing_stop(*, timeout: Any) -> None:
        raise failure

    async def failing_release(*, timeout: Any) -> None:
        await asyncio.sleep(0.05)
        finished.append("release")
        raise _SqlstateError(f"cannot close postgresql://u:{secret}@h/d", state)

    listener.stop = failing_stop  # type: ignore[method-assign]
    port.handle.release = failing_release  # type: ignore[method-assign]

    with (
        caplog.at_level(logging.WARNING, logger="taskiq_postgresql.core.port.hold"),
        pytest.raises(RuntimeError, match="could not close") as raised,
    ):
        await hold.stop(None)

    assert raised.value is failure
    assert raised.value.__cause__ is cause
    assert finished == ["release"]
    records = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(records) == 1
    text = records[0].getMessage()
    # The type and the SQLSTATE say what failed; the text and the traceback
    # may carry the connection string, so neither is logged.
    assert "_SqlstateError" in text
    assert state in text
    assert secret not in text
    assert records[0].exc_info is None
    assert secret not in caplog.text


@pytest.mark.anyio
async def test_when_the_listener_stop_cancels_itself__then_the_release_finishes_and_it_propagates() -> (  # noqa: E501
    None
):
    hold, port = _slow_listen_hold(0.05)
    await hold.start(_channel(), None)
    listener = hold.listener
    assert listener is not None
    before = asyncio.all_tasks()

    async def cancelling_stop(*, timeout: Any) -> None:
        raise asyncio.CancelledError

    listener.stop = cancelling_stop  # type: ignore[method-assign]

    with pytest.raises(asyncio.CancelledError):
        await hold.stop(None)

    assert port.handle.holders == 0
    assert "pool.closed" in port.events
    assert asyncio.all_tasks() - before == set()


@pytest.mark.anyio
@pytest.mark.parametrize("make", [RuntimeError, _error_with_cause])
async def test_when_the_release_cancels_itself_and_the_listener_fails__then_the_cancellation_wins(  # noqa: E501
    make: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    hold, port = _slow_listen_hold(0.0)
    await hold.start(_channel(), None)
    listener = hold.listener
    assert listener is not None
    failure = make("could not close") if make is RuntimeError else make()
    finished: list[str] = []

    async def failing_stop(*, timeout: Any) -> None:
        raise failure

    async def cancelling_release(*, timeout: Any) -> None:
        await asyncio.sleep(0.05)
        finished.append("release")
        raise asyncio.CancelledError

    listener.stop = failing_stop  # type: ignore[method-assign]
    port.handle.release = cancelling_release  # type: ignore[method-assign]
    before = asyncio.all_tasks()

    with (
        caplog.at_level(logging.WARNING, logger="taskiq_postgresql.core.port.hold"),
        pytest.raises(asyncio.CancelledError) as raised,
    ):
        await hold.stop(None)

    # Both children finished first, and the listener's error is not the one
    # raised, nor does it carry the cancellation as its cause.
    assert finished == ["release"]
    assert failure.__cause__ is not raised.value
    assert [r for r in caplog.records if r.levelno == logging.WARNING] == []
    assert asyncio.all_tasks() - before == set()


async def _stuck_hold() -> tuple[ListenHold, FakePort, asyncio.Event, list[str]]:
    """A started hold whose release ignores its timeout until the event is set."""
    hold, port = _slow_listen_hold(0.0)
    await hold.start(_channel(), None)
    freed = asyncio.Event()
    finished: list[str] = []

    async def stuck_release(*, timeout: Any) -> None:
        await freed.wait()
        finished.append("release")

    port.handle.release = stuck_release  # type: ignore[method-assign]
    return hold, port, freed, finished


@pytest.mark.anyio
async def test_when_the_release_ignores_its_timeout__then_a_cancelled_stop_ends_within_the_bound(  # noqa: E501
    caplog: pytest.LogCaptureFixture,
) -> None:
    timeout, slack = 0.05, 0.5
    hold, _, freed, finished = await _stuck_hold()
    stopping = asyncio.ensure_future(hold.stop(timeout))
    await asyncio.sleep(timeout / 2)

    with caplog.at_level(logging.WARNING, logger="taskiq_postgresql.core.port.hold"):
        stopping.cancel()
        done, _ = await asyncio.wait({stopping}, timeout=timeout + ABORT_WAIT + slack)

    try:
        # The wait for the release gave up, and the caller's cancel is what it
        # raised.
        assert done == {stopping}
        assert stopping.cancelled()
        # The release is still running, and something holds it.
        assert finished == []
        assert len(hold_module._abandoned) == 1
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warnings) == 1
        assert "CancelledError" in warnings[0].getMessage()
        assert warnings[0].exc_info is None
    finally:
        freed.set()
        stopping.cancel()
        await asyncio.sleep(0.05)

    # Once it ends, nothing holds it any more.
    assert finished == ["release"]
    assert hold_module._abandoned == set()


@pytest.mark.anyio
async def test_when_there_is_no_timeout__then_a_cancelled_stop_still_waits_for_the_release() -> (  # noqa: E501
    None
):
    hold, _, freed, finished = await _stuck_hold()
    stopping = asyncio.ensure_future(hold.stop(None))
    await asyncio.sleep(0.05)
    stopping.cancel()

    done, _ = await asyncio.wait({stopping}, timeout=0.3)

    try:
        assert done == set()
        assert finished == []
    finally:
        freed.set()
    with pytest.raises(asyncio.CancelledError):
        await stopping
    assert finished == ["release"]
