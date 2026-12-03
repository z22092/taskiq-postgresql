"""``fetch_first``: one statement on the port, with its binds, rows and deadline."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Optional

import pytest

from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from taskiq_postgresql.core.sql import ParamType, Statement
from taskiq_postgresql.core.sql.identifier import excerpt
from taskiq_postgresql.core.stores.port_calls import PortLink, fetch_first
from tests.unit.fake_port import FAKE_DSN, QUERY_TIMEOUT, FakePort

pytestmark = pytest.mark.anyio

SLACK = 0.5
RELEASE_WARNING = "Releasing a connection to the pool failed after its query ("

BY_ID = Statement(
    "SELECT message, labels FROM jobs WHERE id = $1",
    (ParamType.INT8,),
    (("message", ParamType.BYTEA), ("labels", ParamType.JSONB)),
)
STORE = Statement(
    "SELECT $1::jsonb AS labels",
    (ParamType.JSONB,),
    (("labels", ParamType.JSONB),),
)


def linked(
    *,
    query_timeout: Optional[float] = QUERY_TIMEOUT,
    follows: bool = True,
    abort: bool = True,
) -> tuple[FakePort, PortLink]:
    """
    Build a link over a fake port of the port's traits.

    The wait of a lend is ``query_timeout`` for a driver whose pool takes its
    wait from it (``follows``), and ``None``, the pool's own, for any other.
    """
    port = FakePort(abort=abort)
    port.lease_follows_query_timeout = follows
    link = PortLink(lambda: port, FAKE_DSN)
    link.query_timeout = query_timeout
    return port, link


def warnings_of(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
        and record.name.startswith("taskiq_postgresql")
    ]


async def test_when_rows_come_back__then_the_first_is_returned_decoded() -> None:
    port, link = linked()
    port.connection_.rows = [
        {"message": memoryview(b"ab"), "labels": '{"a": 1}'},
        {"message": b"zz", "labels": "{}"},
    ]

    row = await fetch_first(link, BY_ID, [7])

    assert row == {"message": b"ab", "labels": {"a": 1}}
    assert type(row["message"]) is bytes  # type: ignore[index]
    assert port.connection_.calls == [(BY_ID.text, (7,))]


async def test_when_no_row_comes_back__then_none_is_returned() -> None:
    port, link = linked()

    assert await fetch_first(link, BY_ID, [7]) is None
    assert port.connection_.kinds == ["fetch"]


async def test_values_are_encoded_by_the_type_of_their_bind() -> None:
    port, link = linked()

    await fetch_first(link, STORE, [{"a": 1}])

    ((text, (bound,)),) = port.connection_.calls
    assert text == STORE.text
    # JSON text for the driver, not the dict the caller gave.
    assert isinstance(bound, str)
    assert json.loads(bound) == {"a": 1}


async def test_when_values_and_binds_differ__then_it_raises_a_value_error() -> None:
    port, link = linked()

    with pytest.raises(ValueError, match="1 bind parameters but 2 values"):
        await fetch_first(link, BY_ID, [7, 8])

    # The values are encoded inside the lend, so the lend was entered and
    # nothing was sent.
    assert port.handle.timeouts == [QUERY_TIMEOUT]
    assert port.connection_.calls == []


async def test_when_the_pool_follows_the_query_timeout__then_the_lend_has_it() -> None:
    port, link = linked(query_timeout=1.5, follows=True)

    await fetch_first(link, BY_ID, [7])

    assert port.handle.timeouts == [1.5]
    assert port.handle.opened == 1


async def test_when_the_pool_has_its_own_wait__then_the_lend_has_no_timeout() -> None:
    port, link = linked(query_timeout=1.5, follows=False)

    await fetch_first(link, BY_ID, [7])

    # None is the pool's own wait; the query timeout bounds the query only.
    assert port.handle.timeouts == [None]
    assert port.handle.opened == 1


async def test_when_the_answer_never_comes__then_it_is_aborted_and_times_out() -> None:
    port, link = linked(query_timeout=0.2)
    port.connection_.hang = True
    started = time.monotonic()

    with pytest.raises(asyncio.TimeoutError):
        await fetch_first(link, BY_ID, [7])

    assert time.monotonic() - started < 0.2 + ABORT_WAIT + SLACK
    assert port.connection_.aborts == 1


async def test_when_the_port_cannot_abort__then_a_slow_answer_completes() -> None:
    port, link = linked(query_timeout=0.1, abort=False)
    port.connection_.delay = 0.3
    port.connection_.rows = [{"message": b"late", "labels": "{}"}]

    row = await fetch_first(link, BY_ID, [7])

    assert row == {"message": b"late", "labels": {}}
    assert port.connection_.aborts == 0


async def test_when_there_is_no_query_timeout__then_nothing_is_aborted() -> None:
    port, link = linked(query_timeout=None)
    port.connection_.delay = 0.2
    port.connection_.rows = [{"message": b"late", "labels": "{}"}]

    assert await fetch_first(link, BY_ID, [7]) is not None
    assert port.connection_.aborts == 0


async def test_when_giving_back_fails_after_a_row__then_the_row_is_delivered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    port, link = linked()
    port.connection_.rows = [{"message": b"ab", "labels": "{}"}]
    failure = RuntimeError("release failed")
    port.handle.exit_error = failure

    with caplog.at_level(logging.WARNING):
        row = await fetch_first(link, BY_ID, [7])

    assert row == {"message": b"ab", "labels": {}}
    assert warnings_of(caplog) == [f"{RELEASE_WARNING}{excerpt(repr(failure))})"]


async def test_when_giving_back_fails_after_no_row__then_none_is_delivered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    port, link = linked()
    port.handle.exit_error = RuntimeError("release failed")

    with caplog.at_level(logging.WARNING):
        assert await fetch_first(link, BY_ID, [7]) is None

    assert len(warnings_of(caplog)) == 1


async def test_when_the_query_fails__then_the_error_propagates_without_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    port, link = linked()
    port.connection_.error = KeyError("query failed")

    with (
        caplog.at_level(logging.WARNING),
        pytest.raises(KeyError, match="query failed"),
    ):
        await fetch_first(link, BY_ID, [7])

    assert warnings_of(caplog) == []


async def test_when_no_connection_is_lent__then_the_error_propagates_as_it_is() -> None:
    port, link = linked()
    failure = ConnectionError("no connection")
    port.handle.enter_error = failure

    with pytest.raises(ConnectionError) as raised:
        await fetch_first(link, BY_ID, [7])

    assert raised.value is failure
    assert port.connection_.calls == []


def _swapped_link(first: FakePort) -> tuple[PortLink, list[FakePort]]:
    """Build a link over ``first``; a test swaps its driver by setting ``held[0]``."""
    held = [first]
    link = PortLink(lambda: held[0], FAKE_DSN)
    link.query_timeout = QUERY_TIMEOUT
    return link, held


async def test_when_the_driver_is_swapped__then_release_gives_back_every_handle() -> (
    None
):
    first, second = FakePort(), FakePort()
    link, held = _swapped_link(first)
    await link.port_handle()
    held[0] = second
    await link.port_handle()
    assert (first.handle.holders, second.handle.holders) == (1, 1)

    await link.release()

    # The replaced driver's pool is closed too, with the wait the current one gets.
    assert (first.handle.holders, second.handle.holders) == (0, 0)
    assert first.handle.releases == [QUERY_TIMEOUT]
    assert second.handle.releases == [QUERY_TIMEOUT]
    assert first.events[-1] == second.events[-1] == "pool.closed"


async def test_when_released_twice__then_a_replaced_handle_is_given_back_once() -> None:
    first, second = FakePort(), FakePort()
    link, held = _swapped_link(first)
    await link.port_handle()
    held[0] = second
    await link.port_handle()

    await link.release()
    await link.release()

    assert first.handle.releases == [QUERY_TIMEOUT]
    assert first.handle.holders == 0


async def test_when_the_driver_is_swapped_twice__then_the_handles_go_back_in_turn() -> (
    None
):
    ports = [FakePort(), FakePort(), FakePort()]
    link, held = _swapped_link(ports[0])
    order: list[int] = []
    for number, port in enumerate(ports):
        real_release = port.handle.release

        async def release(
            *,
            timeout: Optional[float],
            number: int = number,
            real_release: Any = real_release,
        ) -> None:
            order.append(number)
            await real_release(timeout=timeout)

        port.handle.release = release  # type: ignore[method-assign]
    for port in ports:
        held[0] = port
        await link.port_handle()

    await link.release()

    assert order == [0, 1, 2]
    assert [port.handle.holders for port in ports] == [0, 0, 0]


async def test_when_a_replaced_handle_fails_to_go_back__then_the_others_still_do() -> (
    None
):
    first, second = FakePort(), FakePort()
    link, held = _swapped_link(first)
    await link.port_handle()
    held[0] = second
    await link.port_handle()
    failure = RuntimeError("could not close")

    async def failing_release(*, timeout: Optional[float]) -> None:
        raise failure

    first.handle.release = failing_release  # type: ignore[method-assign]

    with pytest.raises(RuntimeError) as raised:
        await link.release()

    assert raised.value is failure
    assert second.handle.holders == 0
