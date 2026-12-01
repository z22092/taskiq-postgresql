"""``fetch_first``: one statement on the port, with its binds, rows and deadline."""

from __future__ import annotations

import asyncio
import json
import logging
import time

import pytest

from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from taskiq_postgresql.core.sql import ParamType, Statement
from taskiq_postgresql.core.sql.identifier import excerpt
from taskiq_postgresql.core.stores.port_calls import fetch_first
from tests.unit.fake_port import LEASE_TIMEOUT, FakeFacade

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


def warnings_of(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
        and record.name.startswith("taskiq_postgresql")
    ]


async def test_when_rows_come_back__then_the_first_is_returned_decoded() -> None:
    facade = FakeFacade()
    facade.connection_.rows = [
        {"message": memoryview(b"ab"), "labels": '{"a": 1}'},
        {"message": b"zz", "labels": "{}"},
    ]

    row = await fetch_first(facade, BY_ID, [7])

    assert row == {"message": b"ab", "labels": {"a": 1}}
    assert type(row["message"]) is bytes  # type: ignore[index]
    assert facade.connection_.calls == [(BY_ID.text, (7,))]


async def test_when_no_row_comes_back__then_none_is_returned() -> None:
    facade = FakeFacade()

    assert await fetch_first(facade, BY_ID, [7]) is None
    assert facade.connection_.kinds == ["fetch"]


async def test_values_are_encoded_by_the_type_of_their_bind() -> None:
    facade = FakeFacade()

    await fetch_first(facade, STORE, [{"a": 1}])

    ((text, (bound,)),) = facade.connection_.calls
    assert text == STORE.text
    # JSON text for the driver, not the dict the caller gave.
    assert isinstance(bound, str)
    assert json.loads(bound) == {"a": 1}


async def test_when_values_and_binds_differ__then_it_raises_a_value_error() -> None:
    facade = FakeFacade()

    with pytest.raises(ValueError, match="1 bind parameters but 2 values"):
        await fetch_first(facade, BY_ID, [7, 8])

    # The values are encoded inside the lend, so the lend was entered and
    # nothing was sent.
    assert facade.handle.timeouts == [LEASE_TIMEOUT]
    assert facade.connection_.calls == []


async def test_a_call_lends_with_the_lease_timeout_and_not_the_query_timeout() -> None:
    facade = FakeFacade(query_timeout=1.5, lease_timeout=9.5)

    await fetch_first(facade, BY_ID, [7])

    assert facade.handle.timeouts == [9.5]
    assert facade.handle_calls == 1


async def test_when_the_answer_never_comes__then_it_is_aborted_and_times_out() -> None:
    facade = FakeFacade(query_timeout=0.2)
    facade.connection_.hang = True
    started = time.monotonic()

    with pytest.raises(asyncio.TimeoutError):
        await fetch_first(facade, BY_ID, [7])

    assert time.monotonic() - started < 0.2 + ABORT_WAIT + SLACK
    assert facade.connection_.aborts == 1


async def test_when_the_port_cannot_abort__then_a_slow_answer_completes() -> None:
    facade = FakeFacade(query_timeout=0.1, abort=False)
    facade.connection_.delay = 0.3
    facade.connection_.rows = [{"message": b"late", "labels": "{}"}]

    row = await fetch_first(facade, BY_ID, [7])

    assert row == {"message": b"late", "labels": {}}
    assert facade.connection_.aborts == 0


async def test_when_there_is_no_query_timeout__then_nothing_is_aborted() -> None:
    facade = FakeFacade(query_timeout=None)
    facade.connection_.delay = 0.2
    facade.connection_.rows = [{"message": b"late", "labels": "{}"}]

    assert await fetch_first(facade, BY_ID, [7]) is not None
    assert facade.connection_.aborts == 0


async def test_when_giving_back_fails_after_a_row__then_the_row_is_delivered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    facade = FakeFacade()
    facade.connection_.rows = [{"message": b"ab", "labels": "{}"}]
    failure = RuntimeError("release failed")
    facade.handle.exit_error = failure

    with caplog.at_level(logging.WARNING):
        row = await fetch_first(facade, BY_ID, [7])

    assert row == {"message": b"ab", "labels": {}}
    assert warnings_of(caplog) == [f"{RELEASE_WARNING}{excerpt(repr(failure))})"]


async def test_when_giving_back_fails_after_no_row__then_none_is_delivered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    facade = FakeFacade()
    facade.handle.exit_error = RuntimeError("release failed")

    with caplog.at_level(logging.WARNING):
        assert await fetch_first(facade, BY_ID, [7]) is None

    assert len(warnings_of(caplog)) == 1


async def test_when_the_query_fails__then_the_error_propagates_without_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    facade = FakeFacade()
    facade.connection_.error = KeyError("query failed")

    with (
        caplog.at_level(logging.WARNING),
        pytest.raises(KeyError, match="query failed"),
    ):
        await fetch_first(facade, BY_ID, [7])

    assert warnings_of(caplog) == []


async def test_when_no_connection_is_lent__then_the_error_propagates_as_it_is() -> None:
    facade = FakeFacade()
    failure = ConnectionError("no connection")
    facade.handle.enter_error = failure

    with pytest.raises(ConnectionError) as raised:
        await fetch_first(facade, BY_ID, [7])

    assert raised.value is failure
    assert facade.connection_.calls == []
