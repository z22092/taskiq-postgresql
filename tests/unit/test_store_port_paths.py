"""
Every operation of the three stores, on the port.

A store sends each operation through the port of its driver. The stand-in of
``fake_port`` records what reaches its connection, in order: the text, the
binds and whether the port was asked to ``fetch`` or to ``execute``, with the
lend and the encoding of the values in the log of the events.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import logging
import time
import uuid
import warnings
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

import pytest
from taskiq import BrokerMessage

from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from taskiq_postgresql.core.port.errors import connection_error
from taskiq_postgresql.core.sql.catalog import (
    CLEANUP_LOCK_NAMESPACE,
    ClaimDueQuery,
    DeleteByDateQuery,
    DeleteQuery,
    ExistsQuery,
    InsertOrUpdateQuery,
    InsertQuery,
    SelectQuery,
    notify_statement,
)
from taskiq_postgresql.core.sql.identifier import Identifier
from taskiq_postgresql.core.stores import schedules
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.drivers._params import encode_value
from taskiq_postgresql.exceptions import DatabaseConnectionError, ResultIsMissingError
from tests.helpers import word
from tests.unit.fake_port import QUERY_TIMEOUT as FAKE_QUERY_TIMEOUT
from tests.unit.fake_port import (
    FakePort,
    port_store,
)
from tests.unit.test_unreadable_dsn import assert_nothing_leaked

pytestmark = pytest.mark.anyio

TASK = str(uuid.uuid4())
MESSAGE = BrokerMessage(
    task_id=TASK,
    task_name="tests:work",
    message=b"payload",
    labels={"a": "b"},
)
SPAN = (
    datetime(2024, 1, 1, tzinfo=timezone.utc),
    datetime(2024, 2, 1, tzinfo=timezone.utc),
)
SCHEDULE = '{"cron": "* * * * *"}'
SLACK = 0.5
# Short, so a hung claim ends fast; not the fake's own query timeout.
QUERY_TIMEOUT = 0.2
RELEASE_WARNING = "Releasing a connection to the pool failed after its query ("

Row = dict[str, Any]


def folded(channel: str) -> Identifier:
    """The channel as the broker holds it: checked, with its fold."""
    with warnings.catch_warnings():
        # A mixed-case channel warns; the fold is what a call carries.
        warnings.simplefilter("ignore")
        return Identifier.parse(channel, what="channel name")


@dataclass(frozen=True)
class Case:
    """One operation of a store, with what it must send and give back."""

    name: str
    kind: str
    call: Callable[[Any], Awaitable[Any]]
    # What the retired driver interface called this operation; not asserted.
    today: str
    # Whether the port is asked to ``fetch`` or to ``execute`` it.
    sent: str
    # The text and the binds the catalog builds for the call, from the table's
    # declaration, the store and the columns of the component.
    text: Callable[[TableDeclaration, Any, Any], str]
    binds: Callable[[TableDeclaration, Any, Any], tuple[Any, ...]]
    rows: tuple[Row, ...] = ()
    returns: Any = None
    # A select-shaped operation encodes its values before it lends.
    encode_first: bool = False


def _insert_columns(table: Any) -> list[Any]:
    return [
        table.task_id,
        table.task_name,
        table.message,
        table.labels,
        table.channel,
        table.not_before,
    ]


def _upsert_text(declaration: TableDeclaration, table: Any, column: Any) -> str:
    return InsertOrUpdateQuery(declaration.table).make_query(
        [table.primary_key, column],
        None,
        [table.primary_key],
        on_conflict_update_columns=[column, table.updated_at],
    )


def _encoded(columns: Sequence[Any], values: Sequence[Any]) -> tuple[Any, ...]:
    """What the drivers' codec makes of each value, by the bind type of its column."""
    return tuple(
        encode_value(value, column.bind_type)
        for column, value in zip(columns, values, strict=True)
    )


def _keyed(table: Any, value: object) -> tuple[Any, ...]:
    return _encoded([table.primary_key], [value])


CASES = [
    Case(
        name="message insert",
        kind="broker",
        call=lambda s: s.insert(MESSAGE, "MixedChannel", 2.5),
        today="insert",
        sent="fetch",
        text=lambda d, s, t: InsertQuery(d.table).make_query(
            _insert_columns(t),
            [t.primary_key],
        ),
        binds=lambda d, s, t: _encoded(
            _insert_columns(t),
            [TASK, "tests:work", b"payload", {"a": "b"}, "MixedChannel", 2.5],
        ),
        rows=({"id": 7},),
        returns=7,
    ),
    Case(
        name="message notify",
        kind="broker",
        call=lambda s: s.notify(folded("MixedChannel"), 7),
        today="execute",
        sent="execute",
        text=lambda d, s, t: notify_statement().text,
        binds=lambda d, s, t: ("mixedchannel", "7"),
    ),
    Case(
        name="message claim due",
        kind="broker",
        call=lambda s: s.claim_due("chan"),
        today="fetch_row",
        sent="fetch",
        text=lambda d, s, t: s.claim_due_statement.text,
        binds=lambda d, s, t: ("chan",),
        rows=({"message": memoryview(b"claimed")},),
        returns={"message": b"claimed"},
    ),
    Case(
        name="message claim by id",
        kind="broker",
        call=lambda s: s.claim_by_id("chan", 5),
        today="fetch_row",
        sent="fetch",
        text=lambda d, s, t: s.claim_by_id_statement.text,
        binds=lambda d, s, t: ("chan", 5),
        rows=({"message": memoryview(b"claimed")},),
        returns={"message": b"claimed"},
    ),
    Case(
        name="result set",
        kind="result_backend",
        call=lambda s: s.set(TASK, b"data"),
        today="insert_or_update",
        sent="execute",
        text=lambda d, s, t: _upsert_text(d, t, t.result),
        binds=lambda d, s, t: _encoded([t.primary_key, t.result], [TASK, b"data"]),
    ),
    Case(
        name="result exists",
        kind="result_backend",
        call=lambda s: s.exists(TASK),
        today="exists",
        sent="fetch",
        text=lambda d, s, t: ExistsQuery(d.table).make_query(d.primary_key, [t.result]),
        binds=lambda d, s, t: _keyed(t, TASK),
        rows=({"?column?": 1},),
        returns=True,
    ),
    Case(
        name="result exists no row",
        kind="result_backend",
        call=lambda s: s.exists(TASK),
        today="exists",
        sent="fetch",
        text=lambda d, s, t: ExistsQuery(d.table).make_query(d.primary_key, [t.result]),
        binds=lambda d, s, t: _keyed(t, TASK),
        returns=False,
    ),
    Case(
        name="result get",
        kind="result_backend",
        call=lambda s: s.get(TASK),
        today="select",
        sent="fetch",
        text=lambda d, s, t: SelectQuery(d.table).make_query(
            [t.result],
            [t.primary_key],
            [t.result],
        ),
        binds=lambda d, s, t: _keyed(t, TASK),
        rows=({"result": memoryview(b"stored")},),
        returns=b"stored",
        encode_first=True,
    ),
    Case(
        name="result set progress",
        kind="result_backend",
        call=lambda s: s.set_progress(TASK, b"half"),
        today="insert_or_update",
        sent="execute",
        text=lambda d, s, t: _upsert_text(d, t, t.progress),
        binds=lambda d, s, t: _encoded([t.primary_key, t.progress], [TASK, b"half"]),
    ),
    Case(
        name="result get progress",
        kind="result_backend",
        call=lambda s: s.get_progress(TASK),
        today="select",
        sent="fetch",
        text=lambda d, s, t: SelectQuery(d.table).make_query(
            [t.progress], [t.primary_key]
        ),
        binds=lambda d, s, t: _keyed(t, TASK),
        rows=({"progress": memoryview(b"half")},),
        returns=b"half",
        encode_first=True,
    ),
    Case(
        name="result get progress none",
        kind="result_backend",
        call=lambda s: s.get_progress(TASK),
        today="select",
        sent="fetch",
        text=lambda d, s, t: SelectQuery(d.table).make_query(
            [t.progress], [t.primary_key]
        ),
        binds=lambda d, s, t: _keyed(t, TASK),
        rows=({"progress": None},),
        encode_first=True,
    ),
    Case(
        name="result delete",
        kind="result_backend",
        call=lambda s: s.delete(TASK),
        today="delete",
        sent="execute",
        text=lambda d, s, t: DeleteQuery(d.table).make_query(t.primary_key),
        binds=lambda d, s, t: _keyed(t, TASK),
    ),
    Case(
        name="result delete by date",
        kind="result_backend",
        call=lambda s: s.delete_by_date(*SPAN),
        today="delete_by_date",
        sent="execute",
        text=lambda d, s, t: DeleteByDateQuery(d.table).make_query(d.created_at),
        binds=lambda d, s, t: _encoded([d.created_at, d.created_at], SPAN),
    ),
    Case(
        name="result cleanup",
        kind="result_backend",
        call=lambda s: s.cleanup(90, 5),
        today="fetch_row",
        sent="fetch",
        text=lambda d, s, t: s.cleanup_statement.text,
        binds=lambda d, s, t: (CLEANUP_LOCK_NAMESPACE, "jobs", 90.0, 5),
        rows=({"taken": True, "deleted": 2},),
        returns=2,
    ),
    Case(
        name="schedule rows",
        kind="scheduler_source",
        call=lambda s: s.rows(),
        today="select",
        sent="fetch",
        text=lambda d, s, t: SelectQuery(d.table).make_query(
            [t.primary_key, t.schedule]
        ),
        binds=lambda d, s, t: (),
        rows=({"id": TASK, "schedule": SCHEDULE, "task_name": "tests:t"},),
        returns=[{"id": TASK, "schedule": SCHEDULE}],
        encode_first=True,
    ),
    Case(
        name="schedule add",
        kind="scheduler_source",
        call=lambda s: s.add(TASK, "tests:t", SCHEDULE),
        today="insert",
        sent="execute",
        text=lambda d, s, t: InsertQuery(d.table).make_query(
            [t.primary_key, t.task_name, t.schedule],
        ),
        binds=lambda d, s, t: _encoded(
            [t.primary_key, t.task_name, t.schedule],
            [TASK, "tests:t", SCHEDULE],
        ),
    ),
    Case(
        name="schedule delete",
        kind="scheduler_source",
        call=lambda s: s.delete(TASK),
        today="delete",
        sent="execute",
        text=lambda d, s, t: DeleteQuery(d.table).make_query(t.primary_key),
        binds=lambda d, s, t: _keyed(t, TASK),
    ),
]
WITH_BINDS = [case for case in CASES if case.name != "schedule rows"]


def by_name(cases: list[Case]) -> Any:
    return pytest.mark.parametrize("case", cases, ids=[case.name for case in cases])


def built(
    kind: str = "result_backend",
    table_name: str = "jobs",
    *,
    abort: bool = True,
    query_timeout: Optional[float] = FAKE_QUERY_TIMEOUT,
    encodes_before_lend: bool = True,
) -> tuple[FakePort, Any]:
    """
    Build the store of ``kind`` over a fake driver of the port.

    The driver's pool takes the wait of a lend from ``query_timeout``, as
    asyncpg's does, and it encodes a select's values before the lend unless
    told not to, as psqlpy's does.
    """
    port = FakePort(abort=abort)
    port.lease_follows_query_timeout = True
    port.encodes_before_lend = encodes_before_lend
    store = port_store(
        [port],
        kind,
        table_name,
        query_timeout=query_timeout,
    )
    return port, store


# Every operation goes through the port.


@by_name(CASES)
async def test_the_operation_runs_on_the_port(case: Case) -> None:
    port, store = built(case.kind)
    port.connection_.rows = [dict(row) for row in case.rows]

    returned = await case.call(store)

    table = store._table
    declaration = store.schema.declaration
    assert returned == case.returns
    assert type(returned) is type(case.returns)
    assert port.handle.opened == 1
    assert port.connection_.kinds == [case.sent]
    assert port.connection_.calls == [
        (case.text(declaration, store, table), case.binds(declaration, store, table)),
    ]
    # Lent with the wait the driver's pool takes from the query timeout.
    assert port.handle.timeouts == [FAKE_QUERY_TIMEOUT]


async def test_a_result_that_is_not_stored__is_reported_with_the_same_text() -> None:
    port, store = built("result_backend")

    with pytest.raises(ResultIsMissingError) as raised:
        await store.get(TASK)

    assert (
        str(raised.value) == f"Cannot find record with task_id = {TASK} in PostgreSQL"
    )
    assert port.connection_.kinds == ["fetch"]


async def test_a_schedule_row__keeps_the_stored_value_the_codec_would_decode() -> None:
    port, store = built("scheduler_source")
    port.connection_.rows = [{"id": TASK, "schedule": SCHEDULE}]

    (row,) = await store.rows()

    # The port's codec turns JSONB text into a dict; the store hands the
    # column back as it got it.
    assert port.decode(SCHEDULE, store._table.schedule.bind_type) != SCHEDULE
    assert row == {"id": TASK, "schedule": SCHEDULE}
    assert type(row["schedule"]) is str


async def test_the_schedule_rows__are_a_select_read_native(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, Any] = {}

    async def select_rows(
        link: Any,
        statement: Any,
        values: Any,
        **options: Any,
    ) -> list[Row]:
        seen.update(options)
        return [{"id": TASK, "schedule": SCHEDULE}]

    # Where the values are encoded is the driver's to declare, so the call
    # carries no flag for it: only the decoding is asked for.
    monkeypatch.setattr(schedules, "select_rows", select_rows)
    _, store = built("scheduler_source")

    await store.rows()

    assert seen == {"decode": False}


# Values are encoded inside the lend, except for the three select-shaped ones.


@by_name(WITH_BINDS)
async def test_values_are_encoded_before_the_lend_only_for_a_select(
    case: Case,
) -> None:
    port, store = built(case.kind)
    port.connection_.rows = [dict(row) for row in case.rows]

    await case.call(store)

    first = port.events[0]
    assert first == ("encode" if case.encode_first else "lend")


@by_name(WITH_BINDS)
async def test_a_value_that_cannot_be_encoded__fails_where_the_driver_fails(
    case: Case,
) -> None:
    port, store = built(case.kind)
    port.encode_error = ValueError("not a value")

    with pytest.raises(ValueError, match="not a value"):
        await case.call(store)

    # Inside the lend the connection is given back as the error leaves, so the
    # lend's own conversion sees it; before the lend nothing was lent.
    expected = ["encode"] if case.encode_first else ["lend", "encode", "release"]
    assert port.events == expected
    assert port.connection_.calls == []


SELECTS = [case for case in WITH_BINDS if case.encode_first]


@by_name(SELECTS)
async def test_a_driver_that_does_not_shape_before_the_lend__encodes_inside_it(
    case: Case,
) -> None:
    # asyncpg and psycopg encode a select's values inside the lend, where
    # psycopg converts the error; the driver says so, and a select follows.
    port, store = built(case.kind, encodes_before_lend=False)
    port.connection_.rows = [dict(row) for row in case.rows]

    await case.call(store)

    assert port.events[:2] == ["lend", "encode"]


@by_name(SELECTS)
async def test_a_driver_that_does_not_shape_before_the_lend__fails_inside_it(
    case: Case,
) -> None:
    port, store = built(case.kind, encodes_before_lend=False)
    port.encode_error = ValueError("not a value")

    with pytest.raises(ValueError, match="not a value"):
        await case.call(store)

    assert port.events == ["lend", "encode", "release"]


# The claims and the cleanup batch are bounded like any other fetch of the store.

CLAIMS = {
    "claim_due": ("broker", lambda s: s.claim_due("chan"), {"message": b"m"}),
    "claim_by_id": ("broker", lambda s: s.claim_by_id("chan", 5), {"message": b"m"}),
    "cleanup": (
        "result_backend",
        lambda s: s.cleanup(60, 5),
        {"taken": True, "deleted": 1},
    ),
}


@pytest.mark.parametrize("operation", CLAIMS)
async def test_a_claim_that_gets_no_answer__is_aborted_and_raises_in_time(
    operation: str,
) -> None:
    kind, call, _ = CLAIMS[operation]
    port, store = built(kind, query_timeout=QUERY_TIMEOUT)
    port.connection_.hang = True

    started = time.monotonic()
    with pytest.raises(asyncio.TimeoutError):
        await call(store)
    elapsed = time.monotonic() - started

    assert QUERY_TIMEOUT <= elapsed < QUERY_TIMEOUT + ABORT_WAIT + SLACK
    assert port.connection_.aborts == 1
    assert port.handle.timeouts == [QUERY_TIMEOUT]


# The broker's two claims run in a transaction that commits only with the row.

MESSAGE_CLAIMS = ("claim_due", "claim_by_id")


@pytest.mark.parametrize("operation", MESSAGE_CLAIMS)
async def test_a_message_claim__commits_its_transaction_once_the_row_is_read(
    operation: str,
) -> None:
    kind, call, row = CLAIMS[operation]
    port, store = built(kind)
    port.connection_.rows = [dict(row)]

    returned = await call(store)

    assert returned == row
    assert port.connection_.transactions == 1
    assert port.connection_.endings == ["commit"]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.parametrize("operation", MESSAGE_CLAIMS)
async def test_a_message_claim_given_up__rolls_its_transaction_back(
    operation: str,
) -> None:
    kind, call, _ = CLAIMS[operation]
    port, store = built(kind, query_timeout=QUERY_TIMEOUT)
    port.connection_.hang = True

    with pytest.raises(asyncio.TimeoutError):
        await call(store)

    # Never committed: the aborted connection lets the server roll it back.
    assert port.connection_.aborts == 1
    assert port.connection_.endings == ["rollback"]


@pytest.mark.parametrize("operation", MESSAGE_CLAIMS)
async def test_a_message_claim_that_fails__rolls_its_transaction_back(
    operation: str,
) -> None:
    kind, call, _ = CLAIMS[operation]
    port, store = built(kind)
    port.connection_.error = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await call(store)

    assert port.connection_.endings == ["rollback"]


@pytest.mark.parametrize("operation", MESSAGE_CLAIMS)
async def test_a_message_claim_whose_commit_hangs__is_aborted_and_delivers_nothing(
    operation: str,
) -> None:
    kind, call, row = CLAIMS[operation]
    port, store = built(kind, query_timeout=QUERY_TIMEOUT)
    port.connection_.rows = [dict(row)]
    port.connection_.commit_hang = True

    started = time.monotonic()
    # The row was read, but a COMMIT with no answer may not have committed.
    with pytest.raises(asyncio.TimeoutError):
        await call(store)
    elapsed = time.monotonic() - started

    assert QUERY_TIMEOUT <= elapsed < QUERY_TIMEOUT + ABORT_WAIT + SLACK
    assert port.connection_.aborts == 1
    assert port.connection_.endings == ["commit failed"]


@pytest.mark.parametrize("operation", MESSAGE_CLAIMS)
async def test_a_message_claim_whose_commit_fails__raises_and_delivers_nothing(
    operation: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    kind, call, row = CLAIMS[operation]
    port, store = built(kind)
    port.connection_.rows = [dict(row)]
    port.connection_.commit_error = RuntimeError("commit refused")

    with (
        caplog.at_level(logging.WARNING),
        pytest.raises(
            RuntimeError,
            match="commit refused",
        ),
    ):
        await call(store)

    assert port.connection_.endings == ["commit failed"]
    # Not taken for a failed release after a committed claim.
    assert not [r for r in caplog.records if RELEASE_WARNING in r.getMessage()]


@pytest.mark.parametrize("operation", MESSAGE_CLAIMS)
async def test_a_message_claim_whose_row_cannot_be_decoded__stays_committed(
    operation: str,
) -> None:
    kind, call, row = CLAIMS[operation]
    port, store = built(kind)
    port.connection_.rows = [dict(row)]
    port.decode_error = ValueError("unreadable")

    with pytest.raises(ValueError, match="unreadable"):
        await call(store)

    # Decoded after the COMMIT: a row that cannot be read is not rolled back
    # to be claimed, and fail, on every sweep.
    assert port.connection_.endings == ["commit"]


@pytest.mark.parametrize("operation", CLAIMS)
async def test_when_the_driver_cannot_abort__then_a_slow_claim_completes(
    operation: str,
) -> None:
    kind, call, row = CLAIMS[operation]
    port, store = built(kind, abort=False, query_timeout=0.1)
    port.connection_.delay = 0.4
    port.connection_.rows = [dict(row)]

    returned = await call(store)

    assert returned is not None
    assert port.connection_.aborts == 0


@pytest.mark.parametrize("operation", CLAIMS)
async def test_when_no_query_timeout_is_set__then_a_claim_is_never_aborted(
    operation: str,
) -> None:
    kind, call, row = CLAIMS[operation]
    port, store = built(kind, query_timeout=None)
    port.connection_.delay = 0.2
    port.connection_.rows = [dict(row)]

    await call(store)

    assert port.connection_.aborts == 0


@pytest.mark.parametrize("operation", CLAIMS)
async def test_a_claim_whose_row_was_read__is_delivered_when_the_release_fails(
    operation: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    kind, call, row = CLAIMS[operation]
    port, store = built(kind)
    port.connection_.rows = [dict(row)]
    port.handle.exit_error = RuntimeError("giving the connection back failed")

    with caplog.at_level(logging.WARNING):
        returned = await call(store)

    assert returned is not None
    warnings_seen = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
    ]
    assert [text for text in warnings_seen if text.startswith(RELEASE_WARNING)]


@pytest.mark.parametrize("operation", CLAIMS)
async def test_a_connection_error_of_a_claim__propagates_unchanged(
    operation: str,
) -> None:
    kind, call, _ = CLAIMS[operation]
    port, store = built(kind)
    failure = DatabaseConnectionError("the server went away")
    port.connection_.error = failure

    with pytest.raises(DatabaseConnectionError) as raised:
        await call(store)

    assert raised.value is failure


# The loop of the cleanup keeps its meaning on the port.


def _answers(port: FakePort, rows: list[Row]) -> None:
    answers = iter(rows)
    port.connection_.answer = lambda statement, binds: [next(answers)]


async def test_a_cleanup_whose_lock_is_held__deletes_nothing_and_stops() -> None:
    port, store = built("result_backend")
    _answers(port, [{"taken": False, "deleted": 0}])

    assert await store.cleanup(60.0, 3) == 0

    assert port.connection_.kinds == ["fetch"]


async def test_a_cleanup_stops_after_a_short_batch() -> None:
    port, store = built("result_backend")
    _answers(port, [{"taken": True, "deleted": 2}])

    assert await store.cleanup(60.0, 3) == 2  # noqa: PLR2004

    assert port.connection_.kinds == ["fetch"]


async def test_a_cleanup_goes_on_while_each_batch_is_full_and_sums_them() -> None:
    port, store = built("result_backend")
    _answers(
        port,
        [
            {"taken": True, "deleted": 3},
            {"taken": True, "deleted": 3},
            {"taken": True, "deleted": 1},
        ],
    )

    assert await store.cleanup(60.0, 3) == 7  # noqa: PLR2004

    assert port.connection_.kinds == ["fetch"] * 3


async def test_a_cleanup_keeps_what_it_deleted_when_the_lock_is_lost_midway() -> None:
    port, store = built("result_backend")
    _answers(
        port,
        [{"taken": True, "deleted": 3}, {"taken": False, "deleted": 0}],
    )

    assert await store.cleanup(60.0, 3) == 3  # noqa: PLR2004


async def test_a_cleanup_binds_the_seconds_as_a_float_and_the_folded_table() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        port, store = built("result_backend", "Mixed_Table")
    _answers(port, [{"taken": True, "deleted": 0}])

    await store.cleanup(90, 3)

    ((_, binds),) = port.connection_.calls
    assert binds == (CLEANUP_LOCK_NAMESPACE, "mixed_table", 90.0, 3)
    assert type(binds[2]) is float


# The statements are built once, with the store, for the table of its component.


async def test_a_store_builds_its_statements_once_and_a_new_driver_runs_them() -> None:
    first, second = FakePort(), FakePort()
    held = [first]
    built_by: dict[str, list[str]] = {"insert": [], "claim": []}
    originals = {"insert": InsertQuery.statement, "claim": ClaimDueQuery.statement}

    def counting(name: str) -> Callable[..., Any]:
        def statement(self: Any, *args: Any, **kwargs: Any) -> Any:
            built_by[name].append(self.table_name)
            return originals[name](self, *args, **kwargs)

        return statement

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(InsertQuery, "statement", counting("insert"))
        patch.setattr(ClaimDueQuery, "statement", counting("claim"))
        store = port_store(held, "broker", "first_table")
        once = {name: list(tables) for name, tables in built_by.items()}
        # The insert and the claim alternate on every call; neither builds again.
        for _ in range(2):
            await store.insert(MESSAGE, "chan", 0.0)
            await store.claim_due("chan")
        sent = [text for text, _ in first.connection_.calls]

        held[0] = second
        await store.insert(MESSAGE, "chan", 0.0)
        await store.claim_due("chan")

    # Each statement was built with the store, for its table, and not again by
    # a call; a driver put in its place runs them as they are.
    assert all(once[name] for name in once)
    assert all(table == "first_table" for tables in once.values() for table in tables)
    assert built_by == once
    assert all("first_table" in text for text in sent)
    assert [text for text, _ in second.connection_.calls] == sent[:2]


# The errors a lend gives, per driver: the type each driver raises.


def _opened(name: str) -> Any:
    pytest.importorskip(name)
    module = importlib.import_module(f"taskiq_postgresql.drivers._{name}_port")
    return getattr(module, f"{name.capitalize()}Driver")()


async def _lend(name: str, dsn: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    """Open a handle on ``dsn`` whose lend gives a stand-in connection."""
    handle = _opened(name).acquire(lambda: dsn)
    await handle.open()

    # Every lend goes through ``_lease``, which yields the connection and the
    # pool that lent it.
    @contextlib.asynccontextmanager
    async def lease(*, timeout: Optional[float]) -> Any:
        yield object(), object()

    monkeypatch.setattr(handle, "_lease", lease)
    monkeypatch.setattr(handle, "_wrap", lambda native: native)
    return handle


NAMES = ["asyncpg", "psycopg", "psqlpy"]
CONVERTS = {"asyncpg": False, "psycopg": True, "psqlpy": True}


@pytest.mark.parametrize("name", NAMES)
async def test_an_error_of_the_block__is_converted_as_the_driver_converts_it(
    name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    password = word()
    dsn = f"postgresql://u:{password}@localhost:5432/d"
    handle = await _lend(name, dsn, monkeypatch)
    failed = ValueError(f"cannot use {dsn} as {password}")

    with pytest.raises(Exception, match="cannot use") as raised:
        async with handle.connection(timeout=None):
            raise failed

    error = raised.value
    if not CONVERTS[name]:
        # asyncpg's own methods convert nothing, so neither does its lend.
        assert error is failed
        return
    assert type(error) is DatabaseConnectionError
    assert str(error) == "cannot use <connection string> as ***"
    assert error.__cause__ is None
    assert error.__suppress_context__ is True
    for text in (str(error), repr(error), *map(str, error.args)):
        assert password not in text
        assert dsn not in text


@pytest.mark.parametrize("name", NAMES)
async def test_an_error_that_is_already_ours__passes_through_the_lend(
    name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handle = await _lend(name, "postgresql://u@localhost:5432/d", monkeypatch)
    failed = DatabaseConnectionError("already redacted")

    with pytest.raises(DatabaseConnectionError) as raised:
        async with handle.connection(timeout=None):
            raise failed

    assert raised.value is failed


@pytest.mark.parametrize("name", NAMES)
async def test_a_query_that_got_no_answer__is_kept_or_converted_as_the_driver_does(
    name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handle = await _lend(name, "postgresql://u@localhost:5432/d", monkeypatch)
    timeout = asyncio.TimeoutError()

    with pytest.raises(Exception) as raised:
        async with handle.connection(timeout=None):
            raise timeout

    # psycopg's adapter lets the timeout of a bounded query through; psqlpy's
    # converts every error but its own, and asyncpg's converts none.
    if name == "psqlpy":
        assert type(raised.value) is DatabaseConnectionError
    else:
        assert raised.value is timeout


# An error of the driver that names the connection string, from the lend or
# from the query, reaches the caller of a store without it.


def _refusal(dsn: str, password: str) -> DatabaseConnectionError:
    # Built here, in a frame that returns, as an adapter builds its errors.
    return connection_error(OSError(f"could not reach {dsn} as {password}"), dsn)


@pytest.mark.parametrize("where", ["port_handle", "fetch"])
@by_name(CASES)
async def test_an_error_with_the_password__reaches_the_caller_without_it(
    case: Case,
    where: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    halves = (word(), word())
    password = "".join(halves)
    failure = _refusal(f"postgresql://u:{password}@localhost/d", password)
    port, store = built(case.kind)
    if where == "port_handle":

        def refuse(dsn_source: Any) -> Any:
            raise failure

        port.acquire = refuse  # type: ignore[method-assign]
    else:
        port.connection_.error = failure

    with (
        caplog.at_level(logging.DEBUG),
        pytest.raises(DatabaseConnectionError) as raised,
    ):
        await case.call(store)

    assert_nothing_leaked(raised.value, caplog, halves)
