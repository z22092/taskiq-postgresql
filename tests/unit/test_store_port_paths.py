"""
Every operation of the three stores, on the port and on the path of today.

A store sends an operation through the port only when its driver is exactly a
facade; a subclass, or a data method swapped on the instance or the class,
keeps the calls to the driver's own methods. The stand-in of ``fake_port``
records both: its data methods only record, so a test can tell which path an
operation took, and the text it sent is compared with the one today's driver
builds for the same call.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import logging
import time
import uuid
import warnings
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

import pytest
from taskiq import BrokerMessage

from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from taskiq_postgresql.core.port.errors import connection_error
from taskiq_postgresql.core.port.facade import port_of
from taskiq_postgresql.core.sql.catalog import (
    CLEANUP_LOCK_NAMESPACE,
    InsertOrUpdateQuery,
    InsertQuery,
    notify_statement,
)
from taskiq_postgresql.core.sql.identifier import Identifier
from taskiq_postgresql.core.stores import schedules
from taskiq_postgresql.drivers._params import encode_params
from taskiq_postgresql.exceptions import DatabaseConnectionError, ResultIsMissingError
from tests.helpers import word
from tests.unit.fake_port import LEASE_TIMEOUT, FakeFacade, store_over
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
    # The data method of the driver that today's path calls.
    today: str
    # Whether the port is asked to ``fetch`` or to ``execute`` it.
    sent: str
    # The text and the binds today's driver builds, from the facade, the store
    # and the columns of the component.
    text: Callable[[FakeFacade, Any, Any], str]
    binds: Callable[[FakeFacade, Any, Any], tuple[Any, ...]]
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


def _upsert_text(facade: FakeFacade, table: Any, column: Any) -> str:
    return facade.insert_or_update_query.make_query(
        [table.primary_key, column],
        None,
        [table.primary_key],
        on_conflict_update_columns=[column, table.updated_at],
    )


def _keyed(table: Any, value: object) -> tuple[Any, ...]:
    return tuple(encode_params([table.primary_key], [value]))


CASES = [
    Case(
        name="message insert",
        kind="broker",
        call=lambda s: s.insert(MESSAGE, "MixedChannel", 2.5),
        today="insert",
        sent="fetch",
        text=lambda f, s, t: f.insert_query.make_query(
            _insert_columns(t),
            [t.primary_key],
        ),
        binds=lambda f, s, t: tuple(
            encode_params(
                _insert_columns(t),
                [TASK, "tests:work", b"payload", {"a": "b"}, "MixedChannel", 2.5],
            ),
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
        text=lambda f, s, t: notify_statement().text,
        binds=lambda f, s, t: ("mixedchannel", "7"),
    ),
    Case(
        name="message claim due",
        kind="broker",
        call=lambda s: s.claim_due("chan"),
        today="fetch_row",
        sent="fetch",
        text=lambda f, s, t: s.claim_due_statement.text,
        binds=lambda f, s, t: ("chan",),
        rows=({"message": memoryview(b"claimed")},),
        returns={"message": b"claimed"},
    ),
    Case(
        name="message claim by id",
        kind="broker",
        call=lambda s: s.claim_by_id("chan", 5),
        today="fetch_row",
        sent="fetch",
        text=lambda f, s, t: s.claim_by_id_statement.text,
        binds=lambda f, s, t: ("chan", 5),
        rows=({"message": memoryview(b"claimed")},),
        returns={"message": b"claimed"},
    ),
    Case(
        name="result set",
        kind="result_backend",
        call=lambda s: s.set(TASK, b"data"),
        today="insert_or_update",
        sent="execute",
        text=lambda f, s, t: _upsert_text(f, t, t.result),
        binds=lambda f, s, t: tuple(
            encode_params([t.primary_key, t.result], [TASK, b"data"]),
        ),
    ),
    Case(
        name="result exists",
        kind="result_backend",
        call=lambda s: s.exists(TASK),
        today="exists",
        sent="fetch",
        text=lambda f, s, t: f.exists_query.make_query(f.primary_key, [t.result]),
        binds=lambda f, s, t: _keyed(t, TASK),
        rows=({"?column?": 1},),
        returns=True,
    ),
    Case(
        name="result exists no row",
        kind="result_backend",
        call=lambda s: s.exists(TASK),
        today="exists",
        sent="fetch",
        text=lambda f, s, t: f.exists_query.make_query(f.primary_key, [t.result]),
        binds=lambda f, s, t: _keyed(t, TASK),
        returns=False,
    ),
    Case(
        name="result get",
        kind="result_backend",
        call=lambda s: s.get(TASK),
        today="select",
        sent="fetch",
        text=lambda f, s, t: f.select_query.make_query(
            [t.result],
            [t.primary_key],
            [t.result],
        ),
        binds=lambda f, s, t: _keyed(t, TASK),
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
        text=lambda f, s, t: _upsert_text(f, t, t.progress),
        binds=lambda f, s, t: tuple(
            encode_params([t.primary_key, t.progress], [TASK, b"half"]),
        ),
    ),
    Case(
        name="result get progress",
        kind="result_backend",
        call=lambda s: s.get_progress(TASK),
        today="select",
        sent="fetch",
        text=lambda f, s, t: f.select_query.make_query([t.progress], [t.primary_key]),
        binds=lambda f, s, t: _keyed(t, TASK),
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
        text=lambda f, s, t: f.select_query.make_query([t.progress], [t.primary_key]),
        binds=lambda f, s, t: _keyed(t, TASK),
        rows=({"progress": None},),
        encode_first=True,
    ),
    Case(
        name="result delete",
        kind="result_backend",
        call=lambda s: s.delete(TASK),
        today="delete",
        sent="execute",
        text=lambda f, s, t: f.delete_query.make_query(t.primary_key),
        binds=lambda f, s, t: _keyed(t, TASK),
    ),
    Case(
        name="result delete by date",
        kind="result_backend",
        call=lambda s: s.delete_by_date(*SPAN),
        today="delete_by_date",
        sent="execute",
        text=lambda f, s, t: f.delete_by_date_query.make_query(f.created_at),
        binds=lambda f, s, t: tuple(encode_params([f.created_at, f.created_at], SPAN)),
    ),
    Case(
        name="result cleanup",
        kind="result_backend",
        call=lambda s: s.cleanup(90, 5),
        today="fetch_row",
        sent="fetch",
        text=lambda f, s, t: s.cleanup_statement.text,
        binds=lambda f, s, t: (CLEANUP_LOCK_NAMESPACE, "jobs", 90.0, 5),
        rows=({"taken": True, "deleted": 2},),
        returns=2,
    ),
    Case(
        name="schedule rows",
        kind="scheduler_source",
        call=lambda s: s.rows(),
        today="select",
        sent="fetch",
        text=lambda f, s, t: f.select_query.make_query([t.primary_key, t.schedule]),
        binds=lambda f, s, t: (),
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
        text=lambda f, s, t: f.insert_query.make_query(
            [t.primary_key, t.task_name, t.schedule],
        ),
        binds=lambda f, s, t: tuple(
            encode_params(
                [t.primary_key, t.task_name, t.schedule],
                [TASK, "tests:t", SCHEDULE],
            ),
        ),
    ),
    Case(
        name="schedule delete",
        kind="scheduler_source",
        call=lambda s: s.delete(TASK),
        today="delete",
        sent="execute",
        text=lambda f, s, t: f.delete_query.make_query(t.primary_key),
        binds=lambda f, s, t: _keyed(t, TASK),
    ),
]
WITH_BINDS = [case for case in CASES if case.name != "schedule rows"]


def by_name(cases: list[Case]) -> Any:
    return pytest.mark.parametrize("case", cases, ids=[case.name for case in cases])


# The exact facade: every operation goes through the port.


@by_name(CASES)
async def test_on_the_exact_facade__the_operation_runs_on_the_port(case: Case) -> None:
    facade = FakeFacade(case.kind)
    store = store_over([facade])
    facade.connection_.rows = [dict(row) for row in case.rows]

    returned = await case.call(store)

    table = facade.component_table
    assert returned == case.returns
    assert type(returned) is type(case.returns)
    assert facade.data_calls == []
    assert facade.handle_calls == 1
    assert facade.connection_.kinds == [case.sent]
    assert facade.connection_.calls == [
        (case.text(facade, store, table), case.binds(facade, store, table)),
    ]
    # Lent with the facade's own wait, which the fake sets apart from the
    # query timeout.
    assert facade.handle.timeouts == [LEASE_TIMEOUT]


async def test_a_result_that_is_not_stored__is_reported_with_the_same_text() -> None:
    facade = FakeFacade("result_backend")
    store = store_over([facade])

    with pytest.raises(ResultIsMissingError) as raised:
        await store.get(TASK)

    assert (
        str(raised.value) == f"Cannot find record with task_id = {TASK} in PostgreSQL"
    )
    assert facade.data_calls == []
    assert facade.connection_.kinds == ["fetch"]


async def test_a_schedule_row__keeps_the_stored_value_the_codec_would_decode() -> None:
    facade = FakeFacade("scheduler_source")
    store = store_over([facade])
    facade.connection_.rows = [{"id": TASK, "schedule": SCHEDULE}]

    (row,) = await store.rows()

    # The port's codec turns JSONB text into a dict; today's drivers hand the
    # column back as they got it, and so does the store.
    assert facade.port.decode(SCHEDULE, facade.component_table.schedule.bind_type) != (
        SCHEDULE
    )
    assert row == {"id": TASK, "schedule": SCHEDULE}
    assert type(row["schedule"]) is str


async def test_the_schedule_rows__are_a_select_read_native(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, Any] = {}

    async def select_rows(
        facade: Any,
        statement: Any,
        values: Any,
        **options: Any,
    ) -> list[Row]:
        seen.update(options)
        return [{"id": TASK, "schedule": SCHEDULE}]

    # Where the values are encoded is the facade's to declare, so the call
    # carries no flag for it: only the decoding is asked for.
    monkeypatch.setattr(schedules, "select_rows", select_rows)
    store = store_over([FakeFacade("scheduler_source")])

    await store.rows()

    assert seen == {"decode": False}


# Off the exact facade: the driver's own methods, as before.


def _swapped(form: str, kind: str, monkeypatch: pytest.MonkeyPatch) -> FakeFacade:
    if form == "a subclass":

        class Subclass(FakeFacade):
            pass

        return Subclass(kind)
    if form == "an instance with select set":
        facade = FakeFacade(kind)
        facade.select = facade.select  # type: ignore[method-assign]
        return facade

    async def fetch_row(self: FakeFacade, query: str, *values: Any) -> Optional[Row]:
        self._data("fetch_row", (query, *values), {})
        return self.row

    monkeypatch.setattr(FakeFacade, "fetch_row", fetch_row)
    return FakeFacade(kind)


@pytest.mark.parametrize(
    "form",
    ["a subclass", "an instance with select set", "the class with fetch_row replaced"],
)
@by_name(CASES)
async def test_off_the_exact_facade__the_operation_runs_on_the_driver(
    case: Case,
    form: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facade = _swapped(form, case.kind, monkeypatch)
    assert port_of(facade) is None
    store = store_over([facade])

    with contextlib.suppress(ResultIsMissingError):
        await case.call(store)

    assert [name for name, *_ in facade.data_calls] == [case.today]
    assert facade.handle_calls == 0
    assert facade.connection_.calls == []


# Values are encoded inside the lend, except for the three select-shaped ones.


@by_name(WITH_BINDS)
async def test_values_are_encoded_before_the_lend_only_for_a_select(
    case: Case,
) -> None:
    facade = FakeFacade(case.kind)
    store = store_over([facade])
    facade.connection_.rows = [dict(row) for row in case.rows]

    await case.call(store)

    first = facade.events[0]
    assert first == ("encode" if case.encode_first else "lend")


@by_name(WITH_BINDS)
async def test_a_value_that_cannot_be_encoded__fails_where_the_driver_fails(
    case: Case,
) -> None:
    facade = FakeFacade(case.kind)
    store = store_over([facade])
    facade.port.encode_error = ValueError("not a value")

    with pytest.raises(ValueError, match="not a value"):
        await case.call(store)

    # Inside the lend the connection is given back as the error leaves, so the
    # lend's own conversion sees it; before the lend nothing was lent.
    expected = ["encode"] if case.encode_first else ["lend", "encode", "release"]
    assert facade.events == expected
    assert facade.connection_.calls == []


SELECTS = [case for case in WITH_BINDS if case.encode_first]


@by_name(SELECTS)
async def test_a_facade_that_does_not_shape_before_the_lend__encodes_inside_it(
    case: Case,
) -> None:
    # asyncpg's and psycopg's own ``select`` encode inside the lend, where
    # psycopg converts the error; the facade says so, and a select follows.
    facade = FakeFacade(case.kind, encode_before_lend=False)
    store = store_over([facade])
    facade.connection_.rows = [dict(row) for row in case.rows]

    await case.call(store)

    assert facade.events[:2] == ["lend", "encode"]


@by_name(SELECTS)
async def test_a_facade_that_does_not_shape_before_the_lend__fails_inside_it(
    case: Case,
) -> None:
    facade = FakeFacade(case.kind, encode_before_lend=False)
    store = store_over([facade])
    facade.port.encode_error = ValueError("not a value")

    with pytest.raises(ValueError, match="not a value"):
        await case.call(store)

    assert facade.events == ["lend", "encode", "release"]


# The claims and the cleanup batch are bounded like today's fetch_row.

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
    facade = FakeFacade(kind, query_timeout=QUERY_TIMEOUT)
    facade.connection_.hang = True
    store = store_over([facade])

    started = time.monotonic()
    with pytest.raises(asyncio.TimeoutError):
        await call(store)
    elapsed = time.monotonic() - started

    assert QUERY_TIMEOUT <= elapsed < QUERY_TIMEOUT + ABORT_WAIT + SLACK
    assert facade.connection_.aborts == 1
    assert facade.handle.timeouts == [LEASE_TIMEOUT]


@pytest.mark.parametrize("operation", CLAIMS)
async def test_when_the_driver_cannot_abort__then_a_slow_claim_completes(
    operation: str,
) -> None:
    kind, call, row = CLAIMS[operation]
    facade = FakeFacade(kind, abort=False, query_timeout=0.1)
    facade.connection_.delay = 0.4
    facade.connection_.rows = [dict(row)]
    store = store_over([facade])

    returned = await call(store)

    assert returned is not None
    assert facade.connection_.aborts == 0


@pytest.mark.parametrize("operation", CLAIMS)
async def test_when_no_query_timeout_is_set__then_a_claim_is_never_aborted(
    operation: str,
) -> None:
    kind, call, row = CLAIMS[operation]
    facade = FakeFacade(kind, query_timeout=None)
    facade.connection_.delay = 0.2
    facade.connection_.rows = [dict(row)]
    store = store_over([facade])

    await call(store)

    assert facade.connection_.aborts == 0


@pytest.mark.parametrize("operation", CLAIMS)
async def test_a_claim_whose_row_was_read__is_delivered_when_the_release_fails(
    operation: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    kind, call, row = CLAIMS[operation]
    facade = FakeFacade(kind)
    facade.connection_.rows = [dict(row)]
    facade.handle.exit_error = RuntimeError("giving the connection back failed")
    store = store_over([facade])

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
    facade = FakeFacade(kind)
    failure = DatabaseConnectionError("the server went away")
    facade.connection_.error = failure
    store = store_over([facade])

    with pytest.raises(DatabaseConnectionError) as raised:
        await call(store)

    assert raised.value is failure


# The loop of the cleanup keeps its meaning on the port.


def _answers(facade: FakeFacade, rows: list[Row]) -> None:
    answers = iter(rows)
    facade.connection_.answer = lambda statement, binds: [next(answers)]


async def test_a_cleanup_whose_lock_is_held__deletes_nothing_and_stops() -> None:
    facade = FakeFacade("result_backend")
    _answers(facade, [{"taken": False, "deleted": 0}])

    assert await store_over([facade]).cleanup(60.0, 3) == 0

    assert facade.connection_.kinds == ["fetch"]


async def test_a_cleanup_stops_after_a_short_batch() -> None:
    facade = FakeFacade("result_backend")
    _answers(facade, [{"taken": True, "deleted": 2}])

    assert await store_over([facade]).cleanup(60.0, 3) == 2  # noqa: PLR2004

    assert facade.connection_.kinds == ["fetch"]


async def test_a_cleanup_goes_on_while_each_batch_is_full_and_sums_them() -> None:
    facade = FakeFacade("result_backend")
    _answers(
        facade,
        [
            {"taken": True, "deleted": 3},
            {"taken": True, "deleted": 3},
            {"taken": True, "deleted": 1},
        ],
    )

    assert await store_over([facade]).cleanup(60.0, 3) == 7  # noqa: PLR2004

    assert facade.connection_.kinds == ["fetch"] * 3


async def test_a_cleanup_keeps_what_it_deleted_when_the_lock_is_lost_midway() -> None:
    facade = FakeFacade("result_backend")
    _answers(
        facade,
        [{"taken": True, "deleted": 3}, {"taken": False, "deleted": 0}],
    )

    assert await store_over([facade]).cleanup(60.0, 3) == 3  # noqa: PLR2004


async def test_a_cleanup_binds_the_seconds_as_a_float_and_the_folded_table() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        facade = FakeFacade("result_backend", "Mixed_Table")
    _answers(facade, [{"taken": True, "deleted": 0}])

    await store_over([facade]).cleanup(90, 3)

    ((_, binds),) = facade.connection_.calls
    assert binds == (CLEANUP_LOCK_NAMESPACE, "mixed_table", 90.0, 3)
    assert type(binds[2]) is float


# The statements are built once per driver, for the table of that driver.

BUILDERS = {
    "result_backend": (InsertOrUpdateQuery, lambda s: s.set(TASK, b"d")),
    "broker": (InsertQuery, lambda s: s.insert(MESSAGE, "chan", 0.0)),
    "scheduler_source": (InsertQuery, lambda s: s.add(TASK, "tests:t", SCHEDULE)),
}


@pytest.mark.parametrize("kind", BUILDERS)
async def test_a_swapped_driver__builds_its_statements_for_its_own_table(
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    builder, call = BUILDERS[kind]
    built: list[str] = []
    original = builder.statement

    def counting(self: Any, *args: Any, **kwargs: Any) -> Any:
        built.append(self.table_name)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(builder, "statement", counting)
    first, second = FakeFacade(kind, "first_table"), FakeFacade(kind, "second_table")
    held = [first]
    store = store_over(held)

    await call(store)
    built_once = len(built)
    await call(store)
    await call(store)
    # One build for the driver, however many calls it serves.
    assert built_once >= 1
    assert len(built) == built_once

    held[0] = second
    await call(store)

    assert len(built) > built_once
    assert all("first_table" in text for text, _ in first.connection_.calls)
    assert len(first.connection_.calls) == 3  # noqa: PLR2004
    ((text, _),) = second.connection_.calls
    assert "second_table" in text
    assert "first_table" not in text


async def test_a_store_with_two_builders__keeps_what_each_built_for_its_driver() -> (
    None
):
    first, second = FakeFacade("broker", "first_table"), FakeFacade("broker", "second")
    held = [first]
    store = store_over(held)
    built: list[str] = []

    def one(declaration: Any) -> str:
        built.append("one")
        return f"one {declaration.table.name}"

    def two(declaration: Any) -> str:
        built.append("two")
        return f"two {declaration.table.name}"

    # Alternating between builders must not make either one build again.
    assert store._prepared(one) == "one first_table"
    assert store._prepared(two) == "two first_table"
    assert store._prepared(one) == "one first_table"
    assert store._prepared(two) == "two first_table"
    assert built == ["one", "two"]

    held[0] = second

    # A driver of its own declares a table of its own: both build again.
    assert store._prepared(one) == "one second"
    assert store._prepared(two) == "two second"
    assert built == ["one", "two", "one", "two"]


# The errors a lend gives, per driver: the same type as the facade's own methods.


def _opened(name: str) -> Any:
    pytest.importorskip(name)
    module = importlib.import_module(f"taskiq_postgresql.drivers._{name}_port")
    return getattr(module, f"{name.capitalize()}PortDriver")()


async def _lend(name: str, dsn: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    """Open a handle on ``dsn`` whose lend gives a stand-in connection."""
    handle = _opened(name).acquire(lambda: dsn)
    await handle.open()

    @contextlib.asynccontextmanager
    async def borrow(*, timeout: Optional[float]) -> Any:
        yield object()

    monkeypatch.setattr(handle, "borrow", borrow)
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

    # psycopg's facade lets the timeout of a bounded query through; psqlpy's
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
    facade = FakeFacade(case.kind)
    if where == "port_handle":

        async def refuse() -> Any:
            raise failure

        facade.port_handle = refuse  # type: ignore[method-assign]
    else:
        facade.connection_.error = failure
    store = store_over([facade])

    with (
        caplog.at_level(logging.DEBUG),
        pytest.raises(DatabaseConnectionError) as raised,
    ):
        await case.call(store)

    assert_nothing_leaked(raised.value, caplog, halves)
