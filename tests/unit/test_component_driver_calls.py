"""
Pin what each component asks of its driver, without a database.

Each component gets a ``FakePort`` in place of the driver it built, and the
tests assert, exactly, the text and the bound values of every statement that
reaches the connection, the handles lent and given back, and their order. A
change in how the components reach the database must keep these statements
identical, so the assertions are never loosened to follow it.
"""

import asyncio
import json
import logging
import warnings
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import Any, Optional
from unittest import mock

import pytest
from taskiq import BrokerMessage, ScheduledTask, TaskiqResult
from taskiq.depends.progress_tracker import TaskProgress, TaskState
from taskiq.serializers.pickle import PickleSerializer
from typing_extensions import override

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.core.sql.catalog import (
    CLEANUP_LOCK_NAMESPACE,
    ClaimByIdQuery,
    ClaimColumns,
    ClaimDueQuery,
    CleanupQuery,
    DeleteByDateQuery,
    DeleteQuery,
    ExistsQuery,
    InsertOrUpdateQuery,
    InsertQuery,
    SelectQuery,
    catalog_read,
    notify_statement,
)
from taskiq_postgresql.core.sql.identifier import Identifier
from taskiq_postgresql.core.stores.schema import schema_store
from taskiq_postgresql.exceptions import ResultIsMissingError, SchemaNotReadyError
from taskiq_postgresql.migrations import catalog_tables
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from taskiq_postgresql.scheduler_source import PostgresqlSchedulerSource
from tests.helpers import word
from tests.unit.fake_port import FakePort, catalog_text

DSN = "postgresql://u@localhost/db"

# The return value of ``a_result``, which the result tests read back.
RETURN_VALUE = 5

# What the fake connection answers to an insert of the broker's table.
INSERTED_ID = 7


def table_of(component: Any) -> Identifier:
    """Return the table a component declares."""
    return schema_store(component).declaration.table


def catalog_statement(component: Any) -> str:
    """Return the text of the catalog read a component's startup sends."""
    return catalog_read(catalog_tables([schema_store(component).schema])).text


def answer_catalog(component: Any, port: FakePort) -> None:
    """Make the fake database hold every step of the component's table."""
    schema = schema_store(component).schema
    port.connection_.rows = [{"catalog": catalog_text(schema, len(schema.steps))}]


def make_broker() -> tuple[PostgresqlBroker, FakePort, list[str]]:
    """Build a broker over a ``FakePort``; ``events`` is the log the port writes."""
    with warnings.catch_warnings():
        # A mixed-case channel warns; the fold is what the NOTIFY test pins.
        warnings.simplefilter("ignore")
        broker = PostgresqlBroker(DSN, channel_name="MixedChannel")
    events: list[str] = []
    port = FakePort(events=events)
    broker.driver = port
    return broker, port, events


def make_result_backend(
    keep_results: bool = True,
    **options: Any,
) -> tuple[PostgresqlResultBackend[Any], FakePort]:
    """Build a result backend over a ``FakePort``."""
    backend: PostgresqlResultBackend[Any] = PostgresqlResultBackend(
        DSN,
        keep_results=keep_results,
        **options,
    )
    port = FakePort()
    backend.driver = port
    return backend, port


def make_scheduler_source() -> tuple[PostgresqlSchedulerSource, FakePort]:
    """Build a scheduler source over a ``FakePort``."""
    source = PostgresqlSchedulerSource(DSN)
    port = FakePort()
    source.driver = port
    return source, port


def insert_text(broker: PostgresqlBroker) -> str:
    """Return the insert of a message, the text the broker's table is written with."""
    columns = broker.columns
    return InsertQuery(table_of(broker)).make_query(
        [
            columns.task_id,
            columns.task_name,
            columns.message,
            columns.labels,
            columns.channel,
            columns.not_before,
        ],
        [columns.primary_key],
    )


def claim_text(broker: PostgresqlBroker, *, by_id: bool) -> str:
    """Return the text of the claim of the oldest due message, or of one by id."""
    columns = broker.columns
    query = (ClaimByIdQuery if by_id else ClaimDueQuery)(table_of(broker))
    return query.make_query(
        columns.primary_key,
        ClaimColumns(channel=columns.channel, not_before=columns.not_before),
        [columns.message],
    )


def exists_text(backend: PostgresqlResultBackend[Any]) -> str:
    """Return the readiness check: a row counts only with a result in it."""
    declaration = schema_store(backend).declaration
    return ExistsQuery(declaration.table).make_query(
        declaration.primary_key,
        [backend.columns.result],
    )


def result_select_text(backend: PostgresqlResultBackend[Any]) -> str:
    """Return the read of a result: a row with a NULL result is left out."""
    columns = backend.columns
    return SelectQuery(table_of(backend)).make_query(
        [columns.result],
        [columns.primary_key],
        [columns.result],
    )


def progress_select_text(backend: PostgresqlResultBackend[Any]) -> str:
    """Return the read of a progress: no null check, a row may hold only that."""
    columns = backend.columns
    return SelectQuery(table_of(backend)).make_query(
        [columns.progress],
        [columns.primary_key],
    )


def upsert_text(
    backend: PostgresqlResultBackend[Any],
    column: Any,
) -> str:
    """Return the upsert of ``column`` by task id, which renews ``updated_at``."""
    columns = backend.columns
    return InsertOrUpdateQuery(table_of(backend)).make_query(
        [columns.primary_key, column],
        None,
        [columns.primary_key],
        on_conflict_update_columns=[column, columns.updated_at],
    )


def delete_text(component: Any) -> str:
    """Return the delete of a row by its key."""
    return DeleteQuery(table_of(component)).make_query(component.columns.primary_key)


def texts(port: FakePort) -> list[str]:
    """Return the text of each statement the fake connection received, in order."""
    return [text for text, _ in port.connection_.calls]


def broker_message(labels: Optional[dict[str, str]] = None) -> BrokerMessage:
    """Return a message to kick."""
    return BrokerMessage(
        task_id="task-1",
        task_name="tests:work",
        message=b"payload",
        labels=labels or {},
    )


def a_result() -> TaskiqResult[int]:
    """Return a result of a task."""
    return TaskiqResult(
        is_err=False,
        log="a log",
        return_value=RETURN_VALUE,
        execution_time=0.5,
    )


def a_schedule(**fields: Any) -> ScheduledTask:
    """Return a schedule."""
    return ScheduledTask(
        task_name="tests:work",
        labels={},
        schedule_id="schedule-1",
        args=[],
        kwargs={},
        **fields,
    )


Operation = Callable[[], Awaitable[Any]]


def a_broker_operation() -> tuple[Any, Operation, str]:
    """Return a fresh broker, one operation on its driver and that call's text."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        broker = PostgresqlBroker(DSN, channel_name="MixedChannel")
    return (
        broker,
        partial(broker.kick, broker_message({"delay": "2.5"})),
        insert_text(broker),
    )


def a_result_backend_operation() -> tuple[Any, Operation, str]:
    """Return a fresh result backend, one operation and that call's text."""
    backend: PostgresqlResultBackend[Any] = PostgresqlResultBackend(DSN)
    return (
        backend,
        partial(backend.is_result_ready, "task-1"),
        exists_text(backend),
    )


def a_scheduler_source_operation() -> tuple[Any, Operation, str]:
    """Return a fresh scheduler source, one operation and that call's text."""
    source = PostgresqlSchedulerSource(DSN)
    return (
        source,
        partial(source.delete_schedule, "schedule-1"),
        delete_text(source),
    )


OPERATIONS = pytest.mark.parametrize(
    "operation_of",
    [a_broker_operation, a_result_backend_operation, a_scheduler_source_operation],
    ids=["broker", "result-backend", "scheduler-source"],
)


@pytest.mark.anyio
@OPERATIONS
async def test_when_the_driver_is_patched__then_the_operation_goes_to_the_patch(
    operation_of: Callable[[], tuple[Any, Operation, str]],
) -> None:
    component, operation, text = operation_of()
    original = component.driver
    port = FakePort()

    with mock.patch.object(component, "driver", port):
        await operation()

    assert texts(port) == [text]
    assert component.driver is original


@pytest.mark.anyio
@OPERATIONS
async def test_when_the_driver_is_deleted_and_assigned__then_the_operation_goes_to_it(
    operation_of: Callable[[], tuple[Any, Operation, str]],
) -> None:
    component, operation, text = operation_of()
    port = FakePort()

    del component.driver
    component.driver = port
    await operation()

    assert texts(port) == [text]
    assert component.driver is port


@pytest.mark.anyio
@pytest.mark.parametrize(
    "make",
    [make_broker, make_result_backend, make_scheduler_source],
    ids=["broker", "result-backend", "scheduler-source"],
)
async def test_when_on_startup_raises__then_startup_raises_it_and_the_driver_closes(
    make: Callable[[], tuple[Any, ...]],
) -> None:
    component, port, *_ = make()
    error = RuntimeError("no startup")
    port.connection_.error = error

    with pytest.raises(RuntimeError) as raised:
        await component.startup()

    assert raised.value is error
    # The catalog read failed, and the handle it opened was given back, which
    # closed the pool: nothing is left open for a caller that never shuts down.
    assert port.connection_.kinds == ["fetch"]
    assert texts(port) == [catalog_statement(component)]
    assert port.handle.opened == 1
    assert port.handle.releases == [schema_store(component).link.query_timeout]
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"


# Not a real server: the shape of one, so a leak of it would show. The
# password is made up at run time, so no literal looks like a credential.
LEAKY_PASSWORD = word()
LEAKY_DSN = f"postgresql://svc:{LEAKY_PASSWORD}@db.internal:5432/app"


class LeakyCloseError(Exception):
    """A closing error whose text carries a DSN with a password."""


def failed_close_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """The warnings the library logged, from any of its loggers."""
    return [
        record
        for record in caplog.records
        if record.name.startswith("taskiq_postgresql.")
        and record.levelno == logging.WARNING
    ]


def assert_logged_by_type_only(record: logging.LogRecord) -> None:
    """The record names the closing error's type, never its text or the DSN."""
    shown = f"{record.getMessage()} {record.args} {record.exc_text}"
    assert "LeakyCloseError" in record.getMessage()
    assert LEAKY_PASSWORD not in shown
    assert LEAKY_DSN not in shown
    assert record.exc_info is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    "make",
    [make_broker, make_result_backend, make_scheduler_source],
    ids=["broker", "result-backend", "scheduler-source"],
)
async def test_when_the_close_after_startup_fails__then_the_error_is_logged_by_type(
    make: Callable[[], tuple[Any, ...]],
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    component, port, *_ = make()
    error = SchemaNotReadyError("the table is missing")
    port.connection_.error = error

    async def failing_close(*, timeout: Optional[float]) -> None:
        raise LeakyCloseError(f"could not close {LEAKY_DSN}")

    monkeypatch.setattr(port.handle, "release", failing_close)

    with caplog.at_level(logging.WARNING), pytest.raises(SchemaNotReadyError) as raised:
        await component.startup()

    assert raised.value is error
    warnings_logged = failed_close_warnings(caplog)
    assert len(warnings_logged) == 1
    assert_logged_by_type_only(warnings_logged[0])


@pytest.mark.anyio
async def test_broker_when_the_listen_start_fails__then_the_close_error_is_typed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker, port, _ = make_broker()
    answer_catalog(broker, port)
    error = SchemaNotReadyError("listen failed")

    async def failing_listen_start(channel: Identifier) -> None:
        raise error

    async def failing_listen_close() -> None:
        raise LeakyCloseError(f"could not close {LEAKY_DSN}")

    broker._store.listen_start = failing_listen_start  # type: ignore[method-assign]
    broker._store.listen_stop = failing_listen_close  # type: ignore[method-assign]

    with caplog.at_level(logging.WARNING), pytest.raises(SchemaNotReadyError) as raised:
        await broker.startup()

    assert raised.value is error
    # The store started, then its handle was given back, which closed the pool.
    assert texts(port) == [catalog_statement(broker)]
    assert port.handle.releases == [broker.query_timeout]
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"
    warnings_logged = failed_close_warnings(caplog)
    assert len(warnings_logged) == 1
    assert_logged_by_type_only(warnings_logged[0])


"""The calls of the broker."""


@pytest.mark.anyio
async def test_broker_when_kicked_without_delay__then_it_inserts_and_notifies() -> None:
    broker, port, _ = make_broker()
    port.connection_.rows = [{"id": INSERTED_ID}]

    await broker.kick(broker_message({"a": "b"}))

    assert port.connection_.calls == [
        (
            insert_text(broker),
            # The labels are bound as the JSON text the adapters send.
            ("task-1", "tests:work", b"payload", '{"a":"b"}', "MixedChannel", 0.0),
        ),
        (notify_statement().text, ("mixedchannel", "7")),
    ]
    assert port.connection_.kinds == ["fetch", "execute"]


@pytest.mark.anyio
async def test_broker_when_kicked_with_a_delay__then_it_only_inserts() -> None:
    broker, port, _ = make_broker()
    port.connection_.rows = [{"id": INSERTED_ID}]

    await broker.kick(broker_message({"delay": "2.5"}))

    assert port.connection_.calls == [
        (
            insert_text(broker),
            (
                "task-1",
                "tests:work",
                b"payload",
                '{"delay":"2.5"}',
                "MixedChannel",
                2.5,
            ),
        ),
    ]
    assert port.connection_.kinds == ["fetch"]
    # The delay is the last column written, and the id comes back.
    assert "not_before) VALUES" in insert_text(broker)
    assert insert_text(broker).endswith("RETURNING id")


@pytest.mark.anyio
async def test_broker_when_the_notify_fails__then_it_warns_and_does_not_raise(
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker, port, _ = make_broker()
    port.connection_.rows = [{"id": INSERTED_ID}]
    recording_execute = port.connection_.execute

    async def failing_execute(statement: Any, params: Any) -> None:
        await recording_execute(statement, params)
        raise RuntimeError("no notify")

    port.connection_.execute = failing_execute  # type: ignore[method-assign]

    with caplog.at_level(logging.WARNING, logger="taskiq.asyncpg_broker"):
        await broker.kick(broker_message())

    assert texts(port) == [insert_text(broker), notify_statement().text]
    assert port.connection_.kinds == ["fetch", "execute"]
    assert [record.getMessage() for record in caplog.records] == [
        (
            "NOTIFY of message 7 on channel MixedChannel failed "
            "(RuntimeError('no notify')): it will be delivered by the next sweep"
        ),
    ]
    assert [record.levelno for record in caplog.records] == [logging.WARNING]


@pytest.mark.anyio
async def test_broker_when_the_insert_fails__then_the_error_propagates() -> None:
    broker, port, _ = make_broker()
    port.connection_.error = RuntimeError("insert failed")

    with pytest.raises(RuntimeError, match="insert failed"):
        await broker.kick(broker_message())

    # Only the insert was tried: no NOTIFY follows a message that was not stored.
    assert texts(port) == [insert_text(broker)]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_broker_when_a_due_message_is_claimed__then_it_returns_its_bytes() -> (
    None
):
    broker, port, _ = make_broker()
    port.connection_.rows = [{"message": b"claimed"}]

    claimed = await broker._claim_due()

    assert claimed is not None
    assert claimed.data == b"claimed"
    assert port.connection_.calls == [
        (claim_text(broker, by_id=False), ("MixedChannel",)),
    ]
    assert broker._claim_due_query == claim_text(broker, by_id=False)
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_broker_when_a_message_is_claimed_by_id__then_it_returns_its_bytes() -> (
    None
):
    broker, port, _ = make_broker()
    port.connection_.rows = [{"message": b"claimed"}]

    claimed = await broker._claim_notified(42)

    assert claimed is not None
    assert claimed.data == b"claimed"
    assert port.connection_.calls == [
        (claim_text(broker, by_id=True), ("MixedChannel", 42)),
    ]
    assert broker._claim_by_id_query == claim_text(broker, by_id=True)
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
@pytest.mark.parametrize("by_id", [False, True], ids=["due", "by-id"])
async def test_broker_when_no_row_matches__then_the_claim_is_none(
    by_id: bool,
) -> None:
    broker, port, _ = make_broker()
    port.connection_.rows = []

    claimed = await (broker._claim_notified(3) if by_id else broker._claim_due())

    assert claimed is None
    assert texts(port) == [claim_text(broker, by_id=by_id)]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("by_id", "what"),
    [(False, "a due message"), (True, "message 3")],
    ids=["due", "by-id"],
)
async def test_broker_when_the_claim_raises__then_it_logs_and_returns_none(
    by_id: bool,
    what: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker, port, _ = make_broker()
    port.connection_.error = RuntimeError("boom")

    with caplog.at_level(logging.ERROR, logger="taskiq.asyncpg_broker"):
        claimed = await (broker._claim_notified(3) if by_id else broker._claim_due())

    assert claimed is None
    assert [record.getMessage() for record in caplog.records] == [
        f"Error claiming {what} on channel MixedChannel",
    ]
    assert caplog.records[0].exc_info is not None


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("by_id", "what"),
    [(False, "a due message"), (True, "message 3")],
    ids=["due", "by-id"],
)
async def test_broker_when_the_claim_times_out__then_it_logs_an_error_and_returns_none(
    by_id: bool,
    what: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker, port, _ = make_broker()
    port.connection_.error = asyncio.TimeoutError()

    with caplog.at_level(logging.ERROR, logger="taskiq.asyncpg_broker"):
        claimed = await (broker._claim_notified(3) if by_id else broker._claim_due())

    assert claimed is None
    assert [record.getMessage() for record in caplog.records] == [
        (
            f"Claiming {what} on channel MixedChannel got no answer within "
            f"{broker.query_timeout} s"
        ),
    ]
    assert caplog.records[0].exc_info is None


@pytest.mark.anyio
async def test_broker_when_it_starts__then_the_driver_is_set_up_first() -> None:
    broker, port, events = make_broker()
    answer_catalog(broker, port)

    await broker.startup()

    # What the component must have set by the time the table is checked.
    schema = schema_store(broker)
    assert schema.link.dsn == DSN
    assert schema.kind == "broker"
    assert schema.link.query_timeout == broker.query_timeout
    # The store reads the catalog on a handle of its own, then the listener
    # takes another one on the same string.
    assert port.acquired == [DSN, DSN]
    assert port.connection_.calls == [(catalog_statement(broker), ())]
    assert port.connection_.kinds == ["fetch"]
    assert [listener.channel.name for listener in port.handle.listeners] == [
        "mixedchannel",
    ]
    # The listener shares the log, so the order across the two shows.
    assert events == ["lend", "release", "listen.on_startup"]


@pytest.mark.anyio
async def test_broker_when_it_shuts_down__then_both_drivers_are_closed() -> None:
    broker, port, events = make_broker()
    answer_catalog(broker, port)
    # Started first: what never listened has no connection to close, so the
    # listener is told to stop only when there is one.
    await broker.startup()

    await broker.shutdown()

    assert texts(port) == [catalog_statement(broker)]
    # The store gives its handle back and the listener stops and gives back its
    # own; the last one to let go closes the pool.
    assert port.handle.releases == [broker.query_timeout, broker.query_timeout]
    assert port.handle.holders == 0
    assert events == [
        "lend",
        "release",
        "listen.on_startup",
        "listen.on_shutdown",
        "pool.closed",
    ]


@pytest.mark.anyio
async def test_broker_when_it_shuts_down_without_startup__then_the_driver_closes() -> (
    None
):
    broker, port, events = make_broker()

    await broker.shutdown()

    # Nothing was opened, so there is no handle to give back and no connection
    # to stop.
    assert port.acquired == []
    assert port.handle.opened == 0
    assert port.handle.releases == []
    assert port.connection_.calls == []
    assert events == []


@pytest.mark.anyio
async def test_the_broker_listens_through_its_store() -> None:
    broker, port, _ = make_broker()
    store = broker._store
    store.bind(DSN)

    await store.listen_start(broker._channel)

    # The listener holds a handle of its own, on the dsn the store was bound to
    # and the channel as the database folds it.
    assert port.acquired == [DSN]
    assert [listener.channel.name for listener in port.handle.listeners] == [
        "mixedchannel",
    ]
    assert port.handle.holders == 1
    assert port.events == ["listen.on_startup"]

    await store.listen_stop()

    assert port.events == ["listen.on_startup", "listen.on_shutdown", "pool.closed"]
    assert port.handle.holders == 0
    # Stopping what is stopped does nothing.
    await store.listen_stop()
    assert port.events == ["listen.on_startup", "listen.on_shutdown", "pool.closed"]


"""The calls of the result backend."""

# What taskiq's ProgressTracker sends, as JSON.
STARTED_JSON = b'{"state":"STARTED","meta":{"a":1}}'


def a_progress(meta: Any = None) -> TaskProgress[Any]:
    """Return a progress report of a started task."""
    return TaskProgress(state=TaskState.STARTED, meta=meta)


class FailingSerializer(PickleSerializer):
    """A serializer that raises when it is used: progress never uses it."""

    @override
    def dumpb(self, value: Any) -> bytes:
        raise AssertionError("progress must not go through the serializer")

    @override
    def loadb(self, value: bytes) -> Any:
        raise AssertionError("progress must not go through the serializer")


@pytest.mark.anyio
async def test_results_when_a_result_is_set__then_it_is_upserted_by_task_id() -> None:
    backend, port = make_result_backend()
    result = a_result()

    await backend.set_result("task-1", result)

    assert port.connection_.calls == [
        (
            upsert_text(backend, backend.columns.result),
            ("task-1", backend.serializer.dumpb(result)),
        ),
    ]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
@pytest.mark.parametrize("ready", [True, False])
async def test_results_when_asked_if_a_result_is_ready__then_it_asks_exists(
    ready: bool,
) -> None:
    backend, port = make_result_backend()
    port.connection_.rows = [{"?column?": 1}] if ready else []

    assert await backend.is_result_ready("task-1") is ready

    # A row that holds only progress is not a ready result.
    assert port.connection_.calls == [(exists_text(backend), ("task-1",))]
    assert "result IS NOT NULL" in exists_text(backend)
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_results_when_results_are_kept__then_get_result_only_selects() -> None:
    backend, port = make_result_backend(keep_results=True)
    port.connection_.rows = [{"result": backend.serializer.dumpb(a_result())}]

    result = await backend.get_result("task-1")

    assert result.return_value == RETURN_VALUE
    assert result.log is None
    assert port.connection_.calls == [(result_select_text(backend), ("task-1",))]
    assert "result IS NOT NULL" in result_select_text(backend)
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_results_when_not_kept__then_get_result_selects_then_deletes() -> None:
    backend, port = make_result_backend(keep_results=False)
    port.connection_.rows = [{"result": backend.serializer.dumpb(a_result())}]

    result = await backend.get_result("task-1", with_logs=True)

    assert result.return_value == RETURN_VALUE
    assert result.log == "a log"
    assert port.connection_.calls == [
        (result_select_text(backend), ("task-1",)),
        (delete_text(backend), ("task-1",)),
    ]
    assert port.connection_.kinds == ["fetch", "execute"]


@pytest.mark.anyio
@pytest.mark.parametrize("keep_results", [True, False])
async def test_results_when_there_is_no_row__then_get_result_raises_missing(
    keep_results: bool,
) -> None:
    backend, port = make_result_backend(keep_results=keep_results)
    port.connection_.rows = []

    with pytest.raises(ResultIsMissingError) as raised:
        await backend.get_result("task-1")

    assert str(raised.value) == (
        "Cannot find record with task_id = task-1 in PostgreSQL"
    )
    assert texts(port) == [result_select_text(backend)]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_results_when_a_driver_does_not_take_not_null__then_reads_fail() -> None:
    # The null check is part of the statement text, so a driver that only runs
    # statements cannot leave it out: no argument of its own has to carry it.
    backend, port = make_result_backend()
    port.connection_.rows = [{"result": backend.serializer.dumpb(a_result())}]

    await backend.is_result_ready("task-1")
    await backend.get_result("task-1")

    assert texts(port) == [exists_text(backend), result_select_text(backend)]
    assert all("result IS NOT NULL" in text for text in texts(port))


@pytest.mark.anyio
async def test_results_when_a_row_has_only_progress__then_a_read_deletes_nothing() -> (
    None
):
    # The select leaves a row out when its result is NULL, so none comes back;
    # the delete of keep_results=False must not run for it.
    backend, port = make_result_backend(keep_results=False)
    port.connection_.rows = []

    with pytest.raises(ResultIsMissingError):
        await backend.get_result("task-1")

    assert texts(port) == [result_select_text(backend)]
    assert port.connection_.kinds == ["fetch"]


def delete_by_date_text(backend: PostgresqlResultBackend[Any]) -> str:
    """Return the delete by date, over the creation column of the table."""
    declaration = schema_store(backend).declaration
    return DeleteByDateQuery(declaration.table).make_query(declaration.created_at)


@pytest.mark.anyio
async def test_results_when_deleting_from_a_date__then_to_date_is_passed_as_none() -> (
    None
):
    backend, port = make_result_backend()
    from_date = datetime(2026, 1, 1, tzinfo=timezone.utc)

    await backend.delete_by_date(from_date)

    assert port.connection_.calls == [(delete_by_date_text(backend), (from_date, None))]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
async def test_results_when_deleting_between_dates__then_both_are_passed() -> None:
    backend, port = make_result_backend()
    from_date = datetime(2026, 1, 1, tzinfo=timezone.utc)
    to_date = datetime(2026, 2, 1, tzinfo=timezone.utc)

    await backend.delete_by_date(from_date, to_date)

    assert port.connection_.calls == [
        (delete_by_date_text(backend), (from_date, to_date)),
    ]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
async def test_progress_when_it_is_set__then_only_its_column_is_upserted() -> None:
    backend, port = make_result_backend()

    await backend.set_progress("task-1", a_progress({"a": 1}))

    assert port.connection_.calls == [
        (upsert_text(backend, backend.columns.progress), ("task-1", STARTED_JSON)),
    ]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
async def test_progress_when_it_is_set__then_the_serializer_is_not_used() -> None:
    backend, port = make_result_backend(serializer=FailingSerializer())
    port.connection_.rows = [{"progress": STARTED_JSON}]

    await backend.set_progress("task-1", a_progress({"a": 1}))
    found = await backend.get_progress("task-1")

    assert port.connection_.calls[0][1] == ("task-1", STARTED_JSON)
    assert found is not None
    assert found.meta == {"a": 1}


@pytest.mark.anyio
async def test_progress_when_it_is_not_stored__then_set_progress_calls_nothing() -> (
    None
):
    backend, port = make_result_backend(store_progress=False)

    await backend.set_progress("task-1", a_progress())

    assert backend.store_progress is False
    assert port.connection_.calls == []
    assert port.acquired == []


@pytest.mark.anyio
async def test_progress_when_it_is_not_stored__then_get_progress_still_reads() -> None:
    backend, port = make_result_backend(store_progress=False)
    port.connection_.rows = [{"progress": STARTED_JSON}]

    found = await backend.get_progress("task-1")

    assert found == a_progress({"a": 1})
    assert port.connection_.calls == [(progress_select_text(backend), ("task-1",))]
    assert port.connection_.kinds == ["fetch"]


def test_progress_is_stored_unless_the_backend_is_told_not_to() -> None:
    backend, _ = make_result_backend()

    assert backend.store_progress is True


@pytest.mark.anyio
async def test_progress_when_it_is_read__then_it_is_the_one_that_was_stored() -> None:
    backend, port = make_result_backend()
    port.connection_.rows = [{"progress": STARTED_JSON}]

    found = await backend.get_progress("task-1")

    assert found is not None
    assert found.state == TaskState.STARTED
    assert found.meta == {"a": 1}
    assert port.connection_.calls == [(progress_select_text(backend), ("task-1",))]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
@pytest.mark.parametrize("returned", [[], [{"progress": None}]])
async def test_progress_when_there_is_none__then_get_progress_returns_none(
    returned: list[dict[str, Any]],
) -> None:
    backend, port = make_result_backend()
    port.connection_.rows = returned

    assert await backend.get_progress("task-1") is None


@pytest.mark.anyio
async def test_progress_when_meta_is_not_json__then_it_raises_and_writes_nothing() -> (
    None
):
    backend, port = make_result_backend()

    with pytest.raises(ValueError, match="Unable to serialize"):
        await backend.set_progress("task-1", a_progress({"x": object()}))

    assert port.connection_.calls == []


@pytest.mark.anyio
@pytest.mark.parametrize("stored", [b"not json", PickleSerializer().dumpb({"a": 1})])
async def test_progress_when_the_column_is_not_json__then_it_raises(
    stored: bytes,
) -> None:
    # No pickle fallback: what a database holds is never unpickled.
    backend, port = make_result_backend()
    port.connection_.rows = [{"progress": stored}]

    with pytest.raises(ValueError, match=r"Invalid JSON|valid"):
        await backend.get_progress("task-1")


@pytest.mark.anyio
async def test_progress_when_a_driver_gives_a_buffer__then_it_is_read_as_bytes() -> (
    None
):
    backend, port = make_result_backend()
    port.connection_.rows = [{"progress": memoryview(STARTED_JSON)}]

    found = await backend.get_progress("task-1")

    assert found == a_progress({"a": 1})


@pytest.mark.anyio
async def test_progress_state_is_a_plain_string_that_equals_the_enum() -> None:
    backend, port = make_result_backend()
    port.connection_.rows = [{"progress": STARTED_JSON}]

    found = await backend.get_progress("task-1")

    assert found is not None
    assert type(found.state) is str
    assert found.state == TaskState.STARTED


@pytest.mark.anyio
async def test_results_when_it_starts__then_the_driver_is_set_up_first() -> None:
    backend, port = make_result_backend()
    answer_catalog(backend, port)

    await backend.startup()

    # What the component must have set by the time the table is checked.
    schema = schema_store(backend)
    assert schema.link.dsn == DSN
    assert schema.kind == "result_backend"
    assert schema.link.query_timeout is None
    assert port.acquired == [DSN]
    assert port.connection_.calls == [(catalog_statement(backend), ())]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_results_when_it_shuts_down__then_the_driver_is_closed() -> None:
    backend, port = make_result_backend()
    answer_catalog(backend, port)
    # Nothing is open before startup() and nothing to close.
    await backend.shutdown()
    assert port.handle.releases == []

    await backend.startup()
    await backend.shutdown()

    assert port.handle.releases == [None]
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"
    assert texts(port) == [catalog_statement(backend)]


"""The calls of the scheduler source."""


@pytest.mark.anyio
async def test_schedules_when_schedules_are_read__then_it_selects_id_and_schedule() -> (
    None
):
    source, port = make_scheduler_source()
    stored = a_schedule(cron="* * * * *")
    port.connection_.rows = [
        {"id": "schedule-1", "schedule": stored.model_dump_json()},
    ]
    columns = source.columns
    select = SelectQuery(table_of(source)).make_query(
        [columns.primary_key, columns.schedule],
    )

    schedules = await source.get_schedules()

    assert [schedule.schedule_id for schedule in schedules] == ["schedule-1"]
    assert port.connection_.calls == [(select, ())]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_schedules_when_one_is_added__then_it_inserts_without_returning() -> None:
    source, port = make_scheduler_source()
    schedule = a_schedule(cron="* * * * *")
    columns = source.columns
    insert = InsertQuery(table_of(source)).make_query(
        [columns.primary_key, columns.task_name, columns.schedule],
    )

    await source.add_schedule(schedule)

    assert port.connection_.calls == [
        (insert, ("schedule-1", "tests:work", schedule.model_dump_json())),
    ]
    assert port.connection_.kinds == ["execute"]
    assert "RETURNING" not in insert
    assert json.loads(port.connection_.calls[0][1][2])["schedule_id"] == "schedule-1"


@pytest.mark.anyio
async def test_schedules_when_a_schedule_is_deleted__then_it_deletes_by_id() -> None:
    source, port = make_scheduler_source()

    await source.delete_schedule("schedule-1")

    assert port.connection_.calls == [(delete_text(source), ("schedule-1",))]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
async def test_schedules_when_a_timed_one_was_sent__then_post_send_deletes_it() -> None:
    source, port = make_scheduler_source()
    schedule = a_schedule(time=datetime(2030, 1, 1, tzinfo=timezone.utc))

    await source.post_send(schedule)

    assert port.connection_.calls == [(delete_text(source), ("schedule-1",))]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
async def test_schedules_when_a_cron_one_was_sent__then_post_send_calls_nothing() -> (
    None
):
    source, port = make_scheduler_source()

    await source.post_send(a_schedule(cron="* * * * *"))

    assert port.connection_.calls == []
    assert port.acquired == []


@pytest.mark.anyio
async def test_schedules_when_it_starts__then_the_driver_is_set_up_first() -> None:
    source, port = make_scheduler_source()
    answer_catalog(source, port)

    await source.startup()

    # What the component must have set by the time the table is checked.
    schema = schema_store(source)
    assert schema.link.dsn == DSN
    assert schema.kind == "scheduler_source"
    assert schema.link.query_timeout is None
    assert port.acquired == [DSN]
    assert port.connection_.calls == [(catalog_statement(source), ())]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_schedules_when_it_shuts_down__then_the_driver_is_closed() -> None:
    source, port = make_scheduler_source()
    answer_catalog(source, port)
    # Nothing is open before startup() and nothing to close.
    await source.shutdown()
    assert port.handle.releases == []

    await source.startup()
    await source.shutdown()

    assert port.handle.releases == [None]
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"
    assert texts(port) == [catalog_statement(source)]


# The calls ``cleanup()`` makes. The timer that runs it is tested in
# ``test_result_ttl.py``.

CLEANED = {"taken": True, "deleted": 0}
RESULTS_LOGGER = "taskiq_postgresql.result_backend"


def cleanup_text(backend: PostgresqlResultBackend[Any]) -> str:
    """Return the text of the statement that deletes one batch of old results."""
    columns = backend.columns
    return CleanupQuery(table_of(backend)).make_query(
        columns.primary_key,
        columns.updated_at,
    )


def fetches(backend: PostgresqlResultBackend[Any], port: FakePort) -> int:
    """Count the cleanup statements the connection was asked to run."""
    return texts(port).count(cleanup_text(backend))


@pytest.mark.anyio
async def test_cleanup_when_it_is_called__then_the_store_statement_runs() -> None:
    backend, port = make_result_backend(
        result_ttl=timedelta(hours=1),
        cleanup_interval=None,
        cleanup_batch_size=10,
    )
    port.connection_.rows = [{"taken": True, "deleted": 4}]

    assert await backend.cleanup() == 4  # noqa: PLR2004

    assert port.connection_.calls == [
        (
            cleanup_text(backend),
            (CLEANUP_LOCK_NAMESPACE, "taskiq_results", 3600.0, 10),
        ),
    ]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_cleanup_when_the_batch_is_full__then_it_asks_again() -> None:
    backend, port = make_result_backend(result_ttl=60, cleanup_batch_size=2)
    answers = [
        {"taken": True, "deleted": 2},
        {"taken": True, "deleted": 2},
        {"taken": True, "deleted": 1},
    ]
    port.connection_.answer = lambda statement, params: [answers.pop(0)]

    assert await backend.cleanup() == 5  # noqa: PLR2004
    assert fetches(backend, port) == 3  # noqa: PLR2004


@pytest.mark.anyio
async def test_cleanup_without_a_ttl__then_it_raises_and_calls_nothing() -> None:
    backend, port = make_result_backend()

    with pytest.raises(ValueError, match="result_ttl"):
        await backend.cleanup()

    assert port.connection_.calls == []
    assert port.acquired == []


@pytest.mark.anyio
async def test_cleanup_when_it_deleted_rows__then_it_logs_the_count_only(
    caplog: pytest.LogCaptureFixture,
) -> None:
    backend, port = make_result_backend(result_ttl=90, cleanup_interval=None)
    port.connection_.rows = [{"taken": True, "deleted": 3}]

    with caplog.at_level(logging.INFO, logger=RESULTS_LOGGER):
        await backend.cleanup()

    records = [r for r in caplog.records if r.name == RESULTS_LOGGER]
    assert [(r.levelno, r.getMessage()) for r in records] == [
        (
            logging.INFO,
            "Deleted 3 results older than 90.0 seconds from taskiq_results",
        ),
    ]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "answer", [{"taken": True, "deleted": 0}, {"taken": False, "deleted": 0}]
)
async def test_cleanup_when_it_deleted_nothing__then_it_logs_nothing(
    caplog: pytest.LogCaptureFixture,
    answer: dict[str, Any],
) -> None:
    backend, port = make_result_backend(result_ttl=90, cleanup_interval=None)
    port.connection_.rows = [answer]

    with caplog.at_level(logging.DEBUG, logger=RESULTS_LOGGER):
        assert await backend.cleanup() == 0

    assert [r for r in caplog.records if r.name == RESULTS_LOGGER] == []


@pytest.mark.parametrize("driver", ["asyncpg", "psqlpy", "psycopg"])
@pytest.mark.parametrize(
    "build",
    [PostgresqlBroker, PostgresqlResultBackend, PostgresqlSchedulerSource],
    ids=["broker", "result-backend", "scheduler-source"],
)
def test_a_component_holds_the_port_driver_of_its_name(
    build: Callable[..., Any],
    driver: str,
) -> None:
    component = build(DSN, driver=driver)

    assert callable(getattr(component.driver, "acquire", None))
    assert component.driver.name == driver
