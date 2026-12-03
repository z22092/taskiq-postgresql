"""
The stores: each operation is one statement on the driver port, and nothing else.

A stand-in of the port records the text and the bound values of each statement
a store sends, so no test here needs a database. The statements pinned are the
ones the components sent before the stores existed.
"""

from __future__ import annotations

import warnings
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Optional

import pytest
from taskiq import BrokerMessage

from taskiq_postgresql.broker import Table as MessageTable
from taskiq_postgresql.core.sql.catalog import (
    CLEANUP_LOCK_NAMESPACE,
    ClaimByIdQuery,
    ClaimColumns,
    ClaimDueQuery,
    CleanupCountQuery,
    CleanupQuery,
    DeleteByDateQuery,
    DeleteQuery,
    ExistsQuery,
    InsertOrUpdateQuery,
    InsertQuery,
    SelectQuery,
    catalog_read,
    cleanup_cron_script,
    notify_statement,
)
from taskiq_postgresql.core.sql.identifier import Identifier
from taskiq_postgresql.core.stores.messages import MessageStore
from taskiq_postgresql.core.stores.results import (
    CleanupRun,
    ResultStore,
    result_store,
)
from taskiq_postgresql.core.stores.schedules import ScheduleStore
from taskiq_postgresql.core.stores.schema import SchemaStore, schema_store
from taskiq_postgresql.exceptions import ResultIsMissingError
from taskiq_postgresql.migrations import catalog_tables
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from taskiq_postgresql.result_backend import Table as ResultTable
from taskiq_postgresql.scheduler_source import Table as ScheduleTable
from tests.helpers import UNUSED_DSN, build_component
from tests.unit.fake_port import FakePort, catalog_text

if TYPE_CHECKING:
    from taskiq_postgresql.core.port.protocol import Row
    from taskiq_postgresql.core.sql import Statement
    from taskiq_postgresql.migrations import ComponentKind

DSN = "postgresql://postgres@localhost:5432/postgres"
OTHER_DSN = "postgresql://postgres@localhost:5432/other"

# What the fake connection answers to an insert, and a query timeout to hand over.
INSERTED_ID = 7
QUERY_TIMEOUT = 12.5


def _schema_store(
    kind: ComponentKind,
    held: list[FakePort],
) -> tuple[SchemaStore, Any]:
    """
    Return the schema store of a component of ``kind`` over ``held[0]``, and its table.

    ``held[0]`` is read at each use, as a component reads its driver, so a test
    replaces it to swap the driver.
    """
    component = build_component(kind)
    schema = SchemaStore(
        kind,
        schema_store(component).declaration,
        lambda: held[0],
        dsn=DSN,
    )
    return schema, component.columns


def _message_store(
    held: Optional[list[FakePort]] = None,
) -> tuple[MessageStore, FakePort, MessageTable]:
    held = [FakePort()] if held is None else held
    schema, columns = _schema_store("broker", held)
    return MessageStore(schema, columns), held[0], columns


def _answers(port: FakePort, answers: list[Optional[dict[str, Any]]]) -> None:
    """Make the fake connection answer from ``answers``, one per fetch."""
    remaining = list(answers)

    def answer(statement: Statement, params: tuple[object, ...]) -> list[Row]:
        found = remaining.pop(0)
        return [] if found is None else [found]

    port.connection_.answer = answer


async def _starts_and_closes(
    store: Any,
    port: FakePort,
    kind: str,
) -> None:
    """Bind, start and close ``store``, and check what each step did."""
    schema = store.schema.schema
    port.connection_.rows = [{"catalog": catalog_text(schema, len(schema.steps))}]

    store.bind(OTHER_DSN)
    await store.start()
    await store.close()

    assert store.link.dsn == OTHER_DSN
    assert store.schema.kind == kind
    # A start that does not migrate reads the catalog once, on a handle opened
    # for the string the store was bound to, and the close gives it back.
    assert port.acquired == [OTHER_DSN]
    assert port.connection_.calls == [
        (catalog_read(catalog_tables([schema])).text, ()),
    ]
    assert port.connection_.kinds == ["fetch"]
    assert port.handle.releases == [None]
    assert port.events[-1] == "pool.closed"


@pytest.mark.anyio
async def test_a_message_is_inserted_with_its_channel_and_its_delay() -> None:
    store, port, columns = _message_store()
    port.connection_.rows = [{"id": INSERTED_ID}]
    message = BrokerMessage(
        task_id="task-1",
        task_name="tests:work",
        message=b"payload",
        labels={"a": "b"},
    )
    insert = InsertQuery(store.schema.declaration.table).statement(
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

    inserted = await store.insert(message, "MixedChannel", 2.5)

    assert inserted == INSERTED_ID
    # The labels are bound as the JSON text the adapters send.
    assert port.connection_.calls == [
        (
            insert.text,
            ("task-1", "tests:work", b"payload", '{"a":"b"}', "MixedChannel", 2.5),
        ),
    ]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_a_notify_sends_the_folded_channel_and_the_id_as_text() -> None:
    store, port, _ = _message_store()
    with warnings.catch_warnings():
        # A mixed-case channel warns; the fold is what the call carries.
        warnings.simplefilter("ignore")
        channel = Identifier.parse("MixedChannel", what="channel name")

    await store.notify(channel, 7)

    assert port.connection_.calls == [
        (notify_statement().text, ("mixedchannel", "7")),
    ]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
async def test_a_due_claim_runs_the_claim_query_on_the_raw_channel() -> None:
    store, port, columns = _message_store()
    port.connection_.rows = [{"message": b"claimed"}]
    claim_columns = ClaimColumns(channel=columns.channel, not_before=columns.not_before)
    query = ClaimDueQuery(store.schema.declaration.table).make_query(
        columns.primary_key,
        claim_columns,
        [columns.message],
    )

    row = await store.claim_due("MixedChannel")

    assert row == {"message": b"claimed"}
    assert port.connection_.calls == [(query, ("MixedChannel",))]
    assert port.connection_.kinds == ["fetch"]
    assert store.claim_due_statement.text == query


@pytest.mark.anyio
async def test_a_claim_by_id_runs_the_claim_query_with_the_id() -> None:
    store, port, columns = _message_store()
    claim_columns = ClaimColumns(channel=columns.channel, not_before=columns.not_before)
    query = ClaimByIdQuery(store.schema.declaration.table).make_query(
        columns.primary_key,
        claim_columns,
        [columns.message],
    )

    row = await store.claim_by_id("MixedChannel", 42)

    assert row is None
    assert port.connection_.calls == [(query, ("MixedChannel", 42))]
    assert port.connection_.kinds == ["fetch"]
    assert store.claim_by_id_statement.text == query


def test_configure_sets_the_query_timeout_on_the_driver() -> None:
    store, _, _ = _message_store()
    assert store.link.query_timeout is None

    store.configure(QUERY_TIMEOUT)

    assert store.link.query_timeout == QUERY_TIMEOUT


@pytest.mark.anyio
async def test_a_message_store_binds_starts_and_closes_its_schema_store() -> None:
    store, port, _ = _message_store()

    await _starts_and_closes(store, port, "broker")


def test_a_message_store_follows_a_driver_that_was_swapped() -> None:
    held = [FakePort()]
    store, port, _ = _message_store(held)
    other = FakePort()

    assert store.driver is port

    held[0] = other

    assert store.driver is other
    assert store.schema.driver is other


def _result_store(
    held: Optional[list[FakePort]] = None,
) -> tuple[ResultStore, FakePort, ResultTable]:
    held = [FakePort()] if held is None else held
    schema, columns = _schema_store("result_backend", held)
    return ResultStore(schema, columns), held[0], columns


@pytest.mark.anyio
async def test_a_result_is_upserted_by_task_id() -> None:
    store, port, columns = _result_store()
    key = columns.primary_key
    upsert = InsertOrUpdateQuery(store.schema.declaration.table).statement(
        [key, columns.result],
        None,
        [key],
        on_conflict_update_columns=[columns.result, columns.updated_at],
    )

    await store.set("task-1", b"data")

    assert port.connection_.calls == [(upsert.text, ("task-1", b"data"))]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
@pytest.mark.parametrize("ready", [True, False])
async def test_a_result_is_ready_when_the_driver_says_it_exists(ready: bool) -> None:
    store, port, columns = _result_store()
    port.connection_.rows = [{"?column?": 1}] if ready else []
    declaration = store.schema.declaration
    exists = ExistsQuery(declaration.table).statement(
        declaration.primary_key,
        [columns.result],
    )

    assert await store.exists("task-1") is ready

    # A row that holds only progress has no result: it does not count.
    assert port.connection_.calls == [(exists.text, ("task-1",))]
    assert "result IS NOT NULL" in exists.text
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_a_result_is_selected_by_task_id() -> None:
    store, port, columns = _result_store()
    port.connection_.rows = [{"result": b"data"}, {"result": b"other"}]
    select = SelectQuery(store.schema.declaration.table).statement(
        [columns.result],
        [columns.primary_key],
        [columns.result],
    )

    assert await store.get("task-1") == b"data"

    assert port.connection_.calls == [(select.text, ("task-1",))]
    assert "result IS NOT NULL" in select.text
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_a_missing_result_raises_with_the_task_id() -> None:
    store, port, columns = _result_store()
    select = SelectQuery(store.schema.declaration.table).statement(
        [columns.result],
        [columns.primary_key],
        [columns.result],
    )

    with pytest.raises(ResultIsMissingError) as raised:
        await store.get("task-1")

    assert str(raised.value) == "Cannot find record with task_id = task-1 in PostgreSQL"
    assert port.connection_.calls == [(select.text, ("task-1",))]
    assert "result IS NOT NULL" in select.text


@pytest.mark.anyio
async def test_progress_is_upserted_by_task_id_in_its_own_column() -> None:
    store, port, columns = _result_store()
    key = columns.primary_key
    upsert = InsertOrUpdateQuery(store.schema.declaration.table).statement(
        [key, columns.progress],
        None,
        [key],
        on_conflict_update_columns=[columns.progress, columns.updated_at],
    )

    await store.set_progress("task-1", b'{"state":"STARTED"}')

    # It names the progress column and not the result column, so the upsert
    # leaves a result already stored alone, and a result's upsert leaves the
    # progress alone.
    assert port.connection_.calls == [(upsert.text, ("task-1", b'{"state":"STARTED"}'))]
    assert "SET progress = EXCLUDED.progress" in upsert.text
    assert "result" not in upsert.text.replace("taskiq_results", "")
    assert columns.progress.name == "progress"
    assert columns.progress.nullable


@pytest.mark.anyio
async def test_progress_is_selected_by_task_id() -> None:
    store, port, columns = _result_store()
    port.connection_.rows = [{"progress": b'{"state":"STARTED"}'}]
    select = SelectQuery(store.schema.declaration.table).statement(
        [columns.progress],
        [columns.primary_key],
    )

    assert await store.get_progress("task-1") == b'{"state":"STARTED"}'

    assert port.connection_.calls == [(select.text, ("task-1",))]
    # No readiness check: a row with progress and no result has progress.
    assert "IS NOT NULL" not in select.text
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
@pytest.mark.parametrize("returned", [[], [{"progress": None}]])
async def test_there_is_no_progress_without_a_row_or_with_a_null(
    returned: list[dict[str, Any]],
) -> None:
    store, port, _ = _result_store()
    port.connection_.rows = returned

    assert await store.get_progress("task-1") is None


@pytest.mark.anyio
@pytest.mark.parametrize("returned", [memoryview(b"{}"), bytearray(b"{}"), b"{}"])
async def test_progress_comes_back_as_bytes_whatever_the_driver_returns(
    returned: Any,
) -> None:
    store, port, _ = _result_store()
    port.connection_.rows = [{"progress": returned}]

    found = await store.get_progress("task-1")

    assert type(found) is bytes
    assert found == b"{}"


@pytest.mark.anyio
async def test_a_result_is_deleted_by_task_id() -> None:
    store, port, columns = _result_store()
    delete = DeleteQuery(store.schema.declaration.table).statement(columns.primary_key)

    await store.delete("task-1")

    assert port.connection_.calls == [(delete.text, ("task-1",))]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
@pytest.mark.parametrize("to_date", [None, datetime(2026, 2, 1, tzinfo=timezone.utc)])
async def test_results_are_deleted_by_date_with_both_bounds_as_given(
    to_date: Optional[datetime],
) -> None:
    store, port, _ = _result_store()
    declaration = store.schema.declaration
    delete = DeleteByDateQuery(declaration.table).statement(declaration.created_at)
    from_date = datetime(2026, 1, 1, tzinfo=timezone.utc)

    await store.delete_by_date(from_date, to_date)

    assert port.connection_.calls == [(delete.text, (from_date, to_date))]
    assert port.connection_.kinds == ["execute"]


def test_a_result_store_builds_the_cleanup_statement_over_its_columns() -> None:
    store, _, columns = _result_store()

    expected = CleanupQuery(store.schema.declaration.table).statement(
        columns.primary_key,
        columns.updated_at,
    )

    assert store.cleanup_statement == expected


@pytest.mark.anyio
async def test_a_cleanup_runs_the_statement_with_the_lock_and_the_limits() -> None:
    store, port, _ = _result_store()
    _answers(port, [{"taken": True, "deleted": 2}])

    deleted = await store.cleanup(90, 5)

    assert deleted == 2  # noqa: PLR2004
    # The seconds travel as a float, the table name folded, as the lock's key.
    assert port.connection_.calls == [
        (
            store.cleanup_statement.text,
            (CLEANUP_LOCK_NAMESPACE, "taskiq_results", 90.0, 5),
        ),
    ]
    assert type(port.connection_.calls[0][1][2]) is float
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_a_cleanup_goes_on_while_each_batch_is_full_and_sums_them() -> None:
    store, port, _ = _result_store()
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


@pytest.mark.anyio
async def test_a_cleanup_stops_after_a_short_batch() -> None:
    store, port, _ = _result_store()
    _answers(port, [{"taken": True, "deleted": 2}])

    assert await store.cleanup(60.0, 3) == 2  # noqa: PLR2004
    assert len(port.connection_.calls) == 1


@pytest.mark.anyio
async def test_a_cleanup_whose_lock_is_held_deletes_nothing_and_stops() -> None:
    store, port, _ = _result_store()
    _answers(port, [{"taken": False, "deleted": 0}])

    assert await store.cleanup(60.0, 3) == 0
    assert len(port.connection_.calls) == 1


@pytest.mark.anyio
async def test_a_cleanup_keeps_what_it_deleted_when_the_lock_is_lost_midway() -> None:
    store, port, _ = _result_store()
    _answers(
        port,
        [{"taken": True, "deleted": 3}, {"taken": False, "deleted": 0}],
    )

    assert await store.cleanup(60.0, 3) == 3  # noqa: PLR2004
    assert len(port.connection_.calls) == 2  # noqa: PLR2004


@pytest.mark.anyio
async def test_a_cleanup_run_says_the_lock_was_held() -> None:
    store, port, _ = _result_store()
    _answers(port, [{"taken": False, "deleted": 0}])

    assert await store.cleanup_run(60.0, 3) == CleanupRun(0, True)


@pytest.mark.anyio
async def test_a_cleanup_run_keeps_the_batches_before_a_held_lock() -> None:
    store, port, _ = _result_store()
    _answers(
        port,
        [{"taken": True, "deleted": 3}, {"taken": False, "deleted": 0}],
    )

    assert await store.cleanup_run(60.0, 3) == CleanupRun(3, True)


@pytest.mark.anyio
async def test_a_cleanup_run_that_ends_on_a_short_batch_held_no_lock() -> None:
    store, port, _ = _result_store()
    _answers(port, [{"taken": True, "deleted": 2}])

    assert await store.cleanup_run(60.0, 3) == CleanupRun(2, False)


@pytest.mark.anyio
async def test_a_cleanup_run_that_gets_no_row_held_no_lock() -> None:
    store, port, _ = _result_store()
    _answers(port, [{"taken": True, "deleted": 3}, None])

    assert await store.cleanup_run(60.0, 3) == CleanupRun(3, False)


@pytest.mark.anyio
async def test_the_count_runs_the_count_statement_with_the_age_as_a_float() -> None:
    store, port, columns = _result_store()
    _answers(port, [{"due": 4}])
    count = CleanupCountQuery(store.schema.declaration.table).statement(
        columns.updated_at,
    )

    assert await store.count_older(90) == 4  # noqa: PLR2004
    assert store.count_statement == count
    assert port.connection_.calls == [(count.text, (90.0,))]
    assert type(port.connection_.calls[0][1][0]) is float
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.parametrize(
    ("job_name", "database"),
    [
        pytest.param(None, None, id="default-job"),
        pytest.param("taskiq_cleanup_orders", None, id="named-job"),
        pytest.param(None, "billing", id="in-database"),
        pytest.param("taskiq_cleanup_orders", "billing", id="named-in-database"),
    ],
)
def test_the_store_renders_the_cron_script_of_its_table(
    job_name: Optional[str],
    database: Optional[str],
) -> None:
    store, _, columns = _result_store()

    script = store.cron_script(
        90,
        5,
        "*/5 * * * *",
        job_name=job_name,
        database=database,
    )

    assert script == cleanup_cron_script(
        store.schema.declaration.table,
        columns.primary_key,
        columns.updated_at,
        seconds=90,
        batch_size=5,
        schedule="*/5 * * * *",
        job_name=job_name,
        database=database,
    )


def test_result_store_is_the_store_of_the_backend() -> None:
    backend = PostgresqlResultBackend(dsn=UNUSED_DSN)

    assert result_store(backend) is backend._store


@pytest.mark.anyio
async def test_a_result_store_binds_starts_and_closes_its_schema_store() -> None:
    store, port, _ = _result_store()

    await _starts_and_closes(store, port, "result_backend")


def test_a_result_store_follows_a_driver_that_was_swapped() -> None:
    held = [FakePort()]
    store, port, _ = _result_store(held)
    other = FakePort()

    assert store.driver is port

    held[0] = other

    assert store.driver is other
    assert store.schema.driver is other


def _schedule_store(
    held: Optional[list[FakePort]] = None,
) -> tuple[ScheduleStore, FakePort, ScheduleTable]:
    held = [FakePort()] if held is None else held
    schema, columns = _schema_store("scheduler_source", held)
    return ScheduleStore(schema, columns), held[0], columns


@pytest.mark.anyio
async def test_the_schedules_are_selected_by_id_and_schedule() -> None:
    store, port, columns = _schedule_store()
    port.connection_.rows = [{"id": "schedule-1", "schedule": "{}"}]
    select = SelectQuery(store.schema.declaration.table).statement(
        [columns.primary_key, columns.schedule],
    )

    rows = await store.rows()

    assert rows == [{"id": "schedule-1", "schedule": "{}"}]
    assert port.connection_.calls == [(select.text, ())]
    # The schedules have no null check: the statement has no condition at all.
    assert "WHERE" not in select.text
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_a_schedule_is_inserted_without_returning() -> None:
    store, port, columns = _schedule_store()
    insert = InsertQuery(store.schema.declaration.table).statement(
        [columns.primary_key, columns.task_name, columns.schedule],
    )

    await store.add("schedule-1", "tests:work", '{"cron": "* * * * *"}')

    assert port.connection_.calls == [
        (insert.text, ("schedule-1", "tests:work", '{"cron": "* * * * *"}')),
    ]
    assert "RETURNING" not in insert.text
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
async def test_a_schedule_is_deleted_by_id() -> None:
    store, port, columns = _schedule_store()
    delete = DeleteQuery(store.schema.declaration.table).statement(columns.primary_key)

    await store.delete("schedule-1")

    assert port.connection_.calls == [(delete.text, ("schedule-1",))]
    assert port.connection_.kinds == ["execute"]


@pytest.mark.anyio
async def test_a_schedule_store_binds_starts_and_closes_its_schema_store() -> None:
    store, port, _ = _schedule_store()

    await _starts_and_closes(store, port, "scheduler_source")


def test_a_schedule_store_follows_a_driver_that_was_swapped() -> None:
    held = [FakePort()]
    store, port, _ = _schedule_store(held)
    other = FakePort()

    assert store.driver is port

    held[0] = other

    assert store.driver is other
    assert store.schema.driver is other
