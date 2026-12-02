"""
Every data operation of the three components, with the literal values it returns.

The expected values are the ones the components return today, on each driver.
Each test runs once per way the operation reaches the database: ``port`` is the
current way of the stores, and ``today`` pins the legacy query-driver way by
giving the driver instance its own ``select``. Both ways must give the same
values, so the assertions never follow a change of path.
"""

import asyncio
import json
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

import pytest
from taskiq import BrokerMessage, ScheduledTask, TaskiqResult
from taskiq.depends.progress_tracker import TaskProgress, TaskState

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.exceptions import ResultIsMissingError
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from taskiq_postgresql.scheduler_source import PostgresqlSchedulerSource
from tests.helpers import fetch_on_server, notified

pytestmark = pytest.mark.anyio

LONG_AGO = datetime(2000, 1, 1, tzinfo=timezone.utc)
LISTEN_WAIT = 10.0
EXECUTION_TIME = 1.5


@pytest.fixture(params=["port", "today"])
def path(request: pytest.FixtureRequest) -> str:
    """The way an operation reaches the database."""
    return request.param


def on_path(component: Any, path: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Make ``component`` use the way ``path`` names."""
    if path == "today":
        # An instance attribute that names the class's own method: the legacy
        # path, and a mark a store can read to know it was asked for.
        monkeypatch.setattr(component.driver, "select", component.driver.select)
        assert "select" in vars(component.driver)


def message(payload: bytes, **labels: str) -> BrokerMessage:
    """A broker message with a fresh task id and the given labels."""
    return BrokerMessage(
        task_id=uuid.uuid4().hex,
        task_name="characterized_task",
        message=payload,
        labels=labels,
    )


async def stored(
    broker: PostgresqlBroker,
) -> list[tuple[str, str, bytes, dict[str, Any]]]:
    """Read the broker's rows back from the server, oldest first."""
    query = (
        "SELECT task_id::text AS task_id, task_name, message, labels::text AS labels "  # noqa: S608
        f"FROM {broker.table_name} ORDER BY id"
    )
    rows = await fetch_on_server(broker.dsn, query)
    return [
        (
            row["task_id"],
            row["task_name"],
            bytes(row["message"]),
            json.loads(row["labels"]),
        )
        for row in rows
    ]


async def test_broker_kick__stores_the_message_and_notifies_its_id(
    broker: PostgresqlBroker,
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(broker, path, monkeypatch)
    sent = message(b"kicked", label="value")

    async with notified(broker.dsn, broker.channel_name) as notifications:
        await broker.kick(sent)

        assert await stored(broker) == [
            (
                str(uuid.UUID(sent.task_id)),
                "characterized_task",
                b"kicked",
                {"label": "value"},
            ),
        ]
        # The first row of a new table has id 1, and the NOTIFY carries it as text.
        payload = await asyncio.wait_for(notifications.get(), LISTEN_WAIT)
    assert payload == "1"


async def test_broker_kick__a_delayed_message_is_stored_without_a_notify(
    broker: PostgresqlBroker,
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(broker, path, monkeypatch)
    sent = message(b"later", delay="60")

    async with notified(broker.dsn, broker.channel_name) as notifications:
        await broker.kick(sent)

        assert [row[2:] for row in await stored(broker)] == [
            (b"later", {"delay": "60"}),
        ]
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(notifications.get(), 0.5)


async def test_broker_claim_by_id__returns_the_message_once(
    broker: PostgresqlBroker,
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(broker, path, monkeypatch)
    await broker.kick(message(b"by-id"))

    first = await broker._claim_notified(1)
    second = await broker._claim_notified(1)
    unknown = await broker._claim_notified(2)

    assert first is not None
    assert first.data == b"by-id"
    assert second is None
    assert unknown is None
    assert await stored(broker) == []


async def test_broker_claim_by_sweep__returns_due_messages_oldest_first(
    broker: PostgresqlBroker,
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(broker, path, monkeypatch)
    await broker.kick(message(b"first"))
    await broker.kick(message(b"second"))
    await broker.kick(message(b"not-yet", delay="60"))

    claimed: list[Optional[bytes]] = []
    for _ in range(3):
        swept = await broker._claim_due()
        claimed.append(None if swept is None else swept.data)

    assert claimed == [b"first", b"second", None]
    assert [row[2] for row in await stored(broker)] == [b"not-yet"]


def a_result() -> TaskiqResult[Any]:
    """The result every result-backend test stores."""
    return TaskiqResult(
        is_err=False,
        log=None,
        return_value={"answer": 42},
        execution_time=EXECUTION_TIME,
    )


async def test_result_backend_set_result__is_read_back_whole(
    result_backend: PostgresqlResultBackend[Any],
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(result_backend, path, monkeypatch)
    task_id = str(uuid.uuid4())

    assert await result_backend.is_result_ready(task_id) is False
    await result_backend.set_result(task_id, a_result())
    assert await result_backend.is_result_ready(task_id) is True
    read = await result_backend.get_result(task_id)

    assert read.is_err is False
    assert read.log is None
    assert read.return_value == {"answer": 42}
    assert read.execution_time == EXECUTION_TIME
    # keep_results defaults to True: the row is still there.
    assert await result_backend.is_result_ready(task_id) is True


async def test_result_backend_set_result__replaces_an_earlier_result(
    result_backend: PostgresqlResultBackend[Any],
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(result_backend, path, monkeypatch)
    task_id = str(uuid.uuid4())
    await result_backend.set_result(task_id, a_result())
    newer = TaskiqResult(
        is_err=True, log=None, return_value="newer", execution_time=2.0
    )

    await result_backend.set_result(task_id, newer)
    read = await result_backend.get_result(task_id)

    assert (read.is_err, read.return_value, read.execution_time) == (True, "newer", 2.0)


async def test_result_backend_get_result__raises_when_there_is_no_result(
    result_backend: PostgresqlResultBackend[Any],
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(result_backend, path, monkeypatch)
    task_id = str(uuid.uuid4())

    with pytest.raises(ResultIsMissingError) as raised:
        await result_backend.get_result(task_id)

    assert str(raised.value) == (
        f"Cannot find record with task_id = {task_id} in PostgreSQL"
    )


async def test_result_backend_get_result__deletes_the_row_without_keep_results(
    result_backend: PostgresqlResultBackend[Any],
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(result_backend, path, monkeypatch)
    monkeypatch.setattr(result_backend, "keep_results", False)
    task_id = str(uuid.uuid4())
    await result_backend.set_result(task_id, a_result())

    read = await result_backend.get_result(task_id)

    assert read.return_value == {"answer": 42}
    assert await result_backend.is_result_ready(task_id) is False


async def test_result_backend_progress__round_trips_and_is_not_a_result(
    result_backend: PostgresqlResultBackend[Any],
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(result_backend, path, monkeypatch)
    task_id = str(uuid.uuid4())
    assert await result_backend.get_progress(task_id) is None

    await result_backend.set_progress(
        task_id,
        TaskProgress(state=TaskState.STARTED, meta={"step": 1}),
    )
    progress = await result_backend.get_progress(task_id)
    await result_backend.set_progress(
        task_id,
        TaskProgress(state="DONE", meta={"step": 2}),
    )
    replaced = await result_backend.get_progress(task_id)

    assert progress is not None
    assert (progress.state, progress.meta) == ("STARTED", {"step": 1})
    assert replaced is not None
    assert (replaced.state, replaced.meta) == ("DONE", {"step": 2})
    assert await result_backend.is_result_ready(task_id) is False
    with pytest.raises(ResultIsMissingError):
        await result_backend.get_result(task_id)


async def test_result_backend_delete_by_date__honours_both_bounds(
    result_backend: PostgresqlResultBackend[Any],
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(result_backend, path, monkeypatch)
    task_id = str(uuid.uuid4())
    await result_backend.set_result(task_id, a_result())

    await result_backend.delete_by_date(LONG_AGO, LONG_AGO)
    kept = await result_backend.is_result_ready(task_id)
    await result_backend.delete_by_date(LONG_AGO)
    deleted = await result_backend.is_result_ready(task_id)

    assert (kept, deleted) == (True, False)


async def test_scheduler_source__adds_reads_and_deletes_a_schedule(
    scheduler_source: PostgresqlSchedulerSource,
    path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    on_path(scheduler_source, path, monkeypatch)
    schedule = ScheduledTask(
        task_name="characterized_task",
        labels={"env": "test"},
        schedule_id=uuid.uuid4().hex,
        args=["a", 1],
        kwargs={"key": "value"},
        cron="0 */6 * * *",
        cron_offset="UTC",
    )
    assert await scheduler_source.get_schedules() == []

    await scheduler_source.add_schedule(schedule)
    read = await scheduler_source.get_schedules()
    await scheduler_source.delete_schedule(schedule.schedule_id)
    after = await scheduler_source.get_schedules()

    assert len(read) == 1
    assert read[0].schedule_id == schedule.schedule_id
    assert read[0].task_name == "characterized_task"
    assert read[0].labels == {"env": "test"}
    assert read[0].args == ["a", 1]
    assert read[0].kwargs == {"key": "value"}
    assert read[0].cron == "0 */6 * * *"
    assert read[0].cron_offset == "UTC"
    assert after == []
