"""
``register_cleanup`` against a real PostgreSQL.

The broker is taskiq's in-memory one: it runs a kicked task in this process
and stores its result through the PostgreSQL backend under test. The test
never starts or stops the broker, so the backend, which the fixture owns, is
started once.
"""

import asyncio
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Any

import pytest
from taskiq import InMemoryBroker, TaskiqResult, TaskiqScheduler
from taskiq.schedule_sources import LabelScheduleSource

from taskiq_postgresql.result_backend import PostgresqlResultBackend
from tests.helpers import drop_and_shutdown, fetch_on_server

pytestmark = pytest.mark.anyio

Backend = PostgresqlResultBackend[Any]

TTL = 3600.0
OLD = 2 * 3600.0
WAIT = 10.0


@pytest.fixture
async def backend(
    postgresql_dsn: str,
    postgres_table: str,
    driver: str,
) -> AsyncGenerator[Backend, None]:
    """A started backend with a ttl and no timer, on the test's table."""
    result_backend: Backend = PostgresqlResultBackend(
        dsn=postgresql_dsn,
        table_name=postgres_table,
        driver=driver,
        run_migrations=True,
        result_ttl=TTL,
        cleanup_interval=None,
    )
    await result_backend.startup()
    yield result_backend
    await drop_and_shutdown(result_backend, postgres_table)


def register_cleanup(broker: InMemoryBroker, **options: Any) -> Any:
    """Call ``register_cleanup``, imported late so the file collects without it."""
    from taskiq_postgresql.cleanup import register_cleanup as register  # noqa: PLC0415

    return register(broker, **options)


def a_result() -> TaskiqResult[Any]:
    """The result of a task."""
    return TaskiqResult(
        is_err=False,
        log=None,
        return_value="done",
        execution_time=0.1,
    )


async def backdate(dsn: str, table: str, task_id: str, seconds: float) -> None:
    """Make the row of ``task_id`` look ``seconds`` old, by the server's clock."""
    await fetch_on_server(
        dsn,
        f"UPDATE {table} SET updated_at = NOW() - make_interval(secs => $2)"  # noqa: S608
        " WHERE task_id = $1",
        uuid.UUID(task_id),
        seconds,
    )


async def rows_left(dsn: str, table: str) -> int:
    """Count the rows of ``table``."""
    ((count,),) = await fetch_on_server(dsn, f"SELECT count(*) FROM {table}")  # noqa: S608
    return count


async def seed(backend: Backend, dsn: str, table: str) -> tuple[str, str]:
    """Write one result that is two hours old and one that is current."""
    old, new = str(uuid.uuid4()), str(uuid.uuid4())
    await backend.set_result(old, a_result())
    await backend.set_result(new, a_result())
    await backdate(dsn, table, old, OLD)
    return old, new


async def wait_until(condition: Callable[[], Awaitable[bool]], seconds: float) -> bool:
    """Poll ``condition`` until it is true or ``seconds`` pass."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if await condition():
            return True
        await asyncio.sleep(0.05)
    return await condition()


async def test_a_kicked_task_deletes_the_old_rows_and_returns_their_count(
    backend: Backend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    broker = InMemoryBroker().with_result_backend(backend)
    task = register_cleanup(broker, cron="* * * * *")
    old, new = await seed(backend, postgresql_dsn, postgres_table)

    kicked = await task.kiq()
    result = await kicked.wait_result(timeout=WAIT)

    assert result.return_value == 1
    assert not await backend.is_result_ready(old)
    assert await backend.is_result_ready(new)
    # The count is an ordinary result: it is stored, and it ages like any other.
    assert await backend.is_result_ready(kicked.task_id)


async def test_a_scheduler_tick_runs_the_cleanup_task(
    backend: Backend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    broker = InMemoryBroker().with_result_backend(backend)
    register_cleanup(broker, cron="* * * * *")
    source = LabelScheduleSource(broker)
    await source.startup()
    (schedule,) = await source.get_schedules()
    old, new = await seed(backend, postgresql_dsn, postgres_table)

    # What `taskiq scheduler` does when the cron matches, without the minute.
    await TaskiqScheduler(broker, [source]).on_ready(source, schedule)

    async def only_the_new_row_and_the_count_are_left() -> bool:
        # Two rows: the fresh one and the result of the cleanup task itself,
        # which is written last, so the table is quiet when this is true.
        return await rows_left(postgresql_dsn, postgres_table) == 2  # noqa: PLR2004

    assert await wait_until(only_the_new_row_and_the_count_are_left, WAIT)
    assert not await backend.is_result_ready(old)
    assert await backend.is_result_ready(new)


async def test_a_kicked_task_leaves_a_young_table_alone(
    backend: Backend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    broker = InMemoryBroker().with_result_backend(backend)
    task = register_cleanup(broker, cron="* * * * *", task_name="app:purge")
    new = str(uuid.uuid4())
    await backend.set_result(new, a_result())

    result = await (await task.kiq()).wait_result(timeout=WAIT)

    assert result.return_value == 0
    assert await backend.is_result_ready(new)
    # The fresh row and the result of the cleanup task.
    assert await rows_left(postgresql_dsn, postgres_table) == 2  # noqa: PLR2004
