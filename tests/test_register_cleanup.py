"""
``register_cleanup`` against a real PostgreSQL.

The broker is taskiq's in-memory one: it runs a kicked task in this process
and stores its result through the PostgreSQL backend under test. The test
never starts or stops the broker, so the backend, which the fixture owns, is
started once.
"""

import uuid
from collections.abc import AsyncGenerator
from typing import Any

import pytest
from taskiq import InMemoryBroker, TaskiqScheduler
from taskiq.schedule_sources import LabelScheduleSource

from taskiq_postgresql.result_backend import PostgresqlResultBackend
from tests.helpers import drop_and_shutdown
from tests.test_result_ttl import (
    OLD,
    TTL,
    a_result,
    backdate,
    rows_left,
    wait_until,
)

pytestmark = pytest.mark.anyio

Backend = PostgresqlResultBackend[Any]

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


def register(broker: InMemoryBroker, **options: Any) -> Any:
    """Call ``register_cleanup``, imported late so the file collects without it."""
    from taskiq_postgresql.cleanup import register_cleanup  # noqa: PLC0415

    return register_cleanup(broker, **options)


async def seed(backend: Backend, dsn: str, table: str) -> tuple[str, str]:
    """Write one result that is two hours old and one that is current."""
    old, new = str(uuid.uuid4()), str(uuid.uuid4())
    await backend.set_result(old, a_result())
    await backend.set_result(new, a_result())
    await backdate(dsn, table, old, OLD)
    return old, new


async def test_a_kicked_task_deletes_the_old_rows_and_returns_their_count(
    backend: Backend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    broker = InMemoryBroker().with_result_backend(backend)
    task = register(broker, cron="* * * * *")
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
    register(broker, cron="* * * * *")
    source = LabelScheduleSource(broker)
    await source.startup()
    (schedule,) = await source.get_schedules()
    old, new = await seed(backend, postgresql_dsn, postgres_table)

    # What `taskiq scheduler` does when the cron matches, without the minute.
    await TaskiqScheduler(broker, [source]).on_ready(source, schedule)

    async def only_the_new_row_and_the_count_are_left() -> bool:
        # Two rows are left before the cleanup runs too (the old one and the
        # fresh one), so the old row must be gone as well: the count then holds
        # the fresh row and the result of the cleanup task, written last.
        return (
            not await backend.is_result_ready(old)
            and await rows_left(postgresql_dsn, postgres_table) == 2  # noqa: PLR2004
        )

    assert await wait_until(only_the_new_row_and_the_count_are_left, WAIT)
    assert not await backend.is_result_ready(old)
    assert await backend.is_result_ready(new)


async def test_a_kicked_task_leaves_a_young_table_alone(
    backend: Backend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    broker = InMemoryBroker().with_result_backend(backend)
    task = register(broker, cron="* * * * *", task_name="app:purge")
    new = str(uuid.uuid4())
    await backend.set_result(new, a_result())

    result = await (await task.kiq()).wait_result(timeout=WAIT)

    assert result.return_value == 0
    assert await backend.is_result_ready(new)
    # The fresh row and the result of the cleanup task.
    assert await rows_left(postgresql_dsn, postgres_table) == 2  # noqa: PLR2004
