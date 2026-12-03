"""
Deleting results older than ``result_ttl``, against a real PostgreSQL.

A result row is as old as its last write. Each test backdates a row on the
server instead of waiting, so the clock the age is read from is the server's.
"""

import asyncio
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import timedelta
from typing import Any

import asyncpg
import pytest
from taskiq import TaskiqResult
from taskiq.depends.progress_tracker import TaskProgress, TaskState

from taskiq_postgresql.result_backend import PostgresqlResultBackend
from tests.helpers import drop_and_shutdown, fetch_on_server, run_sql

pytestmark = pytest.mark.anyio

Backend = PostgresqlResultBackend[Any]
MakeBackend = Callable[..., Awaitable[Backend]]

TTL = 3600.0
OLD = 2 * 3600.0


@pytest.fixture
async def make_backend(
    postgresql_dsn: str,
    postgres_table: str,
    driver: str,
) -> AsyncGenerator[MakeBackend, None]:
    """
    Build and start result backends on the test's table, with options.

    The first backend owns the table: it is dropped, and every backend shut
    down, after the test.
    """
    started: list[Backend] = []

    async def make(**options: Any) -> Backend:
        backend: Backend = PostgresqlResultBackend(
            dsn=postgresql_dsn,
            table_name=postgres_table,
            driver=driver,
            run_migrations=True,
            **options,
        )
        await backend.startup()
        started.append(backend)
        return backend

    yield make
    if started:
        first, *others = started
        for backend in others:
            await backend.shutdown()
        await drop_and_shutdown(first, postgres_table)


def a_result() -> TaskiqResult[Any]:
    """The result of a task."""
    return TaskiqResult(
        is_err=False,
        log=None,
        return_value="done",
        execution_time=0.1,
    )


def reported() -> TaskProgress[Any]:
    """A report of a task that has started."""
    return TaskProgress(state=TaskState.STARTED, meta={"done": 1})


async def backdate(dsn: str, table: str, task_id: str, seconds: float) -> None:
    """Make the row of ``task_id`` look ``seconds`` old, by the server's clock."""
    await fetch_on_server(
        dsn,
        f"UPDATE {table} SET updated_at = NOW() - make_interval(secs => $2)"  # noqa: S608
        " WHERE task_id = $1",
        uuid.UUID(task_id),
        seconds,
    )


async def updated_at(dsn: str, table: str, task_id: str) -> Any:
    """Return the ``updated_at`` of the row of ``task_id``."""
    ((row,),) = await fetch_on_server(
        dsn,
        f"SELECT updated_at FROM {table} WHERE task_id = $1",  # noqa: S608
        uuid.UUID(task_id),
    )
    return row


async def rows_left(dsn: str, table: str) -> int:
    """Count the rows of ``table``."""
    ((count,),) = await fetch_on_server(dsn, f"SELECT count(*) FROM {table}")  # noqa: S608
    return count


async def seed(
    backend: Backend,
    dsn: str,
    table: str,
    old: int,
    new: int,
) -> tuple[list[str], list[str]]:
    """Write ``old`` rows that are two hours old and ``new`` that are current."""
    old_ids = [str(uuid.uuid4()) for _ in range(old)]
    new_ids = [str(uuid.uuid4()) for _ in range(new)]
    for task_id in (*old_ids, *new_ids):
        await backend.set_result(task_id, a_result())
    for task_id in old_ids:
        await backend.set_progress(task_id, reported())
        await backdate(dsn, table, task_id, OLD)
    return old_ids, new_ids


async def wait_until(condition: Callable[[], Awaitable[bool]], seconds: float) -> bool:
    """Poll ``condition`` until it is true or ``seconds`` pass."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if await condition():
            return True
        await asyncio.sleep(0.05)
    return await condition()


async def test_an_old_row_goes_and_a_new_one_stays(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(result_ttl=TTL, cleanup_interval=None)
    (old,), (new,) = await seed(backend, postgresql_dsn, postgres_table, 1, 1)

    deleted = await backend.cleanup()

    assert deleted == 1
    assert not await backend.is_result_ready(old)
    assert await backend.is_result_ready(new)
    assert await rows_left(postgresql_dsn, postgres_table) == 1


async def test_a_timedelta_ttl_measures_the_same_age(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(
        result_ttl=timedelta(hours=1),
        cleanup_interval=None,
    )
    await seed(backend, postgresql_dsn, postgres_table, 2, 1)

    assert await backend.cleanup() == 2  # noqa: PLR2004
    assert await rows_left(postgresql_dsn, postgres_table) == 1


async def test_a_row_with_only_progress_goes_the_same_way(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(result_ttl=TTL, cleanup_interval=None)
    old, new = str(uuid.uuid4()), str(uuid.uuid4())
    await backend.set_progress(old, reported())
    await backend.set_progress(new, reported())
    await backdate(postgresql_dsn, postgres_table, old, OLD)

    assert await backend.cleanup() == 1
    assert await backend.get_progress(old) is None
    assert await backend.get_progress(new) is not None


async def test_nothing_is_deleted_when_every_row_is_new(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(result_ttl=TTL, cleanup_interval=None)
    await seed(backend, postgresql_dsn, postgres_table, 0, 3)

    assert await backend.cleanup() == 0
    assert await rows_left(postgresql_dsn, postgres_table) == 3  # noqa: PLR2004


@pytest.mark.parametrize(
    ("old", "batch_size"),
    [(7, 3), (6, 3), (2, 5), (1, 1)],
    ids=["partial-last-batch", "exact-batches", "one-short-batch", "one-by-one"],
)
async def test_the_batch_size_bounds_each_delete_and_the_total_is_every_old_row(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
    old: int,
    batch_size: int,
) -> None:
    backend = await make_backend(
        result_ttl=TTL,
        cleanup_interval=None,
        cleanup_batch_size=batch_size,
    )
    _, new_ids = await seed(backend, postgresql_dsn, postgres_table, old, 2)

    deleted = await backend.cleanup()

    assert deleted == old
    assert await rows_left(postgresql_dsn, postgres_table) == len(new_ids)


async def test_one_statement_deletes_at_most_one_batch(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(result_ttl=TTL, cleanup_interval=None)
    await seed(backend, postgresql_dsn, postgres_table, 5, 0)
    store = backend._store

    rows = await run_sql(
        backend,
        store.cleanup_statement.text,
        "taskiq_postgresql.cleanup",
        postgres_table,
        TTL,
        2,
    )

    assert rows == [{"taken": True, "deleted": 2}]
    assert await rows_left(postgresql_dsn, postgres_table) == 3  # noqa: PLR2004


async def test_two_cleanups_at_once_delete_each_row_once(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    first = await make_backend(
        result_ttl=TTL,
        cleanup_interval=None,
        cleanup_batch_size=2,
    )
    second = await make_backend(
        result_ttl=TTL,
        cleanup_interval=None,
        cleanup_batch_size=2,
    )
    await seed(first, postgresql_dsn, postgres_table, 9, 3)

    counts = await asyncio.gather(first.cleanup(), second.cleanup())

    assert sum(counts) == 9  # noqa: PLR2004
    assert await rows_left(postgresql_dsn, postgres_table) == 3  # noqa: PLR2004


async def test_a_cleanup_while_another_session_holds_the_lock_deletes_nothing(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(result_ttl=TTL, cleanup_interval=None)
    await seed(backend, postgresql_dsn, postgres_table, 2, 1)
    holder = await asyncpg.connect(postgresql_dsn)
    try:
        await holder.execute(
            "SELECT pg_advisory_lock(hashtext('taskiq_postgresql.cleanup'),"
            " hashtext($1))",
            postgres_table,
        )

        assert await backend.cleanup() == 0
        assert await rows_left(postgresql_dsn, postgres_table) == 3  # noqa: PLR2004
    finally:
        await holder.close()

    assert await backend.cleanup() == 2  # noqa: PLR2004


async def test_the_lock_of_another_table_does_not_stop_this_one(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(result_ttl=TTL, cleanup_interval=None)
    await seed(backend, postgresql_dsn, postgres_table, 1, 0)
    holder = await asyncpg.connect(postgresql_dsn)
    try:
        await holder.execute(
            "SELECT pg_advisory_lock(hashtext('taskiq_postgresql.cleanup'),"
            " hashtext($1))",
            f"{postgres_table}_other",
        )

        assert await backend.cleanup() == 1
    finally:
        await holder.close()


async def test_a_cleanup_without_a_ttl_is_refused_and_deletes_nothing(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend()
    await seed(backend, postgresql_dsn, postgres_table, 1, 0)

    with pytest.raises(ValueError, match="result_ttl"):
        await backend.cleanup()

    assert await rows_left(postgresql_dsn, postgres_table) == 1


async def test_a_new_result_renews_the_clock(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(result_ttl=TTL, cleanup_interval=None)
    (task_id,), _ = await seed(backend, postgresql_dsn, postgres_table, 1, 0)
    before = await updated_at(postgresql_dsn, postgres_table, task_id)

    await backend.set_result(task_id, a_result())

    assert await updated_at(postgresql_dsn, postgres_table, task_id) > before
    assert await backend.cleanup() == 0
    assert await backend.is_result_ready(task_id)


async def test_a_new_progress_report_renews_the_clock(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(result_ttl=TTL, cleanup_interval=None)
    (task_id,), _ = await seed(backend, postgresql_dsn, postgres_table, 1, 0)
    before = await updated_at(postgresql_dsn, postgres_table, task_id)

    await backend.set_progress(task_id, reported())

    assert await updated_at(postgresql_dsn, postgres_table, task_id) > before
    assert await backend.cleanup() == 0


async def test_a_new_row_is_stamped_at_once(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    backend = await make_backend(result_ttl=TTL, cleanup_interval=None)
    task_id = str(uuid.uuid4())

    await backend.set_progress(task_id, reported())

    ((seconds,),) = await fetch_on_server(
        postgresql_dsn,
        f"SELECT extract(epoch FROM NOW() - updated_at) FROM {postgres_table}"  # noqa: S608
        " WHERE task_id = $1",
        uuid.UUID(task_id),
    )
    assert 0 <= seconds < 60  # noqa: PLR2004


async def test_the_timer_deletes_an_old_row_with_no_call_to_cleanup(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    owner = await make_backend()
    old_ids, new_ids = await seed(owner, postgresql_dsn, postgres_table, 3, 1)

    timed = await make_backend(result_ttl=TTL, cleanup_interval=0.2)

    async def old_rows_are_gone() -> bool:
        return await rows_left(postgresql_dsn, postgres_table) == len(new_ids)

    assert await wait_until(old_rows_are_gone, 15)
    assert await timed.is_result_ready(new_ids[0])
    assert not await timed.is_result_ready(old_ids[0])
    assert timed._cleanup_task is not None
    assert not timed._cleanup_task.done()

    task = timed._cleanup_task
    await timed.shutdown()

    assert task.done()
    assert timed._cleanup_task is None


async def test_a_second_startup_starts_no_second_timer(
    make_backend: MakeBackend,
) -> None:
    timed = await make_backend(result_ttl=TTL, cleanup_interval=3600)
    task = timed._cleanup_task
    assert task is not None

    await timed.startup()

    assert timed._cleanup_task is task


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"result_ttl": TTL},
        {"result_ttl": TTL, "cleanup_interval": None},
        {"cleanup_interval": 60},
    ],
    ids=["defaults", "ttl-only-is-timed", "no-interval", "interval-without-ttl"],
)
async def test_the_timer_runs_only_with_a_ttl_and_an_interval(
    make_backend: MakeBackend,
    options: dict[str, Any],
) -> None:
    backend = await make_backend(**options)

    timed = (
        "result_ttl" in options and options.get("cleanup_interval", 3600) is not None
    )
    assert (backend._cleanup_task is not None) is timed


async def test_shutdown_leaves_no_task_and_the_backend_can_start_again(
    make_backend: MakeBackend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    owner = await make_backend()
    timed = await make_backend(result_ttl=TTL, cleanup_interval=3600)
    task = timed._cleanup_task
    assert task is not None

    await timed.shutdown()

    assert task.done()
    assert timed._cleanup_task is None
    assert [t for t in asyncio.all_tasks() if t is task] == []
    old_ids, _ = await seed(owner, postgresql_dsn, postgres_table, 1, 0)
    assert await rows_left(postgresql_dsn, postgres_table) == len(old_ids)


async def test_the_cleanup_lock_is_not_the_migration_lock(
    postgresql_dsn: str,
) -> None:
    ((different,),) = await fetch_on_server(
        postgresql_dsn,
        "SELECT hashtext('taskiq_postgresql') <> hashtext('taskiq_postgresql.cleanup')",
    )

    assert different is True
