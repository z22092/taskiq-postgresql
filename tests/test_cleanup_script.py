"""
The cleanup script against a real PostgreSQL.

The script is the cleanup statement with its four values written as literals,
the form a ``pg_cron`` job receives. Run on the server it must delete the same
rows, and take the same lock, as the statement the backend runs with binds.
"""

import uuid
from collections.abc import AsyncGenerator
from typing import Any

import asyncpg
import pytest

from taskiq_postgresql.core.sql.catalog import (
    CLEANUP_LOCK_NAMESPACE,
    CleanupQuery,
    PrimaryKeyColumn,
    UpdatedAtColumn,
)
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from tests.helpers import drop_and_shutdown, fetch_on_server, run_sql
from tests.test_result_ttl import TTL, a_result, backdate, rows_left

pytestmark = pytest.mark.anyio

Backend = PostgresqlResultBackend[Any]

HOUR = 3600.0
PRIMARY_KEY = PrimaryKeyColumn("task_id", "UUID")
BATCH = 2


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


async def seed_by_age(
    backend: Backend,
    dsn: str,
    table: str,
    hours: tuple[int, ...],
) -> list[str]:
    """Write one result per age in ``hours``, in that order, and return the ids."""
    task_ids = [str(uuid.uuid4()) for _ in hours]
    for task_id, age in zip(task_ids, hours, strict=True):
        await backend.set_result(task_id, a_result())
        await backdate(dsn, table, task_id, age * HOUR)
    return task_ids


def the_script(table: str, *, batch_size: int) -> str:
    """The cleanup script for ``table`` with the backend's ttl, as text."""
    from taskiq_postgresql.core.sql.catalog import cleanup_script  # noqa: PLC0415

    return cleanup_script(
        table,
        PRIMARY_KEY,
        UpdatedAtColumn(),
        seconds=TTL,
        batch_size=batch_size,
    ).text


async def ready(backend: Backend, task_ids: list[str]) -> list[bool]:
    """Tell which of ``task_ids`` still have a row."""
    return [await backend.is_result_ready(task_id) for task_id in task_ids]


async def test_the_script_deletes_the_oldest_batch_as_the_statement_does(
    backend: Backend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    # Oldest first; the last one is current and stays.
    task_ids = await seed_by_age(
        backend,
        postgresql_dsn,
        postgres_table,
        (5, 4, 3, 2, 0),
    )

    rows = await fetch_on_server(
        postgresql_dsn,
        the_script(postgres_table, batch_size=BATCH),
    )

    assert [tuple(row) for row in rows] == [(True, BATCH)]
    assert await ready(backend, task_ids) == [False, False, True, True, True]

    # The statement, bound with the same values, takes the next two.
    statement = CleanupQuery(postgres_table).statement(PRIMARY_KEY, UpdatedAtColumn())
    bound = await run_sql(
        backend,
        statement.text,
        CLEANUP_LOCK_NAMESPACE,
        postgres_table,
        TTL,
        BATCH,
    )

    assert [(row["taken"], row["deleted"]) for row in bound] == [(True, BATCH)]
    assert await ready(backend, task_ids) == [False, False, False, False, True]


async def test_the_script_takes_the_lock_the_statement_takes(
    backend: Backend,
    postgresql_dsn: str,
    postgres_table: str,
) -> None:
    await seed_by_age(backend, postgresql_dsn, postgres_table, (3, 2, 0))
    script = the_script(postgres_table, batch_size=BATCH)
    holder = await asyncpg.connect(postgresql_dsn)
    try:
        await holder.execute(
            "SELECT pg_advisory_lock(hashtext('taskiq_postgresql.cleanup'),"
            " hashtext($1))",
            postgres_table,
        )

        rows = await fetch_on_server(postgresql_dsn, script)

        assert [tuple(row) for row in rows] == [(False, 0)]
        assert await rows_left(postgresql_dsn, postgres_table) == 3  # noqa: PLR2004
    finally:
        await holder.close()

    rows = await fetch_on_server(postgresql_dsn, script)

    assert [tuple(row) for row in rows] == [(True, 2)]
