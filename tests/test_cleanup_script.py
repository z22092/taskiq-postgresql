"""
The cleanup script against a real PostgreSQL.

The script is the cleanup statement with its four values written as literals,
the form a ``pg_cron`` job receives. Run on the server it must delete the same
rows, and take the same lock, as the statement the backend runs with binds.

``pg_cron`` is not installed in the test image. The calls it schedules the
script with are checked against stand-ins that return their arguments, in a
database of their own: they prove what the server reads out of the quoting, not
what ``pg_cron`` does with it.
"""

import random
import string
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
from tests.helpers import (
    create_database,
    drop_and_shutdown,
    drop_database,
    fetch_on_server,
    in_database,
    run_sql,
)
from tests.test_result_ttl import TTL, a_result, backdate, rows_left

pytestmark = pytest.mark.anyio

Backend = PostgresqlResultBackend[Any]

HOUR = 3600.0
PRIMARY_KEY = PrimaryKeyColumn("task_id", "UUID")
BATCH = 2
SCHEDULE = "*/5 * * * *"

# Stand-ins for the two functions of ``pg_cron``: each returns the arguments it
# got, in order, so a test reads back what the server made of the literals.
CRON_STUBS = (
    "CREATE SCHEMA cron",
    (
        "CREATE FUNCTION cron.schedule(job_name text, schedule text, command text)"
        " RETURNS text[] LANGUAGE sql AS $$ SELECT ARRAY[$1, $2, $3] $$"
    ),
    (
        "CREATE FUNCTION cron.schedule_in_database("
        "job_name text, schedule text, command text, database text)"
        " RETURNS text[] LANGUAGE sql AS $$ SELECT ARRAY[$1, $2, $3, $4] $$"
    ),
)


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


@pytest.fixture
async def stubbed_dsn(postgresql_dsn: str) -> AsyncGenerator[str, None]:
    """DSN of a database with stand-ins for ``cron.schedule``, dropped after."""
    name = "cron_" + "".join(random.choices(string.ascii_lowercase, k=10))
    await create_database(postgresql_dsn, name)
    try:
        dsn = in_database(postgresql_dsn, name)
        for statement in CRON_STUBS:
            await fetch_on_server(dsn, statement)
        yield dsn
    finally:
        await drop_database(postgresql_dsn, name)


@pytest.fixture
async def stubbed_backend(
    stubbed_dsn: str,
    postgres_table: str,
    driver: str,
) -> AsyncGenerator[Backend, None]:
    """A started backend with a ttl and no timer, in the database of the stubs."""
    result_backend: Backend = PostgresqlResultBackend(
        dsn=stubbed_dsn,
        table_name=postgres_table,
        driver=driver,
        run_migrations=True,
        result_ttl=TTL,
        cleanup_interval=None,
    )
    await result_backend.startup()
    yield result_backend
    await result_backend.shutdown()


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


async def test_the_cron_script_hands_cron_schedule_the_script_text(
    stubbed_backend: Backend,
    stubbed_dsn: str,
    postgres_table: str,
) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        cleanup_cron_script,
    )

    task_ids = await seed_by_age(
        stubbed_backend,
        stubbed_dsn,
        postgres_table,
        (5, 4, 3, 2, 0),
    )
    script = cleanup_cron_script(
        postgres_table,
        PRIMARY_KEY,
        UpdatedAtColumn(),
        seconds=TTL,
        batch_size=BATCH,
        schedule=SCHEDULE,
    )

    ((arguments,),) = await fetch_on_server(stubbed_dsn, script.text)

    # The server reads the three literals as the three values the builder was
    # given, the command being exactly the cleanup script.
    command = the_script(postgres_table, batch_size=BATCH)
    assert list(arguments) == [
        f"taskiq_postgresql.cleanup.{postgres_table}",
        SCHEDULE,
        command,
    ]
    # And that command, as a job would run it, deletes the oldest batch.
    rows = await fetch_on_server(stubbed_dsn, arguments[2])

    assert [tuple(row) for row in rows] == [(True, BATCH)]
    assert await ready(stubbed_backend, task_ids) == [False, False, True, True, True]


async def test_the_cron_script_hands_cron_schedule_in_database_the_script_text(
    stubbed_backend: Backend,
    stubbed_dsn: str,
    postgres_table: str,
) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        cleanup_cron_script,
    )

    # A database name with a quote and a space: it takes the doubled quote of
    # the literal, and must come back as typed.
    database = "O'Brien db"
    script = cleanup_cron_script(
        postgres_table,
        PRIMARY_KEY,
        UpdatedAtColumn(),
        seconds=TTL,
        batch_size=BATCH,
        schedule=SCHEDULE,
        job_name="taskiq_cleanup_orders",
        database=database,
    )

    ((arguments,),) = await fetch_on_server(stubbed_dsn, script.text)

    assert list(arguments) == [
        "taskiq_cleanup_orders",
        SCHEDULE,
        the_script(postgres_table, batch_size=BATCH),
        database,
    ]


async def test_a_dollar_in_the_table_name_reaches_cron_schedule_whole(
    stubbed_dsn: str,
) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        cleanup_cron_script,
        cleanup_script,
    )

    # No table is needed: the stand-in only reads the arguments back, and a
    # name with ``$$`` would end a dollar-quoted command early.
    table = "jobs$$x"
    script = cleanup_cron_script(
        table,
        PRIMARY_KEY,
        UpdatedAtColumn(),
        seconds=TTL,
        batch_size=BATCH,
        schedule=SCHEDULE,
    )

    ((arguments,),) = await fetch_on_server(stubbed_dsn, script.text)

    command = cleanup_script(
        table,
        PRIMARY_KEY,
        UpdatedAtColumn(),
        seconds=TTL,
        batch_size=BATCH,
    ).text
    assert list(arguments) == [f"taskiq_postgresql.cleanup.{table}", SCHEDULE, command]
