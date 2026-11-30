"""
A startup that fails leaves nothing open: no pool, no LISTEN connection, no task.

The component is told nothing but the error, and its caller may never call
``shutdown()`` after it, so ``startup()`` closes what it opened before it
raises. Real PostgreSQL, once per driver.
"""

import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncGenerator, Callable
from typing import Any
from urllib.parse import urlsplit

import pytest

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.exceptions import SchemaNotReadyError
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from taskiq_postgresql.scheduler_source import PostgresqlSchedulerSource
from tests.helpers import (
    address_of,
    assert_exited_cleanly,
    close_component,
    closed_local_port,
    fetch_on_server,
    with_netloc,
)

pytestmark = pytest.mark.anyio

# Seconds a process that started a component on a refused port gets to end.
EXIT_LIMIT = 20.0
# Seconds the psycopg pool waits for a connection before it gives up, which is
# how long its startup takes to fail on a refused port (30 s by default).
POOL_TIMEOUT = 2.0

REFUSED_PORT_SCRIPT = """
import asyncio
import os
import sys

from taskiq_postgresql.result_backend import PostgresqlResultBackend


async def main() -> None:
    backend = PostgresqlResultBackend(
        dsn=os.environ["REFUSED_DSN"],
        table_name="never_created",
        driver=sys.argv[1],
        **({"timeout": float(sys.argv[2])} if sys.argv[1] == "psycopg" else {}),
    )
    try:
        await backend.startup()
    except Exception as error:
        print(type(error).__name__)


asyncio.run(main())
"""

Component = Any
Make = Callable[..., Component]


def make_broker(dsn: str, table: str, driver: str, **options: Any) -> Component:
    """A broker on ``table``."""
    return PostgresqlBroker(
        dsn=dsn,
        channel_name=f"{table}_channel",
        table_name=table,
        driver=driver,
        **options,
    )


def make_result_backend(dsn: str, table: str, driver: str, **options: Any) -> Component:
    """A result backend on ``table``."""
    return PostgresqlResultBackend(
        dsn=dsn,
        table_name=table,
        driver=driver,
        **options,
    )


def make_scheduler_source(
    dsn: str,
    table: str,
    driver: str,
    **options: Any,
) -> Component:
    """A scheduler source on ``table``."""
    return PostgresqlSchedulerSource(
        dsn=dsn,
        table_name=table,
        driver=driver,
        **options,
    )


COMPONENTS = pytest.mark.parametrize(
    "make",
    [make_broker, make_result_backend, make_scheduler_source],
    ids=["broker", "result-backend", "scheduler-source"],
)


@pytest.fixture
async def closing() -> AsyncGenerator[list[Component], None]:
    """Components to close after the test, so a failing test leaks nothing."""
    components: list[Component] = []
    yield components
    for component in components:
        await close_component(component)


@COMPONENTS
async def test_a_failed_startup_leaves_no_pool(
    make: Make,
    postgresql_dsn: str,
    postgres_table: str,
    driver: str,
    closing: list[Component],
) -> None:
    component = make(postgresql_dsn, postgres_table, driver, run_migrations=False)
    closing.append(component)
    before = asyncio.all_tasks()

    with pytest.raises(SchemaNotReadyError):
        await component.startup()

    assert component.driver.pool is None
    # A set difference, not a name filter: any task the startup left behind.
    assert asyncio.all_tasks() - before == set()


@COMPONENTS
async def test_shutdown_after_a_failed_startup_does_not_raise(
    make: Make,
    postgresql_dsn: str,
    postgres_table: str,
    driver: str,
    closing: list[Component],
) -> None:
    """Guard: closing what a failed startup already closed does nothing."""
    component = make(postgresql_dsn, postgres_table, driver, run_migrations=False)
    closing.append(component)

    with pytest.raises(SchemaNotReadyError):
        await component.startup()
    await component.shutdown()

    assert component.driver.pool is None


async def test_a_pool_that_opens_runs_tasks_the_check_can_see(
    postgresql_dsn: str,
    postgres_table: str,
    closing: list[Component],
) -> None:
    """Control for the task check above: it must see tasks when there are some."""
    # The psycopg pool runs a scheduler and workers as asyncio tasks, which
    # asyncpg's and psqlpy's pools do not, so only this driver can show it.
    backend = make_result_backend(
        postgresql_dsn,
        postgres_table,
        "psycopg",
        run_migrations=True,
    )
    closing.append(backend)
    before = asyncio.all_tasks()

    await backend.startup()
    opened = asyncio.all_tasks() - before
    async with backend.driver, backend.driver.connection() as connection:
        await connection.execute(f"DROP TABLE {postgres_table}")
    await backend.shutdown()

    assert opened
    assert asyncio.all_tasks() - before == set()


async def test_a_failed_listen_start_leaves_no_pool_and_no_listen_connection(
    postgresql_dsn: str,
    postgres_table: str,
    driver: str,
    closing: list[Component],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = make_broker(postgresql_dsn, postgres_table, driver, run_migrations=True)
    closing.append(broker)
    error = RuntimeError("listen failed")
    opened_listen = broker.listen_driver.on_startup

    async def listen_then_fail() -> None:
        # The real start first, so a LISTEN connection is open when it fails.
        await opened_listen()
        # Control for the check below: the LISTEN connection is really open here.
        assert broker.listen_driver.connection is not None
        raise error

    monkeypatch.setattr(broker.listen_driver, "on_startup", listen_then_fail)
    try:
        with pytest.raises(RuntimeError) as raised:
            await broker.startup()
        assert raised.value is error
        assert broker.driver.pool is None
        assert getattr(broker.listen_driver, "connection", None) is None
    finally:
        # run_migrations=True created the table.
        await fetch_on_server(postgresql_dsn, f"DROP TABLE {postgres_table}")


def refused_dsn(postgresql_dsn: str) -> str:
    """The session DSN with its address replaced by a port nothing listens on."""
    parts = urlsplit(postgresql_dsn)
    return with_netloc(
        parts,
        password=parts.password,
        address=f"127.0.0.1:{closed_local_port()}",
    ).geturl()


def test_a_process_that_fails_to_start_a_component_still_exits(
    postgresql_dsn: str,
    driver: str,
) -> None:
    environment = {**os.environ, "REFUSED_DSN": refused_dsn(postgresql_dsn)}
    # The address stays out of the assertions' messages: only the type is printed.
    assert address_of(urlsplit(environment["REFUSED_DSN"])).startswith("127.0.0.1:")

    script = subprocess.run(  # noqa: S603
        [sys.executable, "-c", REFUSED_PORT_SCRIPT, driver, str(POOL_TIMEOUT)],
        env=environment,
        capture_output=True,
        text=True,
        timeout=EXIT_LIMIT,
        check=False,
    )

    assert_exited_cleanly(script, driver)
    assert script.stdout.strip() == "DatabaseConnectionError", script.stderr[-500:]
