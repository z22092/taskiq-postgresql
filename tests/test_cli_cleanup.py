"""
``taskiq postgresql cleanup``, against a real PostgreSQL and once per driver.

Each test names the application in a module written for it and runs the
command in process, as ``tests/test_cli.py`` does for ``migrate``. A row is
aged on the server instead of waited for, so the clock the age is read from is
the server's. The modes that need no server are in
``tests/unit/test_cli_cleanup.py``.
"""

from __future__ import annotations

import asyncio
import sys
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Iterator
from urllib.parse import urlsplit

import asyncpg
import pytest
from taskiq import TaskiqResult

from taskiq_postgresql import PostgresqlResultBackend
from tests.helpers import (
    closed_local_port,
    fetch_on_server,
    importable_modules,
    pool_is_open,
    with_netloc,
)
from tests.test_cli import run_in_process
from tests.unit.test_cli_cleanup import app_source

PROG = "taskiq postgresql"
OLD = 2 * 3600.0
MakeApp = Callable[..., str]
Cleanup = Callable[..., tuple[int, str, str]]


def a_result() -> TaskiqResult[str]:
    """The result of a task."""
    return TaskiqResult(
        is_err=False,
        log=None,
        return_value="done",
        execution_time=0.1,
    )


async def seed(dsn: str, driver: str, table: str, *, old: int, new: int) -> None:
    """
    Create the table and write ``old`` rows two hours old and ``new`` current ones.

    A backend with ``run_migrations=True`` creates the table with every step,
    the way an application does before the command runs.
    """
    backend: PostgresqlResultBackend[str] = PostgresqlResultBackend(
        dsn=dsn,
        table_name=table,
        driver=driver,
        run_migrations=True,
    )
    await backend.startup()
    try:
        old_ids = [uuid.uuid4() for _ in range(old)]
        new_ids = [uuid.uuid4() for _ in range(new)]
        for task_id in (*old_ids, *new_ids):
            await backend.set_result(str(task_id), a_result())
        for task_id in old_ids:
            await fetch_on_server(
                dsn,
                f"UPDATE {table} SET updated_at = NOW() - make_interval(secs => $2)"  # noqa: S608
                " WHERE task_id = $1",
                task_id,
                OLD,
            )
    finally:
        await backend.shutdown()


def rows_left(dsn: str, table: str) -> int:
    """Count the rows of ``table``."""
    ((count,),) = asyncio.run(fetch_on_server(dsn, f"SELECT count(*) FROM {table}"))  # noqa: S608
    return count


@contextmanager
def lock_held(dsn: str, table: str) -> Iterator[None]:
    """
    Hold the cleanup lock of ``table`` on a session of its own.

    The session lives on a loop of its own, which nothing runs while the
    command makes its own.
    """
    loop = asyncio.new_event_loop()
    holder = loop.run_until_complete(asyncpg.connect(dsn))
    try:
        loop.run_until_complete(
            holder.execute(
                "SELECT pg_advisory_lock(hashtext('taskiq_postgresql.cleanup'),"
                " hashtext($1))",
                table,
            ),
        )
        yield
    finally:
        loop.run_until_complete(holder.close())
        loop.close()


@pytest.fixture
def table(postgresql_dsn: str, postgres_table: str) -> Iterator[str]:
    """A table name for the test, dropped after it."""
    yield postgres_table
    asyncio.run(
        fetch_on_server(postgresql_dsn, f"DROP TABLE IF EXISTS {postgres_table}"),
    )


@pytest.fixture
def make_app(
    driver: str,
    postgresql_dsn: str,
    table: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[MakeApp]:
    """Write an application on the test's table and driver; return its module."""
    monkeypatch.setenv("POSTGRESQL_URL", postgresql_dsn)
    monkeypatch.setenv("APP_DRIVER", driver)
    with importable_modules(tmp_path, monkeypatch) as write:
        yield lambda **options: write(app_source(table=table, **options))


@pytest.fixture
def cleanup(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> Cleanup:
    """Run ``taskiq postgresql cleanup`` on a module's broker, in process."""

    def run(module: str, *args: str) -> tuple[int, str, str]:
        return run_in_process(
            ["cleanup", f"{module}:broker", *args, "--app-dir", str(tmp_path)],
            capsys,
        )

    return run


def test_cleanup_deletes_the_old_results_and_says_how_many(
    make_app: MakeApp,
    cleanup: Cleanup,
    postgresql_dsn: str,
    driver: str,
    table: str,
) -> None:
    asyncio.run(seed(postgresql_dsn, driver, table, old=3, new=2))
    module = make_app(result_ttl="3600")

    code, out, err = cleanup(module)

    assert (code, out) == (0, "")
    assert err == f"{PROG}: {table}: deleted 3 results older than 3600.0 seconds\n"
    assert rows_left(postgresql_dsn, table) == 2  # noqa: PLR2004


def test_cleanup_flags_override_the_age_and_the_batch_of_the_backend(
    make_app: MakeApp,
    cleanup: Cleanup,
    postgresql_dsn: str,
    driver: str,
    table: str,
) -> None:
    asyncio.run(seed(postgresql_dsn, driver, table, old=3, new=1))
    # The backend would keep a row for a day, in batches of 1000.
    module = make_app(result_ttl="86400")

    code, out, err = cleanup(module, "--older-than", "3600", "--batch-size", "1")

    assert (code, out) == (0, "")
    assert f"{PROG}: {table}: deleted 3 results older than 3600.0 seconds\n" in err
    # One batch of one row at a time: the loop ran until a batch came back
    # short, and the row of today stayed.
    assert rows_left(postgresql_dsn, table) == 1


def test_cleanup_dry_run_counts_and_deletes_nothing(
    make_app: MakeApp,
    cleanup: Cleanup,
    postgresql_dsn: str,
    driver: str,
    table: str,
) -> None:
    asyncio.run(seed(postgresql_dsn, driver, table, old=3, new=1))
    module = make_app(result_ttl="3600")

    code, out, err = cleanup(module, "--dry-run", "--batch-size", "2")

    assert (code, out) == (0, "")
    assert err == (
        f"{PROG}: {table}: dry run: 3 results are older than 3600.0 seconds "
        "(2 batches of up to 2); nothing was deleted\n"
    )
    assert rows_left(postgresql_dsn, table) == 4  # noqa: PLR2004


def test_cleanup_below_result_ttl_warns_and_deletes(
    make_app: MakeApp,
    cleanup: Cleanup,
    postgresql_dsn: str,
    driver: str,
    table: str,
) -> None:
    asyncio.run(seed(postgresql_dsn, driver, table, old=2, new=1))
    module = make_app(result_ttl="86400")

    code, out, err = cleanup(module, "--older-than", "3600")

    assert (code, out) == (0, "")
    assert (
        f"{PROG}: warning: {table}: --older-than 3600.0 is below result_ttl "
        "(86400.0 seconds)"
    ) in err
    assert f"{PROG}: {table}: deleted 2 results older than 3600.0 seconds\n" in err
    assert rows_left(postgresql_dsn, table) == 1


def test_cleanup_while_another_session_holds_the_lock_exits_0_and_says_so(
    make_app: MakeApp,
    cleanup: Cleanup,
    postgresql_dsn: str,
    driver: str,
    table: str,
) -> None:
    asyncio.run(seed(postgresql_dsn, driver, table, old=2, new=1))
    module = make_app(result_ttl="3600")

    with lock_held(postgresql_dsn, table):
        code, out, err = cleanup(module)

        assert rows_left(postgresql_dsn, table) == 3  # noqa: PLR2004

    assert (code, out) == (0, "")
    assert f"{PROG}: {table}: deleted 0 results older than 3600.0 seconds\n" in err
    assert (
        f"{PROG}: {table}: another session held the cleanup lock, so this run "
        "stopped there; run it again for the rest\n"
    ) in err
    # Once the lock is free the command deletes the rows and says nothing of a
    # lock. A new module, so the run starts from a backend nothing used.
    code, out, err = cleanup(make_app(result_ttl="3600"))

    assert (code, out) == (0, "")
    assert err == f"{PROG}: {table}: deleted 2 results older than 3600.0 seconds\n"
    assert rows_left(postgresql_dsn, table) == 1


@pytest.mark.parametrize("flags", [[], ["--dry-run"]], ids=["run", "dry-run"])
def test_cleanup_closes_the_pool_it_opened(
    flags: list[str],
    make_app: MakeApp,
    cleanup: Cleanup,
    postgresql_dsn: str,
    driver: str,
    table: str,
) -> None:
    asyncio.run(seed(postgresql_dsn, driver, table, old=1, new=0))
    module = make_app(result_ttl="3600")

    code, out, err = cleanup(module, *flags)

    # The line says the command reached the table, so the pool was in use.
    assert err.startswith(f"{PROG}: {table}: ")
    assert (code, out) == (0, "")
    assert not pool_is_open(sys.modules[module].result_backend)


def test_cleanup_before_step_3_fails_with_1(
    make_app: MakeApp,
    cleanup: Cleanup,
    postgresql_dsn: str,
    table: str,
) -> None:
    # A table of steps 1 and 2: no updated_at, which the command reads. It
    # migrates nothing, so the server's error is the answer.
    asyncio.run(
        fetch_on_server(
            postgresql_dsn,
            f"CREATE TABLE {table} (task_id UUID NOT NULL PRIMARY KEY, "
            "result BYTEA, progress BYTEA, "
            "created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW())",
        ),
    )
    module = make_app(result_ttl="3600")

    code, out, err = cleanup(module)

    assert (code, out) == (1, "")
    assert err.startswith(f"{PROG}: error: ")
    assert "updated_at" in err
    assert (urlsplit(postgresql_dsn).password or "\0") not in err


def test_cleanup_fails_with_1_when_the_database_is_unreachable(
    make_app: MakeApp,
    cleanup: Cleanup,
    postgresql_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parts = urlsplit(postgresql_dsn)
    monkeypatch.setenv(
        "POSTGRESQL_URL",
        with_netloc(
            parts,
            password=parts.password,
            address=f"127.0.0.1:{closed_local_port()}",
        ).geturl(),
    )
    module = make_app(result_ttl="3600")

    code, out, err = cleanup(module)

    assert (code, out) == (1, "")
    assert err.startswith(f"{PROG}: error: DatabaseConnectionError: ")
    assert (parts.password or "\0") not in err
