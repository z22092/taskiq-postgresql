"""
Step 3 of the broker table: the lease columns of ADR 0009.

A broker table that an earlier release made (steps 1 and 2) gets
``attempts``, ``lease_token`` and ``dead_at`` from ``run_migrations=True``,
once and then never again, without a rewrite of the table. Rows already in
the table keep their data and get no claim and no lease. The broker sends and
claims as before: this release adds the columns but does not use them.
"""

from __future__ import annotations

import asyncio
import dataclasses
from typing import AsyncGenerator

import asyncpg
import pytest

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.migrations import (
    MigrationPlan,
    TableSchema,
    render_sql,
    table_schema,
)
from tests.helpers import close_component, fetch_on_server, plan_of, run_script

pytestmark = pytest.mark.anyio

LEASE_COLUMNS = [
    ("attempts", "integer", True, "0"),
    ("lease_token", "uuid", False, None),
    ("dead_at", "timestamp with time zone", False, None),
]


@pytest.fixture
async def table(
    postgresql_dsn: str,
    postgres_table: str,
) -> AsyncGenerator[str, None]:
    """The name of a broker table the test makes, dropped after it."""
    connection = await asyncpg.connect(postgresql_dsn)
    try:
        yield postgres_table
    finally:
        await connection.execute(f"DROP TABLE IF EXISTS {postgres_table}")
        await connection.close()


def schema_of(table: str) -> TableSchema:
    """The description of the broker table ``table``."""
    return table_schema("broker", table_name=table)


async def make_step_2_table(dsn: str, driver: str, table: str) -> None:
    """Make ``table`` as a release before step 3 left it, with one row in it."""
    schema = schema_of(table)
    older = dataclasses.replace(schema, steps=schema.steps[:2])
    await run_script(dsn, driver, render_sql([older]))
    await fetch_on_server(
        dsn,
        f"INSERT INTO {table} (task_id, task_name, message, labels, channel)"  # noqa: S608
        " VALUES (gen_random_uuid(), 'old_task', 'old', '{}', 'old_channel')",
    )


async def lease_columns(dsn: str, table: str) -> list[tuple[str, str, bool, object]]:
    """The lease columns of ``table``: name, type, NOT NULL and default."""
    rows = await fetch_on_server(
        dsn,
        "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod), a.attnotnull,"
        " pg_get_expr(d.adbin, d.adrelid)"
        " FROM pg_attribute a"
        " LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum"
        " WHERE a.attrelid = to_regclass($1) AND a.attnum > 0"
        " AND NOT a.attisdropped"
        " AND a.attname IN ('attempts', 'lease_token', 'dead_at')"
        " ORDER BY a.attnum",
        table,
    )
    return [(row[0], row[1], row[2], row[3]) for row in rows]


async def current_plan(dsn: str, table: str) -> MigrationPlan:
    """The plan for ``table``; ``plan_of`` runs its own loop, so in a thread."""
    return await asyncio.to_thread(plan_of, dsn, [schema_of(table)])


async def relfilenode(dsn: str, table: str) -> int:
    """The file that holds ``table``; a rewrite gives the table a new one."""
    (row,) = await fetch_on_server(
        dsn,
        "SELECT relfilenode::bigint FROM pg_class WHERE oid = to_regclass($1)",
        table,
    )
    return int(row[0])


async def start_migrating(dsn: str, table: str, driver: str) -> None:
    """Start, then stop, a broker on ``table`` that migrates."""
    broker = PostgresqlBroker(
        dsn=dsn,
        table_name=table,
        channel_name=f"{table}_channel",
        driver=driver,
        run_migrations=True,
    )
    try:
        await broker.startup()
    finally:
        await close_component(broker)


async def test_run_migrations_adds_step_3_to_a_step_2_table_once_without_a_rewrite(
    driver: str,
    postgresql_dsn: str,
    table: str,
) -> None:
    await make_step_2_table(postgresql_dsn, driver, table)
    before = await current_plan(postgresql_dsn, table)
    file_before = await relfilenode(postgresql_dsn, table)

    await start_migrating(postgresql_dsn, table, driver)
    after_first = await lease_columns(postgresql_dsn, table)
    # Twice: the second start finds nothing pending and runs no DDL.
    await start_migrating(postgresql_dsn, table, driver)

    assert [item.step.number for item in before.pending] == [3]
    assert after_first == LEASE_COLUMNS
    assert await lease_columns(postgresql_dsn, table) == LEASE_COLUMNS
    assert (await current_plan(postgresql_dsn, table)).is_current
    # A constant default is kept in the catalog: no row was written again.
    assert await relfilenode(postgresql_dsn, table) == file_before
    rows = await fetch_on_server(
        postgresql_dsn,
        f"SELECT task_name, channel, attempts, lease_token, dead_at FROM {table}",  # noqa: S608
    )
    assert [tuple(row.values()) for row in rows] == [
        ("old_task", "old_channel", 0, None, None),
    ]


async def test_the_generated_script_adds_step_3_and_runs_twice(
    driver: str,
    postgresql_dsn: str,
    table: str,
) -> None:
    await make_step_2_table(postgresql_dsn, driver, table)
    script = render_sql([schema_of(table)])

    await run_script(postgresql_dsn, driver, script)
    await run_script(postgresql_dsn, driver, script)

    assert await lease_columns(postgresql_dsn, table) == LEASE_COLUMNS
    assert (await current_plan(postgresql_dsn, table)).is_current


async def test_a_broker_on_a_step_3_table_sends_and_claims_as_before(
    driver: str,
    postgresql_dsn: str,
    table: str,
) -> None:
    await start_migrating(postgresql_dsn, table, driver)
    broker = PostgresqlBroker(
        dsn=postgresql_dsn,
        table_name=table,
        channel_name=f"{table}_channel",
        driver=driver,
    )
    try:
        await broker.startup()

        @broker.task
        async def noop() -> None: ...

        await noop.kiq()
        sent = await fetch_on_server(
            postgresql_dsn,
            f"SELECT attempts, lease_token, dead_at FROM {table}",  # noqa: S608
        )
        claimed = await broker._store.claim_due(broker.channel_name)
    finally:
        await close_component(broker)

    # A message sent now gets the defaults, and the claim is still the delete
    # of earlier releases: the new columns stay unused.
    assert [tuple(row.values()) for row in sent] == [(0, None, None)]
    assert claimed is not None
    assert await fetch_on_server(postgresql_dsn, f"SELECT id FROM {table}") == []  # noqa: S608
