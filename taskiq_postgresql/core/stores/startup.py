"""
The startup flow of a table.

``start_store`` checks or migrates the table of a store on the driver port,
through a connection of the store's handle. With the component's kind, one
read-only catalog query, compared with the table's description
(``plan_migration``), tells what the table lacks. A start that migrates skips
the lock and the DDL when no step is pending; one that does not migrate refuses
to start without the table or one of its columns. Both log what only slows the
component down or needs a person.

One flow (``start_store``) and one list of steps (``_run_steps``) serve every
table, so a step added to a table later runs with no other change.

``taskiq_postgresql.migrations`` is imported inside the functions that use it:
the components import the stores, and importing a component must not load the
migration code or a driver.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Optional

from taskiq_postgresql.core.port.codec import binds, rows
from taskiq_postgresql.core.sql import Statement
from taskiq_postgresql.core.sql.catalog import (
    CreateIndexQuery,
    CreateTableQuery,
    MigrationLockQuery,
    catalog_read,
    declared_step_typed_script,
)
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.core.stores.port_calls import PortLink, fetch_first
from taskiq_postgresql.exceptions import HOW_TO_MIGRATE, SchemaNotReadyError

if TYPE_CHECKING:
    from taskiq_postgresql.core.port.protocol import Codec, Connection, Row
    from taskiq_postgresql.migrations import (
        PendingStep,
        SchemaProblem,
        TableSchema,
    )

logger = logging.getLogger(__name__)


async def start_store(
    link: PortLink,
    declaration: TableDeclaration,
    schema: TableSchema,
    *,
    run_migrations: bool,
) -> None:
    """
    Check the table of a store, or migrate it, on the driver port.

    The statements of the catalog go to a connection of the link's handle. The
    handle is opened when the flow first needs a connection: a start that checks
    nothing opens no pool.

    Args:
        link: The store's link to its driver: the handle and the deadlines.
        declaration: The table, as the component declares it.
        schema: Its description.
        run_migrations: Whether to create what the table lacks.

    Raises:
        SchemaNotReadyError: without ``run_migrations``, when the table or a
            column is missing, or a problem no step fixes keeps the component
            from working.
    """
    from taskiq_postgresql.migrations import (  # noqa: PLC0415
        catalog_state,
        plan_migration,
    )

    read = _catalog_statement(schema)
    if not run_migrations:
        # catalog_state refuses a missing row with its own error.
        state = catalog_state(_first_column(read, await fetch_first(link, read, [])))
        plan = plan_migration([schema], state)
        if not plan.is_ready:
            raise SchemaNotReadyError(schema.name, plan.pending, plan.problems)
        # Ready: a step still pending lacks indexes only.
        _warn(schema.name, plan.pending, plan.problems)
        return
    problems: Sequence[SchemaProblem] = ()
    handle, port = await link.port_handle()
    async with (
        handle.connection(timeout=link.port_lease_timeout) as lent,
        lent.transaction() as connection,
    ):
        found = rows(port, read, await connection.fetch(read, binds(port, read, ())))
        state = catalog_state(_first_column(read, found[0] if found else None))
        plan = plan_migration([schema], state)
        current, problems = plan.is_current, plan.problems
        if not current:
            await _run_steps(declaration, port, connection)
    # The DDL ran every pending step; IF NOT EXISTS skipped what no step fixes.
    _warn(declaration.table.configured, (), problems)


async def _run_steps(
    declaration: TableDeclaration,
    port: Codec,
    connection: Connection,
) -> None:
    # The one place that runs a table's steps: a step a release adds to the
    # declaration runs here with no other change.
    table = declaration.table
    lock = MigrationLockQuery(table)
    # A concurrent startup waits here for the commit; its IF NOT EXISTS then
    # finds the objects instead of failing on a duplicate catalog entry.
    statement = lock.statement()
    await connection.execute(statement, binds(port, statement, lock.params()))
    await connection.run_script(
        CreateTableQuery(table, declaration.table_columns).script()
    )
    if declaration.index_columns is not None:
        await connection.run_script(
            CreateIndexQuery(table).script(declaration.index_columns)
        )
    # Last, one script per step in the order they are declared, so a table an
    # older release created gets them too. The statements are the ones the
    # migration description holds for the step (declared_step_statements).
    for step in declaration.steps:
        script = declared_step_typed_script(table, step)
        # A step that declares nothing has no statement to run.
        if script.text:
            await connection.run_script(script)


def _catalog_statement(schema: TableSchema) -> Statement:
    """Return the read-only catalog query of one table."""
    from taskiq_postgresql.migrations import catalog_tables  # noqa: PLC0415

    return catalog_read(catalog_tables([schema]))


def _first_column(statement: Statement, row: Optional[Row]) -> Any:
    """Return the first column of ``row``, or ``None`` when there is no row."""
    return None if row is None else row[statement.columns[0][0]]


def _warn(
    table: str,
    pending: Sequence[PendingStep],
    problems: Sequence[SchemaProblem],
) -> None:
    for item in pending:
        logger.warning(
            "taskiq-postgresql: %s: step %s has not fully run (%s); queries on "
            "the table can be slow until it has. %s",
            table,
            item.step.number,
            item.describe(),
            HOW_TO_MIGRATE,
        )
    for problem in problems:
        logger.warning("taskiq-postgresql: %s: %s", problem.code, problem.detail)
