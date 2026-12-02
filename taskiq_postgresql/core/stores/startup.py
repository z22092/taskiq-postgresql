"""
The startup flow of a table.

``start_store`` checks or migrates the table of a store on the driver port,
through a connection of the store's handle. ``start_table`` is the same flow
for a query driver's own primitives, a ``Session`` on one connection in one
transaction, and ``start_port`` for a facade that runs on the port; both go
with the facades. With the component's kind, one read-only catalog query,
compared with the table's description (``plan_migration``), tells what the
table lacks. A start that migrates skips the lock and the DDL when no step is
pending; one that does not migrate refuses to start without the table or one of
its columns. Both log what only slows the component down or needs a person.

Both paths run one flow (``_start``) and one list of steps (``_run_steps``);
what differs is only how a statement reaches the server (``_SessionRunner`` or
``_PortRunner``), so a step added to a table later runs on both with no other
change.

``taskiq_postgresql.migrations`` is imported inside the functions that use it:
the components import the stores, and importing a component must not load the
migration code or a driver; the drivers import this module, so it names none.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from functools import partial
from typing import TYPE_CHECKING, Any, NamedTuple, Optional, Protocol

from taskiq_postgresql.core.port.codec import binds, rows
from taskiq_postgresql.core.port.facade import PortFacade
from taskiq_postgresql.core.sql import Script, Statement
from taskiq_postgresql.core.sql.catalog import (
    CreateIndexQuery,
    CreateTableQuery,
    MigrationLockQuery,
    RelationsExistQuery,
    catalog_read,
    declared_step_typed_script,
)
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.core.stores.port_calls import Lender, fetch_first
from taskiq_postgresql.exceptions import HOW_TO_MIGRATE, SchemaNotReadyError

if TYPE_CHECKING:
    from taskiq_postgresql.abc.driver import QueryDriver
    from taskiq_postgresql.core.port.protocol import Codec, Connection, Row
    from taskiq_postgresql.migrations import (
        PendingStep,
        SchemaProblem,
        TableSchema,
    )

logger = logging.getLogger(__name__)


class Session(NamedTuple):
    """
    One pooled connection in one transaction, as a driver lends it to migrate.

    Attributes:
        fetch_value: Runs a query with its values bound to ``$1``, ``$2``,
            ...; returns the first column of its first row, or ``None``.
        execute: Runs a statement with its values bound; without values, a
            script of several statements.
    """

    fetch_value: Callable[..., Awaitable[Any]]
    execute: Callable[..., Awaitable[Any]]


async def start_table(
    declaration: TableDeclaration,
    schema: Optional[TableSchema],
    *,
    run_migrations: bool,
    fetch_value: Callable[[str], Awaitable[Any]],
    session: Callable[[], AbstractAsyncContextManager[Session]],
) -> None:
    """
    Check the table of ``declaration``, or migrate it.

    Without ``run_migrations`` it reads the catalog through ``fetch_value``,
    on the driver's own pool, and runs no DDL.

    Args:
        declaration: The table, as the component declares it.
        schema: Its description, or ``None`` when no component owns the
            driver, which then only probes its relations.
        run_migrations: Whether to create what the table lacks.
        fetch_value: Runs a catalog query on the driver's own pool.
        session: Opens the driver's pool, borrows a connection and starts a
            transaction on it, for a driver that migrates.

    Raises:
        SchemaNotReadyError: without ``run_migrations``, when the table or a
            column is missing, or a problem no step fixes keeps the component
            from working.
    """
    await _start(
        declaration,
        schema,
        run_migrations=run_migrations,
        flow=_SessionFlow(fetch_value, session),
    )


async def start_store(
    lender: Lender,
    declaration: TableDeclaration,
    schema: TableSchema,
    *,
    run_migrations: bool,
) -> None:
    """
    Check the table of a store, or migrate it, on the driver port.

    The statements of the catalog go to a connection of the lender's handle.
    The handle is opened when the flow first needs a connection.

    Args:
        lender: The store's link to its driver: the handle and the deadlines.
        declaration: The table, as the component declares it.
        schema: Its description.
        run_migrations: Whether to create what the table lacks.

    Raises:
        SchemaNotReadyError: without ``run_migrations``, when the table or a
            column is missing, or a problem no step fixes keeps the component
            from working.
    """
    await _start(
        declaration,
        schema,
        run_migrations=run_migrations,
        flow=_PortFlow(lender),
    )


async def start_port(facade: QueryDriver) -> None:
    """
    Check the table of ``facade``, or migrate it, on the driver port.

    The same flow as ``start_table``, with the statements of the catalog sent
    to a connection of the facade's handle. The handle is opened when the
    flow first needs a connection: a driver that no component owns and that
    does not migrate has nothing to check and opens none.

    Args:
        facade: The query driver of a component, on the port.

    Raises:
        SchemaNotReadyError: without ``run_migrations``, when the table or a
            column is missing, or a problem no step fixes keeps the component
            from working.
        TypeError: if ``facade`` does not run on the port.
    """
    if not isinstance(facade, PortFacade):
        msg = f"{type(facade).__name__} is not a facade on the driver port"
        raise TypeError(msg)
    await _start(
        TableDeclaration.of_driver(facade),
        described_table(facade),
        run_migrations=facade.run_migrations,
        flow=_PortFlow(facade),
    )


async def start_driver(
    driver: QueryDriver,
    session: Callable[[], AbstractAsyncContextManager[Session]],
) -> None:
    """
    Run the startup flow for ``driver``: see ``QueryDriver.on_startup``.

    This is what the bundled drivers run in ``on_startup``.

    Args:
        driver: The query driver.
        session: The driver's own ``Session`` opener.
    """
    await start_table(
        TableDeclaration.of_driver(driver),
        described_table(driver),
        run_migrations=driver.run_migrations,
        fetch_value=partial(_first_value, driver),
        session=session,
    )


def described_table(driver: QueryDriver) -> Optional[TableSchema]:
    """
    Describe the table of ``driver`` from its declaration.

    Args:
        driver: The query driver of a component.

    Returns:
        The description, or ``None`` when no component set the driver's
        ``component_kind``.
    """
    from taskiq_postgresql.migrations import table_schema  # noqa: PLC0415

    if driver.component_kind is None:
        return None
    return table_schema(driver)


async def _first_value(driver: QueryDriver, query: str) -> Any:
    row = await driver.fetch_row(query)
    return None if row is None else next(iter(row.values()), None)


async def _migrate(declaration: TableDeclaration, connection: Session) -> None:
    await _run_steps(declaration, _SessionRunner(connection))


class _Runner(Protocol):
    """What the startup flow needs of one connection in one transaction."""

    async def execute(self, statement: Statement, params: Sequence[object]) -> None:
        """Run a statement with its values bound; the rows are discarded."""
        ...

    async def script(self, script: Script) -> None:
        """Run a script of DDL."""
        ...

    async def value(self, statement: Statement, params: Sequence[object]) -> Any:
        """Return the first column of the first row, or ``None`` for no row."""
        ...


class _Flow(Protocol):
    """What the startup flow needs of a driver: a check, and a transaction."""

    async def read(self, statement: Statement) -> Any:
        """
        Run a read on the driver's own pool, with no transaction.

        Returns:
            The first column of the first row, or ``None`` for no row.
        """
        ...

    def transaction(self) -> AbstractAsyncContextManager[_Runner]:
        """Open the driver's pool and one transaction on one connection."""
        ...


async def _start(
    declaration: TableDeclaration,
    schema: Optional[TableSchema],
    *,
    run_migrations: bool,
    flow: _Flow,
) -> None:
    from taskiq_postgresql.migrations import (  # noqa: PLC0415
        catalog_state,
        plan_migration,
    )

    if not run_migrations:
        if schema is None:
            return
        # catalog_state refuses a missing row with its own error.
        state = catalog_state(await flow.read(_catalog_statement(schema)))
        plan = plan_migration([schema], state)
        if not plan.is_ready:
            raise SchemaNotReadyError(schema.name, plan.pending, plan.problems)
        # Ready: a step still pending lacks indexes only.
        _warn(schema.name, plan.pending, plan.problems)
        return
    problems: Sequence[SchemaProblem] = ()
    async with flow.transaction() as runner:
        if schema is None:
            # Nothing to compare with: the probe of releases before the
            # comparison, which skips the lock once every relation exists.
            current = bool(await runner.value(*_probe(declaration)))
        else:
            state = catalog_state(await runner.value(_catalog_statement(schema), ()))
            plan = plan_migration([schema], state)
            current, problems = plan.is_current, plan.problems
        if not current:
            await _run_steps(declaration, runner)
    # The DDL ran every pending step; IF NOT EXISTS skipped what no step fixes.
    _warn(declaration.table.configured, (), problems)


async def _run_steps(declaration: TableDeclaration, runner: _Runner) -> None:
    # The one place that runs a table's steps, for every runner: a step a
    # release adds to the declaration runs on the session and on the port.
    table = declaration.table
    lock = MigrationLockQuery(table)
    # A concurrent startup waits here for the commit; its IF NOT EXISTS then
    # finds the objects instead of failing on a duplicate catalog entry.
    await runner.execute(lock.statement(), lock.params())
    await runner.script(CreateTableQuery(table, declaration.table_columns).script())
    if declaration.index_columns is not None:
        await runner.script(CreateIndexQuery(table).script(declaration.index_columns))
    # Last, one script per step in the order they are declared, so a table an
    # older release created gets them too. The statements are the ones the
    # migration description holds for the step (declared_step_statements).
    for step in declaration.steps:
        script = declared_step_typed_script(table, step)
        # A step that declares nothing has no statement to run.
        if script.text:
            await runner.script(script)


def _catalog_statement(schema: TableSchema) -> Statement:
    """Return the read-only catalog query of one table."""
    from taskiq_postgresql.migrations import catalog_tables  # noqa: PLC0415

    return catalog_read(catalog_tables([schema]))


def _first_column(statement: Statement, row: Optional[Row]) -> Any:
    """Return the first column of ``row``, or ``None`` when there is no row."""
    return None if row is None else row[statement.columns[0][0]]


def _probe(declaration: TableDeclaration) -> tuple[Statement, list[str]]:
    """Return the relations probe of a table and its arguments."""
    probe = RelationsExistQuery(declaration.table)
    options = {
        "added_columns": declaration.added_columns,
        "added_indexes": declaration.added_indexes,
    }
    return (
        probe.statement(declaration.index_columns, **options),
        probe.params(declaration.index_columns, **options),
    )


class _SessionRunner:
    """Runs the flow's statements on a driver's own ``Session``."""

    def __init__(self, session: Session) -> None:
        self._session = session

    async def execute(self, statement: Statement, params: Sequence[object]) -> None:
        await self._session.execute(statement.text, *params)

    async def script(self, script: Script) -> None:
        await self._session.execute(script.text)

    async def value(self, statement: Statement, params: Sequence[object]) -> Any:
        return await self._session.fetch_value(statement.text, *params)


class _SessionFlow:
    """The flow over a driver that lends a ``Session``."""

    def __init__(
        self,
        fetch_value: Callable[[str], Awaitable[Any]],
        session: Callable[[], AbstractAsyncContextManager[Session]],
    ) -> None:
        self._fetch_value = fetch_value
        self._session = session

    async def read(self, statement: Statement) -> Any:
        return await self._fetch_value(statement.text)

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[_Runner, None]:
        async with self._session() as connection:
            yield _SessionRunner(connection)


class _PortRunner:
    """Runs the flow's statements on one connection of the port."""

    def __init__(self, port: Codec, connection: Connection) -> None:
        self._port = port
        self._connection = connection

    async def execute(self, statement: Statement, params: Sequence[object]) -> None:
        await self._connection.execute(statement, binds(self._port, statement, params))

    async def script(self, script: Script) -> None:
        await self._connection.run_script(script)

    async def value(self, statement: Statement, params: Sequence[object]) -> Any:
        found = rows(
            self._port,
            statement,
            await self._connection.fetch(
                statement, binds(self._port, statement, params)
            ),
        )
        return _first_column(statement, found[0] if found else None)


class _PortFlow:
    """The flow over a lender that runs on the port."""

    def __init__(self, lender: Lender) -> None:
        self._lender = lender

    async def read(self, statement: Statement) -> Any:
        return _first_column(statement, await fetch_first(self._lender, statement, []))

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[_Runner, None]:
        # The handle is opened here, when a transaction is needed, and not by
        # start_store: a start that checks nothing opens no pool.
        handle, port = await self._lender.port_handle()
        async with (
            handle.connection(timeout=self._lender.port_lease_timeout) as connection,
            connection.transaction() as inner,
        ):
            yield _PortRunner(port, inner)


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
