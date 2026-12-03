"""
The schema store, which a component, the CLI and the migration tools hold.

It stands between a component and its driver of the port: it keeps the
declaration of the table and the link to the driver (the connection string and
the handle), starts and closes it, and migrates or reads the catalog through
it. The startup flow itself is in ``core.stores.startup``.

``taskiq_postgresql.migrations`` is imported inside the functions that use it:
the components import this module, and importing a component must not load the
migration code or a driver.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Optional, Union

from taskiq_postgresql.core.port.protocol import Driver
from taskiq_postgresql.core.registry import driver_registry
from taskiq_postgresql.core.sql.catalog import check_table_objects, database_read
from taskiq_postgresql.core.sql.identifier import excerpt
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.core.stores.port_calls import PortLink, fetch_first
from taskiq_postgresql.core.stores.startup import start_store

if TYPE_CHECKING:
    from taskiq_postgresql.migrations import Component, ComponentKind, TableSchema

logger = logging.getLogger(__name__)


async def close_quietly(closing: Awaitable[None]) -> None:
    """
    Await a close that runs while another error is on its way out.

    A failed close must not hide the error that made it necessary, so it is
    logged and dropped. Only the type name is logged: the text of a driver's
    error may carry the connection string.

    Args:
        closing: The awaitable that closes a driver.
    """
    try:
        await closing
    except Exception as error:
        logger.warning(
            "Closing after a failed startup failed with %s",
            type(error).__name__,
        )


def resolve_driver(
    choice: Union[str, Driver],
    /,
    *,
    component: str,
    **options: Any,
) -> Driver:
    """
    Return the driver of the port a component asks for.

    A name is looked up in the registry: a bundled name never reaches the
    entry points, and any other name loads only its own entry point, whose
    factory must return a driver. An instance is returned as it is, with no
    copy, so components given the same instance share its handle, and its
    options are its own constructor's: the component refuses to be given both.
    The errors name the component and quote nothing it was given, since the
    options may carry a password: no secret is in the text, the ``args`` or the
    ``repr`` of an error raised here. This frame still holds ``options`` while
    the lookup or the factory runs, so a traceback that passes through it shows
    them to a tool that reads frame locals.

    Args:
        choice: The driver's name, such as ``"asyncpg"``, or a driver.
        component: The component's class name, for the messages.
        **options: Keyword arguments of the constructor of a driver found by
            name; an instance takes none.

    Returns:
        The driver, which holds no connection until a handle is opened.

    Raises:
        TypeError: If ``choice`` is neither a name nor a driver, is a driver
            and ``options`` is not empty, or is the name of a plugin whose
            factory returns something that is not a driver.
        UnknownDriverError: If no installed package registers ``choice``.
        AmbiguousDriverError: If several installed packages register it.
        ImportError: If the driver's package is not installed.
    """
    if isinstance(choice, str):
        driver = driver_registry().load(choice)(**options)
        del options
        # A plugin's factory is the one callable nothing else checks: without
        # this the failure would come at startup, deep in a store.
        if not isinstance(driver, Driver):
            msg = (
                f"{component}: the driver plugin {excerpt(choice)} returned "
                f"{type(driver).__name__}, not a Driver"
            )
            raise TypeError(msg)
        return driver
    given_options = bool(options)
    del options
    # A class has the members of a driver too, so the protocol alone would take
    # ``AsyncpgDriver`` for a driver and fail later, at its first use.
    if isinstance(choice, type):
        msg = (
            f"{component}: driver must be a driver name or a Driver instance, "
            "not a class; call it to make an instance"
        )
        raise TypeError(msg)
    if not isinstance(choice, Driver):
        msg = (
            f"{component}: driver must be a driver name or a Driver instance, "
            f"not {type(choice).__name__}"
        )
        raise TypeError(msg)
    if given_options:
        msg = (
            f"{component} was given a driver instance and connection options; "
            "pass the options to the driver's constructor instead"
        )
        raise TypeError(msg)
    return choice


class SchemaStore:
    """
    The table of one component, over the driver of the port it uses now.

    Attributes:
        kind: The component that owns the table.
        run_migrations: Whether a start creates what the table lacks; it is
            read when the start runs.
        link: The driver, the connection string and the handle of the table.
    """

    def __init__(
        self,
        kind: ComponentKind,
        declaration: TableDeclaration,
        driver_of: Callable[[], Driver],
        *,
        dsn: str = "",
        run_migrations: bool = False,
    ) -> None:
        """
        Keep the declaration of the table of a component of ``kind``.

        Args:
            kind: The component that owns the table.
            declaration: What the component declares of its table.
            driver_of: Returns the driver in use, which is read at each use so
                that a driver a component is given instead is the one used.
            dsn: The connection string until ``bind`` is called, which is
                empty for a DSN callable that startup has not resolved.
            run_migrations: Whether a start creates what the table lacks.

        Raises:
            IdentifierError: If the names the table's objects derive from its
                name clash.
        """
        # The names the table's objects derive from it must not clash, which
        # the server would only show as a missing index.
        check_table_objects(
            declaration.table,
            columns=declaration.table_columns,
            index_columns=declaration.index_columns,
            added_indexes=declaration.added_indexes,
        )
        self.kind = kind
        self._declared = declaration
        self.run_migrations = run_migrations
        self.link = PortLink(driver_of, dsn)

    @property
    def driver(self) -> Driver:
        """The driver in use."""
        return self.link.driver

    @property
    def declaration(self) -> TableDeclaration:
        """The table as the component declared it."""
        return self._declared

    @property
    def schema(self) -> TableSchema:
        """The description of the table the component declares."""
        from taskiq_postgresql.migrations import declared_schema  # noqa: PLC0415

        return declared_schema(self.kind, self._declared)

    def bind(self, dsn: str) -> None:
        """Point the link at ``dsn``."""
        self.link.dsn = dsn

    async def start(self) -> None:
        """
        Check or migrate the table.

        A failed startup closes what it opened, then raises the original error.
        """
        try:
            await start_store(
                self.link,
                self._declared,
                self.schema,
                run_migrations=self.run_migrations,
            )
        except BaseException:
            # A caller may never call shutdown() after startup() raised, so the
            # pool the start opened would leak.
            await close_quietly(self.close())
            raise

    async def close(self) -> None:
        """Give the handle back, which closes the pool unless a listener holds one."""
        await self.link.release()

    async def migrate(self, dsn: str) -> None:
        """
        Create what the table lacks on ``dsn``, whatever the flag says.

        The pool the call leaves open is closed, so the store is as it was
        found.

        Args:
            dsn: The connection string to migrate.
        """
        self.link.dsn = dsn
        try:
            await start_store(
                self.link,
                self._declared,
                self.schema,
                run_migrations=True,
            )
        finally:
            await self.link.release()


class TableStore:
    """
    What the stores of a component's table share: the schema store behind them.

    Attributes:
        schema: The store of the table, which starts, closes and describes it.
    """

    def __init__(self, schema: SchemaStore) -> None:
        """Hold the store of the table."""
        self.schema = schema

    @property
    def driver(self) -> Driver:
        """The driver in use."""
        return self.schema.driver

    @property
    def link(self) -> PortLink:
        """What the calls lend a connection from."""
        return self.schema.link

    def bind(self, dsn: str) -> None:
        """Point the store at ``dsn``."""
        self.schema.bind(dsn)

    async def start(self) -> None:
        """Check or migrate the table."""
        await self.schema.start()

    async def close(self) -> None:
        """Give the handle back."""
        await self.schema.close()

    @asynccontextmanager
    async def bound(self, dsn: str) -> AsyncGenerator[None, None]:
        """
        Point the store at ``dsn`` for the block, and give the handle back after.

        The handle goes back also when the block raises, as ``migrate`` does for
        the schema store, so a caller never pairs ``bind`` and ``close`` itself.

        Args:
            dsn: The connection string to bind.

        Yields:
            Nothing: the store itself is the one used inside the block.
        """
        self.bind(dsn)
        try:
            yield
        finally:
            await self.close()


def schema_store(component: Component) -> SchemaStore:
    """
    Return the schema store of a component.

    Args:
        component: A broker, result backend or scheduler source.

    Returns:
        Its store.
    """
    # The store is internal to the components; only the core reaches it, for
    # the CLI and the migration tools.
    return component._store.schema  # noqa: SLF001


async def read_database(
    dsn: str,
    schemas: Sequence[TableSchema],
    store: Optional[SchemaStore] = None,
) -> Optional[dict[str, Any]]:
    """
    Read the catalog of ``dsn`` and what the plan's header names, in one query.

    Args:
        dsn: The connection string to read.
        schemas: The tables whose catalog is read.
        store: The store whose driver reads; without it, a driver that only
            reads the catalog.

    Returns:
        The row, or ``None``. The pool the read opened is closed.
    """
    from taskiq_postgresql.migrations import catalog_tables  # noqa: PLC0415

    if store is not None:
        link = store.link
        link.dsn = dsn
    else:
        driver = _catalog_driver()
        link = PortLink(lambda: driver, dsn)
    read = database_read(catalog_tables(schemas))
    try:
        row = await fetch_first(link, read, [])
        return None if row is None else dict(row)
    finally:
        await link.release()


def _catalog_driver() -> Driver:
    """Return a driver of the port that only reads the catalog."""
    from taskiq_postgresql.utils.libs_available import (  # noqa: PLC0415
        is_asyncpg_available,
        is_psqlpy_available,
        is_psycopg_available,
    )

    # Without the application no component says which driver: the first one
    # installed, else asyncpg, whose error then says what to install.
    installed = (
        ("asyncpg", is_asyncpg_available()),
        ("psycopg", is_psycopg_available()),
        ("psqlpy", is_psqlpy_available()),
    )
    name = next((name for name, available in installed if available), "asyncpg")
    return resolve_driver(name, component="the catalog read")
