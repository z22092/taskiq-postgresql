"""
The schema store: startup, migrate and catalog reads over one driver of the port.

A stand-in of the port records what it is sent, so no test here needs a
database.
"""

from __future__ import annotations

import dataclasses
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, AsyncGenerator, Optional, cast

import pytest
from typing_extensions import override

from taskiq_postgresql import migrations
from taskiq_postgresql.abc.driver import QueryDriver
from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.core.registry import driver_registry
from taskiq_postgresql.core.sql.catalog import (
    Column,
    CreateIndexQuery,
    CreateTableQuery,
    DeclaredStep,
    MigrationLockQuery,
    PrimaryKeyColumn,
    catalog_read,
    database_read,
    declared_step_typed_script,
)
from taskiq_postgresql.core.stores import schema as schema_module
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.core.stores.schema import (
    SchemaStore,
    read_database,
    resolve_driver,
    schema_store,
)
from taskiq_postgresql.core.stores.startup import Session, start_table
from taskiq_postgresql.exceptions import DatabaseConnectionError
from tests.helpers import build_component
from tests.unit.fake_port import FakePort, catalog_text

if TYPE_CHECKING:
    from taskiq_postgresql.core.port.protocol import Row
    from taskiq_postgresql.core.sql import Statement
    from taskiq_postgresql.migrations import ComponentKind

DSN = "postgresql://postgres@localhost:5432/postgres"
OTHER_DSN = "postgresql://postgres@localhost:5432/other"


class FakeDriver(QueryDriver):
    """A query driver with no I/O, for the one start that has no description."""

    def __init__(self, table: str = "notes") -> None:
        key = PrimaryKeyColumn(name="id", type_="SERIAL")
        super().__init__(
            DSN,
            table,
            columns=[Column("body", "TEXT")],
            primary_key=key,
            index_columns=[key],
        )

    @override
    async def __aenter__(self) -> Any:
        return self

    @override
    async def __aexit__(self, *exc_info: object) -> None:
        return None

    @override
    async def insert(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    @override
    async def insert_or_update(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    @override
    async def delete(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    @override
    async def fetch_row(self, query: str, *values: Any) -> Optional[dict[str, Any]]:
        raise NotImplementedError

    @override
    async def delete_by_date(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    @override
    async def select(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    @override
    async def exists(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    @override
    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    @override
    async def on_startup(self) -> None:
        raise NotImplementedError

    @override
    async def on_shutdown(self) -> None:
        raise NotImplementedError


def _store(
    kind: ComponentKind,
    port: Optional[FakePort] = None,
    *,
    run_migrations: bool = False,
    table_name: str = "notes",
) -> tuple[SchemaStore, FakePort]:
    """Return a store of ``kind`` over ``port``, on the table a component declares."""
    held = FakePort() if port is None else port
    declaration = schema_store(build_component(kind, table_name=table_name)).declaration
    store = SchemaStore(
        kind,
        declaration,
        lambda: held,
        dsn=DSN,
        run_migrations=run_migrations,
    )
    return store, held


def _answer_catalog(
    port: FakePort,
    store: SchemaStore,
    steps: Optional[int] = None,
) -> migrations.TableSchema:
    """Make the fake database hold the first ``steps`` steps of the store's table."""
    schema = store.schema
    done = len(schema.steps) if steps is None else steps
    port.connection_.rows = [{"catalog": catalog_text(schema, done)}]
    return schema


def _catalog_statement(schema: migrations.TableSchema) -> str:
    return catalog_read(migrations.catalog_tables([schema])).text


@pytest.mark.anyio
async def test_migrate_turns_the_flag_on_only_while_it_starts() -> None:
    store, port = _store("broker", run_migrations=False)
    schema = store.schema
    seen: list[bool] = []

    def answer(statement: Statement, params: tuple[object, ...]) -> list[Row]:
        # The catalog read of the start is the first call: the flag is read there.
        seen.append(store.run_migrations)
        return [{"catalog": catalog_text(schema, 0)}]

    port.connection_.answer = answer

    await store.migrate(OTHER_DSN)

    assert seen == [True]
    assert store.run_migrations is False
    assert store.kind == "broker"
    assert store.link.dsn == OTHER_DSN
    assert port.acquired == [OTHER_DSN]
    # The table was missing and the flag was on, so the DDL ran once.
    assert port.connection_.kinds[0] == "fetch"
    assert "script" in port.connection_.kinds
    assert port.connection_.kinds.count("fetch") == 1


@pytest.mark.anyio
async def test_migrate_restores_the_flag_when_the_startup_fails() -> None:
    store, port = _store("broker", run_migrations=True)
    port.connection_.error = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await store.migrate(OTHER_DSN)

    assert store.run_migrations is True
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_migrate_closes_the_pool_it_left_open() -> None:
    store, port = _store("broker")
    _answer_catalog(port, store, 0)

    await store.migrate(OTHER_DSN)

    assert port.handle.opened == 1
    assert port.handle.releases == [None]
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"


@pytest.mark.anyio
async def test_migrate_closes_the_pool_when_the_startup_fails() -> None:
    store, port = _store("broker", run_migrations=True)
    port.connection_.error = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await store.migrate(OTHER_DSN)

    assert store.run_migrations is True
    assert port.connection_.kinds == ["fetch"]
    assert port.handle.releases == [None]
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"


def test_bind_sets_the_dsn_and_the_kind() -> None:
    store, _ = _store("result_backend")

    store.bind(OTHER_DSN)

    assert store.link.dsn == OTHER_DSN
    assert store.kind == "result_backend"


@pytest.mark.anyio
async def test_start_and_close_call_the_driver() -> None:
    store, port = _store("scheduler_source")
    schema = _answer_catalog(port, store)

    await store.start()

    # A start that does not migrate reads the catalog once, on the one handle.
    assert port.connection_.calls == [(_catalog_statement(schema), ())]
    assert port.handle.opened == 1
    assert port.handle.holders == 1

    await store.close()

    assert port.handle.releases == [None]
    assert port.events[-1] == "pool.closed"


@pytest.mark.anyio
async def test_the_declaration_follows_a_driver_that_was_swapped() -> None:
    declaration = schema_store(
        build_component("broker", table_name="notes")
    ).declaration
    first, second = FakePort(), FakePort()
    held = [first]
    store = SchemaStore(
        "broker",
        declaration,
        lambda: held[0],
        dsn=DSN,
        run_migrations=True,
    )
    assert store.driver is first

    held[0] = second
    second.connection_.rows = [{"catalog": catalog_text(store.schema, 0)}]
    await store.start()

    # The component's declaration is the one the swapped driver runs.
    assert store.driver is second
    assert store.declaration is declaration
    assert store.schema.name == "notes"
    create = CreateTableQuery(declaration.table, declaration.table_columns).script()
    assert create.text in [text for text, _ in second.connection_.calls]
    assert first.acquired == []
    assert first.connection_.calls == []


def test_the_declaration_is_the_given_one_while_the_driver_stays() -> None:
    declaration = schema_store(
        build_component("broker", table_name="notes")
    ).declaration
    port = FakePort()

    store = SchemaStore("broker", declaration, lambda: port)

    assert store.declaration is declaration


def test_the_schema_is_the_declared_one() -> None:
    store, _ = _store("result_backend")

    assert store.schema == migrations.declared_schema(
        "result_backend",
        store.declaration,
    )


def test_build_driver_makes_the_driver_the_declaration_describes() -> None:
    driver = resolve_driver(
        "asyncpg",
        listen_options={"timeout": 3},
        min_size=1,
        max_size=4,
    )

    # The class is the registry's bundled entry for the name, and the options
    # reach its constructor: the pool's keywords and the listener's dict.
    assert type(driver) is driver_registry().load("asyncpg")
    assert type(driver).__name__ == "AsyncpgPortDriver"
    assert driver.name == "asyncpg"
    assert driver._pool_options == {"min_size": 1, "max_size": 4}  # type: ignore[attr-defined]
    assert driver._listen_options == {"timeout": 3}  # type: ignore[attr-defined]


class _Connection:
    """The statements a ``Session`` ran, with the value its probe answers."""

    def __init__(self, probe_answer: Any) -> None:
        self.probe_answer = probe_answer
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.fetched: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch_value(self, query: str, *values: Any) -> Any:
        self.fetched.append((query, values))
        return self.probe_answer

    async def execute(self, query: str, *values: Any) -> Any:
        self.executed.append((query, values))


def _session(connection: _Connection) -> Any:
    @asynccontextmanager
    async def open_session() -> AsyncGenerator[Session, None]:
        yield Session(fetch_value=connection.fetch_value, execute=connection.execute)

    return open_session


async def _no_catalog(query: str) -> Any:
    raise AssertionError("no catalog read is expected")


@pytest.mark.anyio
async def test_a_table_is_created_with_the_statements_the_driver_builds() -> None:
    # A migrating start of a table that is missing reads the catalog, then runs
    # the lock, the table, the index and the added columns, in one transaction.
    store, port = _store("broker", run_migrations=True)
    schema = _answer_catalog(port, store, 0)
    declaration = store.declaration
    table = declaration.table
    lock = MigrationLockQuery(table)
    assert declaration.index_columns is not None

    await store.start()

    assert port.connection_.calls == [
        (_catalog_statement(schema), ()),
        (lock.make_query(), tuple(lock.params())),
        (CreateTableQuery(table, declaration.table_columns).script().text, ()),
        (CreateIndexQuery(table).script(declaration.index_columns).text, ()),
        *(
            (declared_step_typed_script(table, step).text, ())
            for step in declaration.steps
        ),
    ]
    assert port.connection_.kinds == [
        "fetch",
        "execute",
        "script",
        "script",
        *["script"] * len(declaration.steps),
    ]
    assert port.connection_.transactions == 1


@pytest.mark.anyio
@pytest.mark.parametrize("kind", ["broker", "result_backend", "scheduler_source"])
async def test_a_table_is_migrated_with_the_statements_of_every_step(
    kind: str,
) -> None:
    # Every table runs the lock, step 1, then each later step as one script of
    # its statements, which the table's description holds one by one.
    store, port = _store(
        cast("ComponentKind", kind), run_migrations=True, table_name="jobs"
    )
    schema = _answer_catalog(port, store, 0)
    declaration = store.declaration

    await store.start()

    lock = MigrationLockQuery(declaration.table)
    create, *indexes = schema.steps[0].statements
    expected: list[tuple[str, tuple[Any, ...]]] = [
        (lock.make_query(), tuple(lock.params())),
        (create, ()),
        ("\n".join(f"{statement};" for statement in indexes), ()),
        *(
            ("\n".join(f"{statement};" for statement in step.statements), ())
            for step in schema.steps[1:]
        ),
    ]
    # The first call is the catalog read that decided to migrate.
    assert port.connection_.calls[0] == (_catalog_statement(schema), ())
    assert port.connection_.calls[1:] == expected
    assert len(schema.steps) == len(declaration.steps) + 1


@pytest.mark.anyio
async def test_a_step_that_declares_nothing_runs_nothing() -> None:
    held = FakePort()
    declaration = dataclasses.replace(
        schema_store(build_component("broker", table_name="notes")).declaration,
        steps=[DeclaredStep()],
    )
    store = SchemaStore(
        "broker",
        declaration,
        lambda: held,
        dsn=DSN,
        run_migrations=True,
    )
    _answer_catalog(held, store, 0)

    await store.start()

    # The lock, the table and the index: the empty step adds no script. The
    # catalog read that came first is not counted.
    assert len(held.connection_.calls[1:]) == 3  # noqa: PLR2004
    assert held.connection_.kinds[1:] == ["execute", "script", "script"]


@pytest.mark.anyio
async def test_a_current_table_runs_no_ddl() -> None:
    store, port = _store("broker", run_migrations=True)
    schema = _answer_catalog(port, store)

    await store.start()

    # Only the catalog read ran: nothing is pending, so no lock and no DDL.
    assert port.connection_.calls == [(_catalog_statement(schema), ())]
    assert port.connection_.kinds == ["fetch"]


@pytest.mark.anyio
async def test_nothing_is_checked_without_a_description_and_without_migrating() -> None:
    driver = FakeDriver()
    connection = _Connection(probe_answer=False)

    await start_table(
        TableDeclaration.of_driver(driver),
        None,
        run_migrations=False,
        fetch_value=_no_catalog,
        session=_session(connection),
    )

    assert (connection.fetched, connection.executed) == ([], [])


@pytest.mark.anyio
async def test_read_database_with_a_store_reads_on_its_driver_and_closes_the_pool() -> (
    None
):
    store, port = _store("broker")
    row = {"database": "db", "search_path": "public", "catalog": None}
    port.connection_.rows = [row]
    schemas = [migrations.table_schema("result_backend")]

    read = await read_database(OTHER_DSN, schemas, store)

    assert read == row
    assert store.link.dsn == OTHER_DSN
    assert port.acquired == [OTHER_DSN]
    assert port.connection_.calls == [
        (database_read(migrations.catalog_tables(schemas)).text, ()),
    ]
    assert port.handle.releases == [None]
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"


@pytest.mark.anyio
async def test_read_database_without_a_store_uses_a_catalog_only_driver(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = FakePort()
    port.connection_.rows = [{"database": "db", "search_path": None, "catalog": None}]
    asked: list[int] = []

    def catalog_driver() -> FakePort:
        asked.append(1)
        return port

    monkeypatch.setattr(schema_module, "_catalog_driver", catalog_driver)

    row = await read_database(OTHER_DSN, [migrations.table_schema("broker")])

    assert row == {"database": "db", "search_path": None, "catalog": None}
    assert asked == [1]
    assert port.acquired == [OTHER_DSN]
    assert port.handle.releases == [None]
    assert port.events[-1] == "pool.closed"


@pytest.mark.anyio
async def test_read_database_leaves_a_pool_that_never_opened() -> None:
    store, port = _store("broker")

    async def refuse() -> None:
        raise DatabaseConnectionError("refused")

    port.handle.open = refuse  # type: ignore[method-assign]

    with pytest.raises(DatabaseConnectionError, match="refused"):
        await read_database(OTHER_DSN, [migrations.table_schema("broker")], store)

    # The failed open gave its holder back once, and the read closed nothing
    # more: no pool was ever open, so no connection was lent.
    assert port.handle.holders == 0
    assert port.handle.releases == [None]
    assert port.connection_.calls == []
    assert "lend" not in port.events


def test_the_catalog_only_driver_reads_no_table_of_its_own() -> None:
    driver = schema_module._catalog_driver()

    # The first bundled driver installed, which all three extras make asyncpg.
    assert type(driver) is driver_registry().load("asyncpg")
    assert driver.name == "asyncpg"
    # It holds no table and no pool option: it reads the catalog and nothing else.
    assert not hasattr(driver, "table")
    assert driver._pool_options == {}  # type: ignore[attr-defined]
    assert driver._listen_options == {}  # type: ignore[attr-defined]


def test_schema_store_of_a_broker_is_its_store_and_follows_a_swapped_driver() -> None:
    broker = PostgresqlBroker(DSN)
    store = schema_store(broker)

    assert store is broker._store.schema
    assert store.kind == "broker"
    assert store.driver is broker.driver

    other = FakePort()
    broker.driver = other  # type: ignore[assignment]

    assert schema_store(broker) is store
    assert store.driver is other
