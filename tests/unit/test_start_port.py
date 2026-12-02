"""
``start_store``: the startup flow on the port, and the facades' choice of path.

The same flow runs for a driver's own session (``start_table``) and for the
port (``start_store``, and ``start_port`` for a facade): what a table lacks
decides what runs, a start that does not migrate runs no DDL, and the errors
and warnings read the same.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, Optional

import pytest

from taskiq_postgresql import exceptions, migrations
from taskiq_postgresql.abc.driver import QueryDriver
from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from taskiq_postgresql.core.sql.catalog import (
    MigrationLockQuery,
    RelationsExistQuery,
    catalog_read,
)
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.core.stores.port_calls import PortLink
from taskiq_postgresql.core.stores.schema import schema_store
from taskiq_postgresql.core.stores.startup import (
    Session,
    start_port,
    start_store,
    start_table,
)
from taskiq_postgresql.utils import get_db_driver
from tests.helpers import build_component
from tests.unit.fake_port import (
    QUERY_TIMEOUT,
    FakeFacade,
    FakePort,
    catalog_text,
    port_store,
)

pytestmark = pytest.mark.anyio

KINDS = ["broker", "result_backend", "scheduler_source"]
FACADES = {
    "asyncpg": ("taskiq_postgresql.drivers._asyncpg", "AsyncpgDriver"),
    "psycopg": ("taskiq_postgresql.drivers._psycopg", "PsycopgDriver"),
    "psqlpy": ("taskiq_postgresql.drivers._psqlpy", "PsqlpyDriver"),
}
SLACK = 0.5


def package_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
        and record.name.startswith("taskiq_postgresql")
    ]


def catalog_statement(schema: migrations.TableSchema) -> str:
    return catalog_read(migrations.catalog_tables([schema])).text


def answer_catalog(facade: FakeFacade, steps: Optional[int]) -> migrations.TableSchema:
    """Make the fake database hold the first ``steps`` steps of the table."""
    schema = migrations.table_schema(facade)
    done = len(schema.steps) if steps is None else steps
    facade.connection_.rows = [{"catalog": catalog_text(schema, done)}]
    return schema


def built(
    kind: str = "result_backend",
    *,
    run_migrations: bool = False,
    query_timeout: Optional[float] = QUERY_TIMEOUT,
    abort: bool = True,
    lease_follows_query_timeout: bool = False,
) -> tuple[FakePort, Any]:
    """Build the store of ``kind`` over a fake driver of the port."""
    port = FakePort(abort=abort)
    port.lease_follows_query_timeout = lease_follows_query_timeout
    store = port_store(
        [port],
        kind,
        run_migrations=run_migrations,
        query_timeout=query_timeout,
    )
    return port, store


async def start(store: Any) -> None:
    """Run the startup flow on the link of ``store``, as its schema store does."""
    await start_store(
        store.link,
        store.schema.declaration,
        store.schema.schema,
        run_migrations=store.schema.run_migrations,
    )


def answer_store_catalog(
    port: FakePort,
    store: Any,
    steps: Optional[int],
) -> migrations.TableSchema:
    """Make the fake database hold the first ``steps`` steps of the store's table."""
    schema = store.schema.schema
    done = len(schema.steps) if steps is None else steps
    port.connection_.rows = [{"catalog": catalog_text(schema, done)}]
    return schema


def steps_run(port: Any, schema: migrations.TableSchema) -> list[str]:
    """The texts the fake connection ran after the catalog read."""
    return [text for text, _ in port.connection_.calls[1:]]


def whole_migration(store: Any, schema: migrations.TableSchema) -> list[str]:
    lock = MigrationLockQuery(store.schema.declaration.table).make_query()
    create, *indexes = schema.steps[0].statements
    return [
        lock,
        create,
        "\n".join(f"{statement};" for statement in indexes),
        *(
            "\n".join(f"{statement};" for statement in step.statements)
            for step in schema.steps[1:]
        ),
    ]


# --- a start that does not migrate -------------------------------------------


@pytest.mark.parametrize("kind", KINDS)
async def test_when_the_table_is_complete__then_the_check_reads_the_catalog_once(
    kind: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    port, store = built(kind)
    schema = answer_store_catalog(port, store, None)

    with caplog.at_level(logging.WARNING):
        await start(store)

    assert port.connection_.calls == [(catalog_statement(schema), ())]
    assert port.connection_.kinds == ["fetch"]
    assert port.connection_.transactions == 0
    assert package_warnings(caplog) == []
    assert port.handle.opened == 1


async def test_when_the_table_is_missing__then_the_check_raises_as_start_table() -> (
    None
):
    port, store = built("broker")
    answer_store_catalog(port, store, 0)

    with pytest.raises(exceptions.SchemaNotReadyError) as raised:
        await start(store)

    error = raised.value
    assert error.table == "jobs"
    assert [item.step.number for item in error.pending] == [1, 2]
    assert all(item.table_missing for item in error.pending)
    assert error.problems == ()
    assert str(error) == (
        "jobs is not ready and run_migrations is off: the table does not exist "
        f"(step 1, step 2 not run). {exceptions.HOW_TO_MIGRATE}"
    )
    assert port.connection_.transactions == 0
    assert port.connection_.kinds == ["fetch"]


async def test_when_the_catalog_read_finds_no_row__then_it_raises_its_own_error() -> (
    None
):
    _, store = built()

    with pytest.raises(ValueError, match="no row"):
        await start(store)


async def test_a_check_with_no_component_kind_never_opens_the_handle() -> None:
    facade = FakeFacade(with_kind=False)

    await start_port(facade)

    assert facade.handle_calls == 0
    assert facade.connection_.calls == []


def without_index(text: str, suffix: str) -> str:
    document = json.loads(text)
    for table in document["tables"]:
        table["indexes"] = [
            index for index in table["indexes"] if not index["name"].endswith(suffix)
        ]
    return json.dumps(document)


def with_column_type(text: str, column: str, type_name: str) -> str:
    document = json.loads(text)
    for table in document["tables"]:
        table["columns"][column] = type_name
    return json.dumps(document)


async def test_when_an_index_is_missing__then_both_paths_warn_alike(
    caplog: pytest.LogCaptureFixture,
) -> None:
    port, store = built("result_backend")
    schema = answer_store_catalog(port, store, None)
    text = without_index(port.connection_.rows[0]["catalog"], "_updated_at_idx")
    port.connection_.rows = [{"catalog": text}]

    with caplog.at_level(logging.WARNING):
        await start(store)
        on_port = package_warnings(caplog)

    (warning,) = on_port
    assert f"{schema.name}: step 3 has not fully run" in warning


async def test_when_a_column_differs__then_both_paths_warn_alike(
    caplog: pytest.LogCaptureFixture,
) -> None:
    port, store = built("result_backend")
    answer_store_catalog(port, store, None)
    text = with_column_type(port.connection_.rows[0]["catalog"], "task_id", "text")
    port.connection_.rows = [{"catalog": text}]

    with caplog.at_level(logging.WARNING):
        await start(store)
        on_port = package_warnings(caplog)

    assert on_port
    assert "task_id" in on_port[0]


async def test_a_driver_with_its_own_methods_reads_the_catalog_through_fetch_row() -> (
    None
):
    class Subclass(FakeFacade):
        """Not the exact class: its startup is the driver's own."""

    facade = Subclass("broker")
    schema = migrations.table_schema(facade)
    facade.row = {"catalog": catalog_text(schema, len(schema.steps))}

    await facade.on_startup()

    assert facade.data_calls == [("fetch_row", (catalog_statement(schema),), {})]
    assert facade.handle_calls == 0


async def test_a_migrating_session_runs_what_the_port_runs() -> None:
    port = FakeFacade("result_backend", run_migrations=True)
    schema = answer_catalog(port, 1)
    executed: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch_value(query: str, *values: Any) -> Any:
        return catalog_text(schema, 1)

    async def execute(query: str, *values: Any) -> Any:
        executed.append((query, values))

    @asynccontextmanager
    async def session() -> AsyncGenerator[Session, None]:
        yield Session(fetch_value=fetch_value, execute=execute)

    await start_port(port)
    await start_table(
        TableDeclaration.of_driver(port),
        schema,
        run_migrations=True,
        fetch_value=fetch_value,
        session=session,
    )

    assert executed == port.connection_.calls[1:]


# --- a start that migrates ----------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "done"),
    [
        ("broker", 0),
        ("broker", 1),
        ("result_backend", 0),
        ("result_backend", 1),
        ("result_backend", 2),
        ("scheduler_source", 0),
    ],
)
async def test_when_a_step_is_pending__then_the_steps_run_in_one_transaction(
    kind: str,
    done: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # The lend is given the query timeout only by a driver whose pool takes its
    # wait from it.
    port, store = built(kind, run_migrations=True, lease_follows_query_timeout=True)
    schema = answer_store_catalog(port, store, done)

    with caplog.at_level(logging.WARNING):
        await start(store)

    connection = port.connection_
    assert connection.transactions == 1
    assert connection.calls[0] == (catalog_statement(schema), ())
    assert steps_run(port, schema) == whole_migration(store, schema)
    assert connection.kinds == [
        "fetch",
        "execute",
        *["script"] * (len(schema.steps) + 1),
    ]
    assert port.handle.timeouts == [QUERY_TIMEOUT]
    assert package_warnings(caplog) == []


async def test_when_nothing_is_pending__then_no_ddl_runs() -> None:
    port, store = built("broker", run_migrations=True)
    schema = answer_store_catalog(port, store, None)

    await start(store)

    assert port.connection_.calls == [(catalog_statement(schema), ())]
    assert port.connection_.transactions == 1


async def test_the_flag_is_read_when_the_start_runs() -> None:
    port, store = built("broker", run_migrations=False)
    schema = answer_store_catalog(port, store, 0)
    store.schema.run_migrations = True

    # The schema store's own start reads the flag when it runs.
    await store.schema.start()

    assert steps_run(port, schema) == whole_migration(store, schema)


async def test_a_migrating_start_without_a_component_kind_probes_the_relations() -> (
    None
):
    facade = FakeFacade(with_kind=False, run_migrations=True)
    declaration = TableDeclaration.of_driver(facade)
    probe = RelationsExistQuery(declaration.table)
    options = {
        "added_columns": declaration.added_columns,
        "added_indexes": declaration.added_indexes,
    }
    facade.connection_.rows = [{"?column?": False}]

    await start_port(facade)

    first, *rest = facade.connection_.calls
    assert first == (
        probe.make_query(declaration.index_columns, **options),
        tuple(probe.params(declaration.index_columns, **options)),
    )
    create, *_ = rest[1:]
    assert create[0] == facade.create_table_query.make_query()
    assert facade.connection_.transactions == 1


async def test_when_the_relations_exist__then_the_probe_runs_no_ddl() -> None:
    facade = FakeFacade(with_kind=False, run_migrations=True)
    facade.connection_.rows = [{"?column?": True}]

    await start_port(facade)

    assert facade.connection_.kinds == ["fetch"]


async def test_a_description_replaced_on_the_module_is_the_one_compared() -> None:
    port, store = built("broker")
    other = migrations.table_schema("result_backend", table_name="other")
    port.connection_.rows = [{"catalog": catalog_text(other, len(other.steps))}]

    await start_store(
        store.link,
        store.schema.declaration,
        other,
        run_migrations=False,
    )

    assert port.connection_.calls == [(catalog_statement(other), ())]


async def test_a_driver_that_is_not_on_the_port_is_refused() -> None:
    driver: Any = object()

    with pytest.raises(TypeError, match="not a facade on the driver port"):
        await start_port(driver)


# --- the lend and the deadline ------------------------------------------------


async def test_every_lend_uses_the_lease_timeout_and_not_the_query_timeout() -> None:
    # The wait of a lend is the query timeout for a driver that takes its pool
    # wait from it, and the pool's own, ``None``, for any other.
    for follows, expected in ((True, 1.5), (False, None)):
        checking, checking_store = built(
            "broker",
            query_timeout=1.5,
            lease_follows_query_timeout=follows,
        )
        answer_store_catalog(checking, checking_store, None)
        migrating, migrating_store = built(
            "broker",
            run_migrations=True,
            query_timeout=1.5,
            lease_follows_query_timeout=follows,
        )
        answer_store_catalog(migrating, migrating_store, 0)

        await start(checking_store)
        await start(migrating_store)

        assert checking.handle.timeouts == [expected]
        assert migrating.handle.timeouts == [expected]


async def test_when_the_check_gets_no_answer__then_it_is_aborted_and_times_out() -> (
    None
):
    port, store = built("broker", query_timeout=0.2)
    port.connection_.hang = True
    started = time.monotonic()

    with pytest.raises(asyncio.TimeoutError):
        await start(store)

    assert time.monotonic() - started < 0.2 + ABORT_WAIT + SLACK
    assert port.connection_.aborts == 1


async def test_when_the_port_cannot_abort__then_a_slow_check_completes() -> None:
    port, store = built("broker", query_timeout=0.1, abort=False)
    answer_store_catalog(port, store, None)
    port.connection_.delay = 0.3

    await start(store)

    assert port.connection_.aborts == 0


# --- the facades choose the path ---------------------------------------------


def exact_facade(name: str) -> QueryDriver:
    """Build the query facade of ``name`` for the table of a result backend."""
    declared = schema_store(build_component("result_backend")).declaration
    driver = get_db_driver(name)(
        "postgresql://u@localhost/db",
        declared.table,
        columns=declared.columns,
        primary_key=declared.primary_key,
        created_at=declared.created_at,
        index_columns=declared.index_columns,
    )
    driver.component_kind = "result_backend"
    driver.steps = declared.steps
    return driver


@pytest.fixture
def started(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, Any]]:
    """Replace the ``start_port`` and ``start_driver`` the facades call."""
    calls: list[tuple[str, Any]] = []

    async def port(facade: Any) -> None:
        calls.append(("port", facade))

    async def driver(driver_: Any, session: Any) -> None:
        calls.append(("driver", driver_))

    # One dispatch, in the base the facades share.
    module = importlib.import_module("taskiq_postgresql.drivers._facade")
    monkeypatch.setattr(module, "start_port", port)
    monkeypatch.setattr(module, "start_driver", driver)
    return calls


@pytest.mark.parametrize("name", FACADES)
async def test_the_exact_facade_starts_on_the_port(
    name: str,
    started: list[tuple[str, Any]],
) -> None:
    driver = exact_facade(name)

    await driver.on_startup()

    assert started == [("port", driver)]


@pytest.mark.parametrize("name", FACADES)
async def test_a_subclass_starts_on_its_own_methods(
    name: str,
    started: list[tuple[str, Any]],
) -> None:
    driver = exact_facade(name)
    driver.__class__ = type("Sub", (type(driver),), {})

    await driver.on_startup()

    assert started == [("driver", driver)]


@pytest.mark.parametrize("name", FACADES)
async def test_a_data_method_set_on_the_instance_starts_on_its_own_methods(
    name: str,
    started: list[tuple[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = exact_facade(name)

    async def fetch_row(query: str, *values: Any) -> None:
        return None

    monkeypatch.setattr(driver, "fetch_row", fetch_row)

    await driver.on_startup()

    assert started == [("driver", driver)]


@pytest.mark.parametrize("name", FACADES)
async def test_a_data_method_replaced_on_the_class_starts_on_its_own_methods(
    name: str,
    started: list[tuple[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = exact_facade(name)

    async def fetch_row(self: Any, query: str, *values: Any) -> None:
        return None

    monkeypatch.setattr(type(driver), "fetch_row", fetch_row)

    await driver.on_startup()

    assert started == [("driver", driver)]


@pytest.mark.parametrize("name", FACADES)
@pytest.mark.parametrize("query_timeout", [None, 0.5, 30.0])
def test_the_lease_timeout_is_per_facade(
    name: str,
    query_timeout: Optional[float],
) -> None:
    # The trait is the driver's own, read on the class the adapter declares.
    driver = build_component("result_backend", driver=name).driver
    link = PortLink(lambda: driver)
    link.query_timeout = query_timeout

    # Only asyncpg bounds the wait by ``query_timeout``. psqlpy's pool has no
    # wait of its own and psycopg's has one (its ``timeout`` option): a
    # deadline here would be new.
    expected = query_timeout if name == "asyncpg" else None
    assert link.port_lease_timeout == expected
