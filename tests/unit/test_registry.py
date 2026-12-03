"""The plugin registry: names resolve to bundled code first, then to one entry point."""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from importlib.metadata import EntryPoint, distribution
from typing import Any, Callable, Optional

import pytest
from taskiq import TaskiqResult

from taskiq_postgresql import migrations
from taskiq_postgresql.core.registry import (
    BUNDLED,
    DRIVERS_GROUP,
    FORMATS_GROUP,
    driver_registry,
)
from taskiq_postgresql.exceptions import AmbiguousDriverError, UnknownDriverError
from taskiq_postgresql.migrations import UnknownMigrationFormatError, table_schema
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from tests.helpers import block
from tests.unit.fake_port import FakePort, catalog_text

PLANTED_MODULE = "tests.unit.planted_plugin"
MAX_MESSAGE = 250


@dataclass
class FakeDistribution:
    name: str


@dataclass
class FakeEntryPoint:
    """The entry-point attributes the registry reads, with a custom loader."""

    name: str
    loader: Callable[[], Any]
    extras: list[str] = field(default_factory=list)
    dist: Optional[FakeDistribution] = None

    def load(self) -> Any:
        """Load the plugin, as ``EntryPoint.load`` does."""
        return self.loader()


def never_loaded() -> Any:
    raise AssertionError("this entry point must not be loaded")


def never_looked_up() -> Any:
    raise AssertionError("a bundled name must not reach the entry points")


def acme_factory() -> str:
    """Stand for the factory a third-party driver package registers."""
    return "acme"


def test_a_bundled_name_never_reaches_the_entry_points() -> None:
    registry = driver_registry(never_looked_up)

    loaded = registry.load("asyncpg")

    assert loaded.__name__ == "AsyncpgDriver"
    assert loaded.__module__ == "taskiq_postgresql.drivers._asyncpg_port"


def test_a_bundled_name_wins_over_an_entry_point_that_claims_this_package() -> None:
    claimed = FakeEntryPoint(
        "asyncpg",
        never_loaded,
        dist=FakeDistribution("taskiq-postgresql"),
    )
    other = FakeEntryPoint("psycopg", never_loaded, dist=FakeDistribution("acme"))
    registry = driver_registry(lambda: [other, claimed])

    assert registry.load("asyncpg").__name__ == "AsyncpgDriver"
    assert registry.load("psycopg").__name__ == "PsycopgDriver"


def test_a_name_loads_only_its_entry_point_and_a_planted_failing_one_is_never_imported() -> (  # noqa: E501
    None
):
    sys.modules.pop(PLANTED_MODULE, None)
    entries = [
        EntryPoint(
            name="planted", value=f"{PLANTED_MODULE}:nothing", group=DRIVERS_GROUP
        ),
        EntryPoint(name="acme", value=f"{__name__}:acme_factory", group=DRIVERS_GROUP),
    ]
    registry = driver_registry(lambda: entries)

    factory = registry.load("acme")

    assert factory is acme_factory
    assert PLANTED_MODULE not in sys.modules
    # Asked for by its exact name, its own error rises as it is.
    with pytest.raises(RuntimeError, match="the planted plugin was imported"):
        registry.load("planted")


def test_a_name_two_packages_register_is_refused_and_names_them() -> None:
    registry = driver_registry(
        lambda: [
            FakeEntryPoint("acme", never_loaded, dist=FakeDistribution("bolt-drivers")),
            FakeEntryPoint("acme", never_loaded, dist=FakeDistribution("acme-drivers")),
        ],
    )

    with pytest.raises(AmbiguousDriverError) as ambiguous:
        registry.load("acme")

    # Sorted, so the message does not depend on the order of sys.path.
    assert str(ambiguous.value) == (
        "driver 'acme' is registered by several installed packages: "
        "acme-drivers, bolt-drivers; uninstall all but one of them"
    )
    assert isinstance(ambiguous.value, LookupError)
    assert registry.names().count("acme") == 1


@pytest.mark.parametrize("group", [FORMATS_GROUP, DRIVERS_GROUP])
def test_the_bundled_table_is_the_package_s_own_entry_points(group: str) -> None:
    declared = {
        entry_point.name: entry_point.value
        for entry_point in distribution("taskiq-postgresql").entry_points
        if entry_point.group == group
    }

    assert dict(BUNDLED[group]) == declared
    assert declared


def test_an_unknown_driver_lists_the_available_ones() -> None:
    registry = driver_registry(
        lambda: [FakeEntryPoint("acme", never_loaded, dist=FakeDistribution("a"))],
    )

    with pytest.raises(UnknownDriverError) as unknown:
        registry.load("nope")

    assert str(unknown.value) == (
        "unknown driver 'nope'; available drivers: acme, asyncpg, psqlpy, psycopg"
    )
    assert isinstance(unknown.value, LookupError)
    assert isinstance(unknown.value, ValueError)


def test_an_unknown_driver_name_is_quoted_with_repr_and_cut() -> None:
    registry = driver_registry(list)

    with pytest.raises(UnknownDriverError) as unknown:
        registry.load("line\nbreak" + "x" * 500)

    message = str(unknown.value)
    assert "\n" not in message
    assert message.startswith("unknown driver 'line\\nbreak")
    assert len(message) < MAX_MESSAGE
    assert "x" * 200 not in message


def test_a_driver_whose_import_fails_names_the_extra_to_install() -> None:
    entries = [
        EntryPoint(
            name="acme",
            value="taskiq_postgresql_acme_is_not_installed:Driver [acme]",
            group=DRIVERS_GROUP,
        ),
    ]
    registry = driver_registry(lambda: entries)

    with pytest.raises(ImportError) as missing:
        registry.load("acme")

    assert "Driver 'acme' is not installed" in str(missing.value)
    assert "pip install 'taskiq-postgresql[acme]'" in str(missing.value)
    assert isinstance(missing.value.__cause__, ModuleNotFoundError)


@pytest.mark.parametrize("name", ["asyncpg", "psqlpy", "psycopg"])
def test_a_bundled_driver_whose_package_is_missing_names_its_extra(
    name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A bundled name has no entry point to read the extra from: the extra is
    # the driver's own name, and the package is this one.
    adapter = f"taskiq_postgresql.drivers._{name}_port"
    monkeypatch.delitem(sys.modules, adapter, raising=False)
    block(monkeypatch, name)
    block(monkeypatch, "psycopg_pool")

    with pytest.raises(ImportError) as missing:
        driver_registry(never_looked_up).load(name)

    # The text the CLI and the users have always seen for a bundled driver.
    assert str(missing.value) == (
        f"{name} is not installed."
        + " " * 17
        + f"Please install it with `pip install taskiq-postgresql[{name}]`."
    )


def test_listing_the_drivers_loads_none() -> None:
    registry = driver_registry(
        lambda: [FakeEntryPoint("lazy", never_loaded, dist=FakeDistribution("a"))],
    )

    assert registry.names() == ["asyncpg", "lazy", "psqlpy", "psycopg"]


@pytest.mark.anyio
async def test_a_third_party_driver_named_by_an_entry_point_serves_a_component(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = FakePort()
    built: list[dict[str, Any]] = []

    def factory(**options: Any) -> FakePort:
        built.append(options)
        return port

    plugin = FakeEntryPoint("acme", lambda: factory, dist=FakeDistribution("acme"))
    monkeypatch.setattr(
        "taskiq_postgresql.core.registry.entry_points",
        lambda *, group: [plugin],
    )

    backend: PostgresqlResultBackend[Any] = PostgresqlResultBackend(
        "postgresql://u@localhost/db",
        driver="acme",  # ty: ignore[invalid-argument-type]  # a name the types do not list
        max_size=3,
    )
    schema = table_schema(backend)
    port.connection_.rows = [{"catalog": catalog_text(schema, len(schema.steps))}]
    await backend.startup()
    await backend.set_result(
        "task-1",
        TaskiqResult(is_err=False, log=None, return_value=1, execution_time=0.1),
    )
    held = port.handle.holders
    await backend.shutdown()

    assert backend.driver is port
    assert built == [{"max_size": 3}]
    assert port.acquired == ["postgresql://u@localhost/db"]
    text, binds = port.connection_.calls[-1]
    assert text.startswith("INSERT INTO taskiq_results")
    assert binds[0] == "task-1"
    assert held == 1
    assert port.handle.holders == 0


@pytest.mark.parametrize("name", ["asyncpg", "psqlpy", "psycopg"])
def test_a_bundled_driver_whose_package_is_missing_hides_the_import_error(
    name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = f"taskiq_postgresql.drivers._{name}_port"
    monkeypatch.delitem(sys.modules, adapter, raising=False)
    block(monkeypatch, name)
    block(monkeypatch, "psycopg_pool")

    with pytest.raises(ImportError) as missing:
        driver_registry(never_looked_up).load(name)

    # The message is the whole report: the traceback of the failed import adds
    # nothing a user can act on.
    assert missing.value.__cause__ is None
    assert missing.value.__suppress_context__ is True


# A name that differs from a bundled one only by case is a typo of it, or a way to
# reach an entry point under a name that looks like it: it never loads one.


@pytest.mark.parametrize(
    ("name", "bundled"),
    [("Asyncpg", "asyncpg"), ("ASYNCPG", "asyncpg"), ("PsycoPG", "psycopg")],
)
def test_a_driver_name_in_another_case_than_a_bundled_one_loads_no_entry_point(
    name: str,
    bundled: str,
) -> None:
    planted = FakeEntryPoint(name, never_loaded, dist=FakeDistribution("acme"))
    registry = driver_registry(lambda: [planted])

    with pytest.raises(UnknownDriverError) as unknown:
        registry.load(name)

    # The bundled spelling is named; the planted entry point was never loaded
    # (loading it raises AssertionError, which is not what was raised).
    assert f"the bundled driver is spelled {bundled!r}" in str(unknown.value)
    assert unknown.value.driver_name == name


@pytest.mark.parametrize(("name", "bundled"), [("SQL", "sql"), ("Alembic", "alembic")])
def test_a_format_name_in_another_case_than_a_bundled_one_loads_no_entry_point(
    name: str,
    bundled: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    planted = FakeEntryPoint(name, never_loaded, dist=FakeDistribution("acme"))
    monkeypatch.setattr(migrations, "_entry_points", lambda: [planted])

    with pytest.raises(UnknownMigrationFormatError) as unknown:
        migrations.load_format(name)

    assert f"the bundled migration format is spelled {bundled!r}" in str(unknown.value)
    assert unknown.value.format_name == name


def test_a_plugin_whose_name_is_no_bundled_name_in_any_case_still_loads() -> None:
    registry = driver_registry(
        lambda: [FakeEntryPoint("Acme", lambda: acme_factory, dist=None)],
    )

    assert registry.load("Acme") is acme_factory
