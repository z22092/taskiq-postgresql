"""Keep the components, the CLI and the migration tools off the query driver.

A component talks to the database through its store, and the CLI and
``migrations.py`` go through the core. These tests read the sources with
``ast`` and fail on any access to an attribute named ``driver`` outside the
``__init__`` of the three component classes, where there are exactly two: the
assignment of the driver they build, which stays an attribute anyone may
patch or replace, and the read inside the function handed to the schema store.
The driver a broker listens with is held the same way (its name is in
``LISTEN_DRIVER_NAMES``): read only in the ``__init__``, so a broker listens
through its store.
"""

from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

import pytest

PACKAGE = Path(__file__).resolve().parents[2] / "taskiq_postgresql"
COMPONENT_SOURCES = ("broker.py", "result_backend.py", "scheduler_source.py")
SOURCES = (*COMPONENT_SOURCES, "cli.py", "cli_cleanup.py", "migrations.py")
COMPONENT_CLASSES = frozenset(
    {"PostgresqlBroker", "PostgresqlResultBackend", "PostgresqlSchedulerSource"},
)
# The CLI reads the catalog through the core; it never loads a driver itself.
CLI_FORBIDDEN_NAMES = frozenset({"driver_registry", "resolve_driver"})
LISTEN_DRIVER_NAMES = frozenset({"listen_driver", "_listen_driver"})


def _driver_attributes(tree: ast.AST) -> list[ast.Attribute]:
    return [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute) and node.attr == "driver"
    ]


def _component_inits(tree: ast.AST) -> list[ast.FunctionDef]:
    return [
        member
        for node in ast.walk(tree)
        if isinstance(node, ast.ClassDef) and node.name in COMPONENT_CLASSES
        for member in node.body
        if isinstance(member, ast.FunctionDef) and member.name == "__init__"
    ]


def _outside_the_init(path: Path) -> list[int]:
    """Line numbers of ``<expr>.driver`` outside a component's ``__init__``."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    allowed = {id(child) for init in _component_inits(tree) for child in ast.walk(init)}
    return sorted(
        node.lineno for node in _driver_attributes(tree) if id(node) not in allowed
    )


@pytest.mark.parametrize("name", SOURCES)
def test_nothing_reads_the_query_driver_outside_the_init(name: str) -> None:
    lines = _outside_the_init(PACKAGE / name)
    assert not lines, (
        f"{name} reaches the query driver at "
        + ", ".join(f"taskiq_postgresql/{name}:{line}" for line in lines)
        + "; go through the store"
    )


def _listen_driver_outside_the_init(path: Path) -> list[int]:
    """Line numbers of the listen driver's attribute outside a component's init."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    allowed = {id(child) for init in _component_inits(tree) for child in ast.walk(init)}
    return sorted(
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and node.attr in LISTEN_DRIVER_NAMES
        and id(node) not in allowed
    )


def test_no_source_reads_a_listen_driver() -> None:
    hits = [
        f"taskiq_postgresql/{name}:{line}"
        for name in SOURCES
        for line in _listen_driver_outside_the_init(PACKAGE / name)
    ]
    assert not hits, (
        "a source reaches the listen driver at "
        + ", ".join(hits)
        + "; listen through the store"
    )


@pytest.mark.parametrize("name", COMPONENT_SOURCES)
def test_the_init_assigns_the_driver_and_hands_the_store_a_function_for_it(
    name: str,
) -> None:
    tree = ast.parse((PACKAGE / name).read_text(encoding="utf-8"))
    (init,) = _component_inits(tree)
    in_a_function = {
        id(child)
        for lambda_ in ast.walk(init)
        if isinstance(lambda_, ast.Lambda)
        for child in ast.walk(lambda_)
    }
    accesses = [
        (isinstance(node.ctx, ast.Store), id(node) in in_a_function)
        for node in _driver_attributes(init)
    ]
    assert sorted(accesses) == [(False, True), (True, False)], (
        f"{name}: __init__ must assign self.driver once and read it once, "
        "in the function given to the schema store"
    )


@pytest.mark.parametrize("name", ["cli.py", "cli_cleanup.py"])
def test_the_cli_names_no_query_driver(name: str) -> None:
    tree = ast.parse((PACKAGE / name).read_text(encoding="utf-8"))
    hits = sorted(
        (node.lineno, node.id if isinstance(node, ast.Name) else node.attr)
        for node in ast.walk(tree)
        if (isinstance(node, ast.Name) and node.id in CLI_FORBIDDEN_NAMES)
        or (isinstance(node, ast.Attribute) and node.attr in CLI_FORBIDDEN_NAMES)
    )
    hits += sorted(
        (node.lineno, alias.name)
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        for alias in node.names
        if alias.name in CLI_FORBIDDEN_NAMES
    )
    assert not hits, f"taskiq_postgresql/{name} names " + ", ".join(
        f"{hit} at taskiq_postgresql/{name}:{line}" for line, hit in hits
    )


# Modules the contract of 0.5 lived in; the port's protocols replace them.
REMOVED_MODULES = (
    "taskiq_postgresql.abc.driver",
    "taskiq_postgresql.core.port.facade",
    "taskiq_postgresql.drivers._facade",
)


def test_the_removed_driver_bases_are_gone() -> None:
    found = [
        name for name in REMOVED_MODULES if importlib.util.find_spec(name) is not None
    ]
    # The name lookups of drivers live in the registry now: no module of utils
    # picks a driver class by name.
    found += [
        f"taskiq_postgresql.utils.{path.stem}"
        for path in sorted((PACKAGE / "utils").glob("get_db_*.py"))
    ]
    assert not found, "these modules were removed with the old driver contract: " + (
        ", ".join(found)
    )
