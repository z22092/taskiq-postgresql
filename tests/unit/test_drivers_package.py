"""
``taskiq_postgresql.drivers`` exports the drivers whose package is installed.

A star import over the package must not fail on a driver whose
extra is missing; asking for that driver by name still says what to install.
"""

from __future__ import annotations

import importlib
import importlib.util
import sys
from collections.abc import Iterator
from types import ModuleType

import pytest

from taskiq_postgresql import drivers
from tests.helpers import block

EXPORTED = {
    "asyncpg": "AsyncpgDriver",
    "psqlpy": "PsqlpyDriver",
    "psycopg": "PsycopgDriver",
}


@pytest.fixture
def without_psqlpy(monkeypatch: pytest.MonkeyPatch) -> Iterator[ModuleType]:
    """The package as it is imported where only psqlpy is not installed."""
    monkeypatch.delitem(sys.modules, "taskiq_postgresql.drivers._psqlpy_port", False)
    block(monkeypatch, "psqlpy")
    yield importlib.reload(drivers)
    monkeypatch.undo()
    importlib.reload(drivers)


def test_the_names_of_the_installed_drivers_are_exported(
    without_psqlpy: ModuleType,
) -> None:
    exported = set(without_psqlpy.__all__)

    assert "PsqlpyDriver" not in exported
    # The others are installed wherever the suite runs: all extras are.
    assert exported == {"AsyncpgDriver", "PsycopgDriver"}


def test_a_star_import_without_one_extra_imports_the_others(
    without_psqlpy: ModuleType,
) -> None:
    namespace: dict[str, object] = {}

    exec("from taskiq_postgresql.drivers import *", namespace)  # noqa: S102

    assert {"AsyncpgDriver", "PsycopgDriver"} <= set(namespace)
    assert "PsqlpyDriver" not in namespace


def test_a_driver_whose_extra_is_missing_still_says_what_to_install(
    without_psqlpy: ModuleType,
) -> None:
    with pytest.raises(ImportError, match=r"taskiq-postgresql\[psqlpy\]"):
        without_psqlpy.PsqlpyDriver  # noqa: B018


def test_every_name_the_package_exports_resolves() -> None:
    for name in drivers.__all__:
        assert getattr(drivers, name).__name__ == name


def test_the_exported_names_are_the_installed_ones() -> None:
    installed = {
        class_name
        for library, class_name in EXPORTED.items()
        if importlib.util.find_spec(library) is not None
    }

    assert set(drivers.__all__) == installed
