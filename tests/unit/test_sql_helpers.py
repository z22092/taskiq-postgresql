"""The library the test helpers run SQL through is named, never guessed."""

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from tests.helpers import build_component, fetch_sql, library_of


def component_on(name: str) -> Any:
    """A stand-in for a component whose driver is called ``name``."""
    return SimpleNamespace(driver=SimpleNamespace(name=name))


@pytest.mark.parametrize("library", ["asyncpg", "psqlpy", "psycopg"])
def test_a_bundled_driver_names_its_library(library: str) -> None:
    assert library_of(build_component("result_backend", driver=library)) == library
    assert library_of(component_on(library)) == library


def test_a_driver_that_is_not_bundled_names_a_library_no_helper_runs_through() -> None:
    library = library_of(component_on("acme"))

    assert library == "acme"
    with pytest.raises(ValueError, match="'acme'"):
        asyncio.run(fetch_sql("postgresql://u@127.0.0.1:1/x", library, "SELECT 1"))


def test_an_unknown_library_raises_before_any_connection() -> None:
    # The port is refused: the error must come before a connection is tried.
    with pytest.raises(ValueError, match="'acme'"):
        asyncio.run(fetch_sql("postgresql://u@127.0.0.1:1/x", "acme", "SELECT 1"))
