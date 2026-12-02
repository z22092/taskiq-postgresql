"""The library the test helpers run SQL through is named, never guessed."""

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from tests.helpers import fetch_sql, library_of


def component_on(class_name: str) -> Any:
    """A stand-in for a component whose driver is an instance of ``class_name``."""
    return SimpleNamespace(driver=type(class_name, (), {})())


@pytest.mark.parametrize(
    ("class_name", "library"),
    [
        ("AsyncpgDriver", "asyncpg"),
        ("AsyncpgPortDriver", "asyncpg"),
        ("PsqlpyDriver", "psqlpy"),
        ("PsqlpyPortDriver", "psqlpy"),
        ("PsycopgDriver", "psycopg"),
        ("PsycopgPortDriver", "psycopg"),
    ],
)
def test_a_bundled_driver_class_names_its_library(
    class_name: str,
    library: str,
) -> None:
    assert library_of(component_on(class_name)) == library


def test_a_driver_class_that_is_not_bundled_raises() -> None:
    with pytest.raises(ValueError, match="AcmeDriver"):
        library_of(component_on("AcmeDriver"))


def test_an_unknown_library_raises_before_any_connection() -> None:
    # The port is refused: the error must come before a connection is tried.
    with pytest.raises(ValueError, match="'acme'"):
        asyncio.run(fetch_sql("postgresql://u@127.0.0.1:1/x", "acme", "SELECT 1"))
