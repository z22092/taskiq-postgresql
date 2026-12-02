"""What the driver port gives a driver and a component, without a database."""

from __future__ import annotations

import importlib

import pytest

from taskiq_postgresql.core.port.protocol import Driver
from taskiq_postgresql.core.registry import driver_registry

BUNDLED = ["asyncpg", "psqlpy", "psycopg"]


@pytest.mark.parametrize("name", BUNDLED)
def test_a_bundled_driver_is_a_driver(name: str) -> None:
    driver = driver_registry().load(name)()

    assert isinstance(driver, Driver)
    assert driver.name == name


@pytest.mark.parametrize("name", BUNDLED)
def test_the_public_driver_names_are_the_port_drivers(name: str) -> None:
    public = getattr(
        importlib.import_module("taskiq_postgresql.drivers"),
        f"{name.capitalize()}Driver",
    )

    # The class a user imports is the one the registry loads for the name: it
    # makes a driver of the port, and nothing else answers to that name.
    assert callable(getattr(public, "acquire", None))
    assert public is driver_registry().load(name)
    assert public.__name__ == f"{name.capitalize()}Driver"
    assert isinstance(public(), Driver)


def test_an_object_without_the_driver_members_is_not_a_driver() -> None:
    assert not isinstance(object(), Driver)
    # The codec alone is not a driver: it cannot hand out a handle.
    assert not isinstance(_CodecOnly(), Driver)


class _CodecOnly:
    name = "codec-only"

    def encode(self, value: object, type_: object) -> object:
        return value

    def decode(self, value: object, type_: object) -> object:
        return value
