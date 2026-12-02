"""What the driver port gives a driver and a component, without a database."""

from __future__ import annotations

import pytest

from taskiq_postgresql.core.port.protocol import Driver
from taskiq_postgresql.core.registry import driver_registry

BUNDLED = ["asyncpg", "psqlpy", "psycopg"]


@pytest.mark.parametrize("name", BUNDLED)
def test_a_bundled_driver_is_a_driver(name: str) -> None:
    driver = driver_registry().load(name)()

    assert isinstance(driver, Driver)
    assert driver.name == name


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
