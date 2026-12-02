"""What the driver port gives a driver and a component, without a database."""

from __future__ import annotations

import importlib
import inspect
from typing import Callable, Union

import pytest

from taskiq_postgresql.core.port.protocol import Driver
from taskiq_postgresql.core.registry import driver_registry

BUNDLED = ["asyncpg", "psqlpy", "psycopg"]

# What a third-party driver may import: the protocols it implements and the
# SQL types the protocols mention. Everything else in the package is internal.
PUBLISHED = [
    "Capabilities",
    "Connection",
    "Driver",
    "Handle",
    "Identifier",
    "Listener",
    "ParamType",
    "Row",
    "Script",
    "Statement",
]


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


def test_the_port_publishes_the_driver_protocols() -> None:
    port = importlib.import_module("taskiq_postgresql.core.port")

    assert sorted(port.__all__) == PUBLISHED
    for name in PUBLISHED:
        assert hasattr(port, name), name

    # A star import brings in exactly those names and no helper of the port.
    namespace: dict[str, object] = {}
    exec("from taskiq_postgresql.core.port import *", namespace)  # noqa: S102
    namespace.pop("__builtins__")
    assert sorted(namespace) == PUBLISHED

    # The names are the objects the core uses, not copies of them.
    protocol = importlib.import_module("taskiq_postgresql.core.port.protocol")
    sql = importlib.import_module("taskiq_postgresql.core.sql")
    for name in ("Capabilities", "Connection", "Driver", "Handle", "Listener", "Row"):
        assert getattr(port, name) is getattr(protocol, name), name
    for name in ("Identifier", "ParamType", "Script", "Statement"):
        assert getattr(port, name) is getattr(sql, name), name


def test_the_port_does_not_publish_its_base_classes() -> None:
    port = importlib.import_module("taskiq_postgresql.core.port")

    # The protocols are the contract (ADR 0007): a driver that inherited the
    # base classes would be tied to how this release counts holders.
    for name in ("HandleBase", "DriverBase", "HandleHold", "ListenHold"):
        assert name not in port.__all__
        assert not hasattr(port, name), name


def test_the_port_docstring_is_the_public_contract() -> None:
    port = importlib.import_module("taskiq_postgresql.core.port")
    doc = inspect.getdoc(port) or ""

    assert "internal in this release" not in doc
    assert "taskiq_postgresql.drivers" in doc
    assert "SQL" in doc


def test_a_minimal_third_party_driver_is_a_driver() -> None:
    port = importlib.import_module("taskiq_postgresql.core.port")

    # Written with the published names only, the way a plugin package would.
    class Acme:
        name = "acme"
        capabilities = port.Capabilities(abort=False)

        def acquire(self, dsn_source: Union[str, Callable[[], str]]) -> port.Handle:
            raise NotImplementedError

        def encode(self, value: object, type_: port.ParamType) -> object:
            return value

        def decode(self, value: object, type_: port.ParamType) -> object:
            return value

    assert isinstance(Acme(), port.Driver)
