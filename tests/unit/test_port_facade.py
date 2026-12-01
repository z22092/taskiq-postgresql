"""``port_of``: the port is used only for the exact decorated class."""

from typing import Any

import pytest

from taskiq_postgresql.core.port.facade import DATA_METHODS, port_facade, port_of


def _method(name: str) -> Any:
    def method(self: object) -> str:
        return name

    method.__name__ = name
    return method


@port_facade
class Facade:
    insert = _method("insert")
    insert_or_update = _method("insert_or_update")
    exists = _method("exists")
    select = _method("select")
    delete = _method("delete")
    delete_by_date = _method("delete_by_date")
    fetch_row = _method("fetch_row")
    execute = _method("execute")


class Child(Facade):
    pass


class Undecorated:
    insert = _method("insert")


class Slotted:
    __slots__ = ()
    insert = _method("insert")


def test_the_data_methods_are_the_ones_the_stores_call() -> None:
    assert DATA_METHODS == (
        "insert",
        "insert_or_update",
        "exists",
        "select",
        "delete",
        "delete_by_date",
        "fetch_row",
        "execute",
    )


def test_the_exact_decorated_class_is_its_own_port() -> None:
    instance = Facade()

    assert port_of(instance) is instance


def test_a_subclass_has_no_port() -> None:
    assert port_of(Child()) is None


def test_an_undecorated_class_has_no_port() -> None:
    assert port_of(Undecorated()) is None
    assert port_of(Slotted()) is None


def test_a_data_method_swapped_on_the_instance_has_no_port(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    instance = Facade()
    assert port_of(instance) is instance

    monkeypatch.setattr(instance, "select", instance.select)

    assert port_of(instance) is None


def test_a_data_method_swapped_on_the_class_has_no_port(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    instance = Facade()
    assert port_of(instance) is instance

    monkeypatch.setattr(Facade, "select", _method("other"))

    assert port_of(instance) is None
