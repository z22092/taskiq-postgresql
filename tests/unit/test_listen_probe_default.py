"""
The first ``LISTEN`` of a broker has a deadline, whichever way the driver is given.

psqlpy and psycopg give up a first ``LISTEN`` that gets no answer after
``listen_probe_timeout`` seconds. A driver built on its own has 30 seconds; a
broker that is given the driver by name hands over its own ``query_timeout``,
and only to those two (asyncpg's first ``LISTEN`` has no such option).
"""

import inspect
from typing import Any

import pytest

from taskiq_postgresql import broker as broker_module
from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.core.registry import driver_registry

DSN = "postgresql://u@localhost/db"
THIRTY_SECONDS = 30.0
QUERY_TIMEOUT = 7.5
OPTIONS = {"application_name": "listen-probe"}


@pytest.mark.parametrize("name", ["psqlpy", "psycopg"])
def test_psqlpy_and_psycopg_default_the_first_listen_deadline_to_30_seconds(
    name: str,
) -> None:
    pytest.importorskip(name)
    constructor = driver_registry().load(name)

    parameter = inspect.signature(constructor).parameters["listen_probe_timeout"]

    assert parameter.default == THIRTY_SECONDS


def test_asyncpg_has_no_deadline_option_for_the_first_listen() -> None:
    pytest.importorskip("asyncpg")
    constructor = driver_registry().load("asyncpg")

    assert "listen_probe_timeout" not in inspect.signature(constructor).parameters


@pytest.mark.parametrize(
    ("name", "gets_the_deadline"),
    [("asyncpg", False), ("psqlpy", True), ("psycopg", True)],
)
def test_by_name_the_broker_hands_its_query_timeout_to_psqlpy_and_psycopg_only(
    name: str,
    gets_the_deadline: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip(name)
    from taskiq_postgresql.core.stores.schema import resolve_driver  # noqa: PLC0415

    calls: list[tuple[Any, dict[str, Any]]] = []

    def recording(choice: Any, /, **options: Any) -> Any:
        calls.append((choice, options))
        return resolve_driver(choice, **options)

    monkeypatch.setattr(broker_module, "resolve_driver", recording)

    PostgresqlBroker(
        DSN,
        driver=name,  # type: ignore[arg-type]
        query_timeout=QUERY_TIMEOUT,
        connection_kwargs=dict(OPTIONS),
    )

    ((choice, options),) = calls
    assert choice == name
    assert options["listen_options"] == OPTIONS
    if gets_the_deadline:
        assert options["listen_probe_timeout"] == QUERY_TIMEOUT
    else:
        assert "listen_probe_timeout" not in options
