"""The broker's store and its listener share one driver, one handle at a time."""

from __future__ import annotations

from typing import Any

import pytest

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.migrations import table_schema
from tests.helpers import word
from tests.unit.fake_port import FakePort, catalog_text

DSN = "postgresql://u@localhost/db"


class _Entry:
    """The entry-point attributes the registry reads of a plugin."""

    name = "acme"
    dist = None
    extras: list[str] = []  # noqa: RUF012

    def __init__(self, factory: Any) -> None:
        self._factory = factory

    def load(self) -> Any:
        return self._factory


@pytest.mark.anyio
async def test_the_store_release_leaves_the_listener_s_handle_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = FakePort()
    plugin = _Entry(lambda **options: port)
    monkeypatch.setattr(
        "taskiq_postgresql.core.registry.entry_points",
        lambda *, group: [plugin],
    )
    broker = PostgresqlBroker(DSN, driver="acme")  # ty: ignore[invalid-argument-type]
    schema = table_schema(broker)
    port.connection_.rows = [{"catalog": catalog_text(schema, len(schema.steps))}]
    await broker.startup()
    handle = port.handle
    listening = broker._store._listening
    assert listening is not None
    listener = listening.listener
    assert listener is not None

    # Two holders of one handle: the store's and the listener's.
    assert handle.holders == 2  # noqa: PLR2004
    assert port.acquired == [DSN, DSN]

    # The store lets go first, as a shutdown or a startup that fails makes it.
    await broker._store.close()

    assert handle.holders == 1
    assert "pool.closed" not in port.events
    # The listener reopens its connection on the handle it still holds.
    await listener.start()

    await broker._store.listen_stop()

    assert handle.holders == 0
    assert port.events.count("pool.closed") == 1
    assert port.events.index("pool.closed") > port.events.index("listen.on_shutdown")


@pytest.mark.anyio
@pytest.mark.parametrize("driver", ["asyncpg", "psqlpy", "psycopg"])
async def test_the_listener_before_startup_is_refused_without_the_string(
    driver: str,
) -> None:
    secret = word()
    # A callable DSN is resolved by startup(): until then the link has none, and
    # an empty string would make a driver connect to the local defaults.
    broker = PostgresqlBroker(
        lambda: f"postgresql://u:{secret}@h/d",
        driver=driver,  # ty: ignore[invalid-argument-type]
    )

    with pytest.raises(DatabaseConnectionError) as raised:
        await broker._store.listen_start(broker._channel)

    assert str(raised.value).startswith("No connection string yet")
    assert "call startup() before using the component" in str(raised.value)
    assert secret not in str(raised.value)
    assert secret not in repr(raised.value)
    assert broker._store._listening is None
