"""
The connection of a listener takes the pool's connection options by default.

A driver instance is built with the options of its pool. Its ``LISTEN``
connection is a connection of the same server, so the TLS and credential options
of the pool must reach it too: an option that stopped at the pool would leave the
listener on the library's defaults, which verify nothing for asyncpg and psqlpy.
Only what exists for the pool alone (its size, its hooks) stays out. A
``listen_options`` given replaces what is inherited. The connect function of each
library is replaced, so no test here reaches a server.
"""

from __future__ import annotations

import ssl
from typing import Any, ClassVar

import pytest
from psycopg import AsyncRawCursor

from taskiq_postgresql.drivers import (
    _asyncpg,
    _asyncpg_port,
    _psqlpy_port,
    _psycopg_port,
)
from tests.helpers import word

pytestmark = pytest.mark.anyio

# A string the drivers read; nothing ever connects to it in these tests.
DSN = "postgresql://user@localhost:1/db"


class Spy:
    """What a replaced connect function was called with, one entry per call."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def connect(self, dsn: str, **options: Any) -> object:
        """Record the options of one call and hand back a stand-in connection."""
        assert dsn == DSN
        self.calls.append(options)
        return object()


async def _hook(*_: Any) -> None:
    """Stand for a callback an option of the pool carries."""


def _asyncpg_pool_options(secret: str) -> dict[str, Any]:
    """Every option ``create_pool`` has for the pool alone, and three it shares."""
    return {
        "ssl": ssl.create_default_context(),
        "user": "app",
        "password": secret,
        "init_size": 1,
        "min_size": 1,
        "max_size": 2,
        "max_queries": 10,
        "max_inactive_connection_lifetime": 5.0,
        "connect": _hook,
        "setup": _hook,
        "init": _hook,
        "reset": _hook,
        "loop": None,
    }


async def _asyncpg_listener_options(
    monkeypatch: pytest.MonkeyPatch,
    **driver_options: Any,
) -> dict[str, Any]:
    spy = Spy()
    monkeypatch.setattr(_asyncpg, "connect", spy.connect)
    handle: Any = _asyncpg_port.AsyncpgDriver(**driver_options).acquire(DSN)
    await handle.open()
    try:
        await handle.connect_listener()
    finally:
        await handle.release(timeout=1.0)
    (options,) = spy.calls
    return options


async def test_asyncpg_listener_gets_the_connection_options_of_the_pool_and_no_other(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool_options = _asyncpg_pool_options(word())

    options = await _asyncpg_listener_options(monkeypatch, **pool_options)

    assert options == {
        "ssl": pool_options["ssl"],
        "user": "app",
        "password": pool_options["password"],
    }


async def test_asyncpg_listen_options_given_replace_what_the_pool_has(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    given = {"application_name": "listener"}

    options = await _asyncpg_listener_options(
        monkeypatch,
        listen_options=given,
        **_asyncpg_pool_options(word()),
    )

    # Not merged: the pool's TLS and credentials are not carried over.
    assert options == given


class FakePool:
    """Stand for psqlpy's ``ConnectionPool``: record the options, connect nowhere."""

    made: ClassVar[list[dict[str, Any]]] = []

    def __init__(self, dsn: str, **options: Any) -> None:
        assert dsn == DSN
        type(self).made.append(options)

    def close(self) -> None:
        """Close nothing."""


async def _psqlpy_listener_options(
    monkeypatch: pytest.MonkeyPatch,
    **driver_options: Any,
) -> dict[str, Any]:
    handle: Any = _psqlpy_port.PsqlpyDriver(**driver_options).acquire(DSN)
    await handle.open()
    # After the open, which reads the string with the real pool: from here on
    # the only pool made is the listener's.
    FakePool.made = []
    monkeypatch.setattr(_psqlpy_port, "ConnectionPool", FakePool)
    try:
        await handle.connect_listener()
    finally:
        await handle.release(timeout=1.0)
    (options,) = FakePool.made
    return options


def _psqlpy_pool_options(secret: str) -> dict[str, Any]:
    return {
        "ssl_mode": "verify-full",
        "ca_file": "ca.pem",
        "username": "app",
        "password": secret,
        "max_db_pool_size": 3,
        "conn_recycling_method": "fast",
    }


async def test_psqlpy_listener_gets_the_connection_options_of_the_pool_and_no_other(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool_options = _psqlpy_pool_options(word())

    options = await _psqlpy_listener_options(monkeypatch, **pool_options)

    assert options == {
        "ssl_mode": "verify-full",
        "ca_file": "ca.pem",
        "username": "app",
        "password": pool_options["password"],
    }


async def test_psqlpy_listen_options_given_replace_what_the_pool_has(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    given = {"application_name": "listener"}

    options = await _psqlpy_listener_options(
        monkeypatch,
        listen_options=given,
        **_psqlpy_pool_options(word()),
    )

    assert options == given


async def _psycopg_listener_options(
    monkeypatch: pytest.MonkeyPatch,
    **driver_options: Any,
) -> dict[str, Any]:
    seen: list[dict[str, Any]] = []

    async def connect(conninfo: str, **options: Any) -> object:
        assert conninfo == DSN
        seen.append(options)
        return object()

    monkeypatch.setattr(_psycopg_port.AsyncConnection, "connect", connect)
    handle: Any = _psycopg_port.PsycopgDriver(**driver_options).acquire(DSN)
    await handle.open()
    try:
        await handle.connect_listener()
    finally:
        await handle.release(timeout=1.0)
    (options,) = seen
    return options


async def test_psycopg_listener_gets_the_connection_kwargs_of_the_pool_and_no_other(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = word()

    options = await _psycopg_listener_options(
        monkeypatch,
        min_size=1,
        max_size=2,
        kwargs={"sslmode": "verify-full", "user": "app", "password": secret},
    )

    # The listener sets its cursor and autocommit itself, and nothing else of
    # the pool (its size) is a connection option.
    assert options == {
        "sslmode": "verify-full",
        "user": "app",
        "password": secret,
        "autocommit": True,
        "cursor_factory": AsyncRawCursor,
    }


async def test_psycopg_listener_ignores_the_cursor_the_pool_kwargs_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    options = await _psycopg_listener_options(
        monkeypatch,
        kwargs={"cursor_factory": object, "autocommit": False, "sslmode": "require"},
    )

    assert options == {
        "sslmode": "require",
        "autocommit": True,
        "cursor_factory": AsyncRawCursor,
    }


async def test_psycopg_listen_options_given_replace_what_the_pool_has(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    options = await _psycopg_listener_options(
        monkeypatch,
        listen_options={"application_name": "listener"},
        kwargs={"sslmode": "verify-full", "password": word()},
    )

    assert options == {
        "application_name": "listener",
        "autocommit": True,
        "cursor_factory": AsyncRawCursor,
    }


async def test_psycopg_pool_gets_its_kwargs_beside_the_cursor_it_needs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    made: ClassVar[list[dict[str, Any]]] = []

    class RecordingPool:
        def __init__(self, conninfo: str, **options: Any) -> None:
            made.append(options)

        async def close(self, timeout: float = 5.0) -> None:
            """Stand in for the pool's ``close``, which the release awaits."""

    monkeypatch.setattr(_psycopg_port, "AsyncConnectionPool", RecordingPool)
    handle = _psycopg_port.PsycopgDriver(
        min_size=1,
        kwargs={"sslmode": "require"},
    ).acquire(DSN)
    await handle.open()
    try:
        await handle.native_pool()
    finally:
        await handle.release(timeout=1.0)

    (options,) = made
    assert options["kwargs"] == {
        "sslmode": "require",
        "cursor_factory": AsyncRawCursor,
    }
    assert options["min_size"] == 1
    assert options["open"] is False
