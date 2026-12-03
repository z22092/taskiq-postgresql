"""
``driver=`` takes a driver instance as well as a name, without a database.

An instance is used as it is: the component neither copies it nor builds
another driver around it, so two components given the same instance share its
handle. Connection options go to the instance's own constructor, so a component
that gets both refuses, and the refusal quotes none of what it was given.
"""

from __future__ import annotations

from typing import Any

import pytest

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.core.registry import driver_registry
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from taskiq_postgresql.scheduler_source import PostgresqlSchedulerSource
from tests.helpers import word
from tests.unit.fake_port import FakePort

DSN = "postgresql://u@localhost/db"
KINDS = ["broker", "result_backend", "scheduler_source"]
BUNDLED = ["asyncpg", "psqlpy", "psycopg"]
COMPONENTS = {
    "broker": PostgresqlBroker,
    "result_backend": PostgresqlResultBackend,
    "scheduler_source": PostgresqlSchedulerSource,
}


def _build(kind: str, driver: Any, dsn: str = DSN, **options: Any) -> Any:
    """Build a component of ``kind`` on ``driver``, with connection options."""
    if kind == "broker":
        return PostgresqlBroker(dsn, driver=driver, connection_kwargs=options or None)
    if kind == "result_backend":
        return PostgresqlResultBackend(dsn, driver=driver, **options)
    return PostgresqlSchedulerSource(dsn, driver=driver, **options)


def _instance(name: str) -> Any:
    """Return a new driver: the stand-in, or the bundled driver called ``name``."""
    return FakePort() if name == "fake" else driver_registry().load(name)()


class _CodecOnly:
    """The codec of a driver without the rest: it cannot hand out a handle."""

    name = "codec-only"

    def encode(self, value: object, type_: object) -> object:
        return value

    def decode(self, value: object, type_: object) -> object:
        return value


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("name", ["fake", *BUNDLED])
def test_an_instance_is_used_as_is(kind: str, name: str) -> None:
    driver = _instance(name)

    component = _build(kind, driver)

    # The very object, not a copy and not a wrapper around it.
    assert component.driver is driver
    assert component._store.driver is driver


@pytest.mark.parametrize("kind", KINDS)
def test_an_instance_with_connection_options_is_refused(kind: str) -> None:
    driver = FakePort()

    with pytest.raises(TypeError) as caught:
        _build(kind, driver, application_name="x")

    text = str(caught.value)
    # It says whose options these are and where they go; the class name is the
    # component's, as the user wrote it.
    assert COMPONENTS[kind].__name__ in text
    assert "constructor" in text
    # The driver was not touched.
    assert driver.acquired == []


@pytest.mark.parametrize("kind", KINDS)
def test_the_refusal_of_options_quotes_none_of_them(kind: str) -> None:
    password, token, secret_in_dsn = word(), word(), word()
    dsn = f"postgresql://u:{secret_in_dsn}@localhost/db"

    with pytest.raises(TypeError) as caught:
        _build(kind, FakePort(), dsn, password=password, auth_token=token)

    error = caught.value
    # The refusal this test is about, so that an unrelated TypeError cannot
    # pass for it.
    assert COMPONENTS[kind].__name__ in str(error)
    assert "constructor" in str(error)
    secrets = (password, token, secret_in_dsn, "password", "auth_token")
    shown = [str(error), repr(error), repr(error.args)]
    for secret in secrets:
        for text in shown:
            assert secret not in text
    assert error.__cause__ is None
    assert error.__context__ is None
    # The helper that raises it holds neither the options nor the string.
    frame = error.__traceback__
    while frame is not None:
        if frame.tb_frame.f_globals.get("__name__") == (
            "taskiq_postgresql.core.stores.schema"
        ):
            local = repr(frame.tb_frame.f_locals)
            for secret in secrets:
                assert secret not in local
        frame = frame.tb_next


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize(
    "choice",
    [
        pytest.param(42, id="int"),
        pytest.param(None, id="none"),
        pytest.param(b"asyncpg", id="bytes"),
        pytest.param(["asyncpg"], id="list"),
        pytest.param(object(), id="object"),
        pytest.param(_CodecOnly(), id="codec-only"),
        pytest.param(FakePort, id="a-class-not-an-instance"),
    ],
)
def test_anything_but_a_name_or_a_driver_is_refused(kind: str, choice: Any) -> None:
    with pytest.raises(TypeError) as caught:
        _build(kind, choice)

    text = str(caught.value)
    assert COMPONENTS[kind].__name__ in text
    assert "Driver" in text


def test_the_class_of_a_bundled_driver_is_not_a_driver() -> None:
    # Its attributes make it look like one to ``isinstance``; it is the
    # constructor, and a call is missing.
    with pytest.raises(TypeError) as caught:
        PostgresqlBroker(DSN, driver=driver_registry().load("asyncpg"))  # type: ignore[arg-type]

    assert "instance" in str(caught.value)


@pytest.mark.parametrize("name", BUNDLED)
def test_two_components_with_one_dsn_share_the_instance_s_handle(name: str) -> None:
    driver = _instance(name)
    backend = _build("result_backend", driver)
    source = _build("scheduler_source", driver)
    broker = _build("broker", driver)

    assert backend.driver is source.driver is broker.driver is driver
    # What each component's store asks of the instance at startup, with the
    # string the component holds: one handle, one more holder for each ask.
    handles = [driver.acquire(component.dsn) for component in (backend, source, broker)]

    assert handles[0] is handles[1] is handles[2]


@pytest.mark.anyio
@pytest.mark.parametrize("name", BUNDLED)
async def test_another_dsn_on_a_shared_instance_is_refused(name: str) -> None:
    driver = _instance(name)
    secret = word()
    backend = _build("result_backend", driver)
    other = _build(
        "scheduler_source",
        driver,
        f"postgresql://u:{secret}@elsewhere/db",
    )
    held = driver.acquire(backend.dsn)

    try:
        with pytest.raises(ValueError, match="another connection source") as caught:
            driver.acquire(other.dsn)
    finally:
        await held.release(timeout=None)

    # The refusal does not quote the string that was refused.
    assert secret not in str(caught.value)
    assert "elsewhere" not in str(caught.value)


class _Plugin:
    """The entry-point attributes the registry reads of a third-party driver."""

    name = "acme"
    dist = None
    extras: list[str] = []  # noqa: RUF012

    def __init__(self, factory: Any) -> None:
        self._factory = factory

    def load(self) -> Any:
        return self._factory


@pytest.mark.parametrize("kind", KINDS)
def test_a_plugin_whose_factory_returns_no_driver_is_named_at_construction(
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    password, in_dsn = word(), word()
    monkeypatch.setattr(
        "taskiq_postgresql.core.registry.entry_points",
        lambda *, group: [_Plugin(lambda **options: object())],
    )

    with pytest.raises(TypeError) as caught:
        _build(kind, "acme", f"postgresql://u:{in_dsn}@localhost/db", password=password)

    error = caught.value
    # Which plugin, which component, and what the factory had to return.
    assert "'acme'" in str(error)
    assert COMPONENTS[kind].__name__ in str(error)
    assert "Driver" in str(error)
    for secret in (password, in_dsn, "password"):
        for text in (str(error), repr(error), repr(error.args)):
            assert secret not in text
    assert error.__cause__ is None


@pytest.mark.parametrize(
    ("name", "key"),
    [
        ("asyncpg", "listen_options"),
        ("psqlpy", "listen_options"),
        ("psycopg", "listen_options"),
        ("psqlpy", "listen_probe_timeout"),
        ("psycopg", "listen_probe_timeout"),
    ],
)
def test_the_broker_names_an_option_it_sets_itself(name: str, key: str) -> None:
    value = word()

    with pytest.raises(TypeError) as caught:
        PostgresqlBroker(
            DSN,
            driver=name,  # type: ignore[arg-type]
            connection_kwargs={key: value},
        )

    text = str(caught.value)
    # The key at fault, the component, and no internal function; never the value.
    assert repr(key) in text
    assert "PostgresqlBroker" in text
    assert "resolve_driver" not in text
    for shown in (text, repr(caught.value), repr(caught.value.args)):
        assert value not in shown
