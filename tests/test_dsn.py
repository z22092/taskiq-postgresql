import inspect
import re
import uuid
from typing import Any, Callable, Optional, Union
from urllib.parse import urlsplit

import pytest
from taskiq import BrokerMessage, TaskiqResult

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.exceptions import DatabaseConnectionError
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from taskiq_postgresql.scheduler_source import PostgresqlSchedulerSource
from tests.helpers import (
    closed_local_port,
    connection_string_of,
    drop_and_shutdown,
    listen_connection_string_of,
)

Component = Union[
    type[PostgresqlBroker],
    type[PostgresqlResultBackend[Any]],
    type[PostgresqlSchedulerSource],
]

COMPONENTS = [
    pytest.param(PostgresqlBroker, id="broker"),
    pytest.param(PostgresqlResultBackend, id="result_backend"),
    pytest.param(PostgresqlSchedulerSource, id="scheduler_source"),
]

# Construction never connects, so the tests that only construct need no
# database.
DSN = "postgresql://postgres@localhost:5432/postgres"


class CountingDsn:
    """A callable DSN that records how often it is resolved."""

    def __init__(self, value: Optional[str]) -> None:
        self.value = value
        self.calls = 0

    def __call__(self) -> Optional[str]:
        """Return the configured value."""
        self.calls += 1
        return self.value


def assert_names_dsn_with_safe_example(message: str, component: Component) -> None:
    assert component.__name__ in message
    assert "'dsn'" in message
    example = re.search(r"postgresql://[^\s\"']+", message)
    assert example is not None, message
    assert urlsplit(example.group(0)).password is None, message


@pytest.fixture
def no_local_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Point libpq-style defaults at a closed port, never at a real server."""
    monkeypatch.setenv("PGHOST", "127.0.0.1")
    monkeypatch.setenv("PGPORT", str(closed_local_port()))


@pytest.mark.parametrize("component", COMPONENTS)
def test_dsn_is_the_required_first_parameter(component: Component) -> None:
    parameters = list(inspect.signature(component).parameters.values())

    assert parameters[0].name == "dsn"
    assert parameters[0].default is inspect.Parameter.empty


@pytest.mark.parametrize("component", COMPONENTS)
@pytest.mark.parametrize(
    ("kwargs", "shows_example"),
    [
        # Python itself rejects the call, so the message is Python's.
        pytest.param({}, False, id="omitted"),
        # What ``os.environ.get`` returns for an unset variable.
        pytest.param({"dsn": None}, True, id="none"),
        pytest.param({"dsn": ""}, True, id="empty"),
        pytest.param({"dsn": "  "}, True, id="blank"),
    ],
)
def test_when_dsn_is_missing__then_construction_fails(
    component: Component,
    kwargs: dict[str, Any],
    shows_example: bool,
) -> None:
    with pytest.raises(TypeError) as error:
        component(**kwargs)

    message = str(error.value)
    assert component.__name__ in message
    assert "'dsn'" in message
    if shows_example:
        assert_names_dsn_with_safe_example(message, component)


@pytest.mark.parametrize("component", COMPONENTS)
def test_when_dsn_is_positional__then_it_is_used(component: Component) -> None:
    assert component(DSN).dsn == DSN


@pytest.mark.anyio
@pytest.mark.usefixtures("no_local_fallback")
@pytest.mark.parametrize("component", COMPONENTS)
@pytest.mark.parametrize("value", [None, "", "  "], ids=["none", "empty", "blank"])
async def test_when_dsn_callable_returns_nothing__then_startup_fails(
    component: Component,
    value: Optional[str],
) -> None:
    instance = component(dsn=CountingDsn(value))

    with pytest.raises(TypeError) as error:
        await instance.startup()

    assert_names_dsn_with_safe_example(str(error.value), component)


class DsnObject:
    """Stands in for a DSN type whose repr() prints the password."""

    def __init__(self, url: str) -> None:
        self.url = url

    def __repr__(self) -> str:
        return f"DsnObject({self.url!r})"


@pytest.fixture
def secret() -> str:
    """A password-like marker, unique per test, that must never be echoed."""
    return uuid.uuid4().hex


def url_with_password(secret: str) -> str:
    # Assembled at run time so no credential-shaped literal is in the source.
    return "postgresql://" + "user" + ":" + secret + "@" + "db.invalid/app"


@pytest.mark.parametrize("component", COMPONENTS)
def test_when_dsn_is_an_object__then_the_error_does_not_echo_it(
    component: Component,
    secret: str,
) -> None:
    with pytest.raises(TypeError) as error:
        component(dsn=DsnObject(url_with_password(secret)))  # type: ignore[arg-type]

    message = str(error.value)
    assert secret not in message
    assert "DsnObject" in message
    assert_names_dsn_with_safe_example(message, component)


@pytest.mark.anyio
@pytest.mark.usefixtures("no_local_fallback")
@pytest.mark.parametrize("component", COMPONENTS)
@pytest.mark.parametrize("kind", ["bytes", "object"])
async def test_when_dsn_callable_returns_a_non_str__then_the_error_does_not_echo_it(
    component: Component,
    kind: str,
    secret: str,
) -> None:
    url = url_with_password(secret)
    value: Any = url.encode() if kind == "bytes" else DsnObject(url)
    instance = component(dsn=lambda: value)

    with pytest.raises(TypeError) as error:
        await instance.startup()

    message = str(error.value)
    assert secret not in message
    assert type(value).__name__ in message
    assert_names_dsn_with_safe_example(message, component)


async def _use_broker(broker: PostgresqlBroker) -> None:
    # A round trip on the broker's own connections, which the resolved DSN
    # opened: the store raises when a connection fails, where listen() logs it.
    payload = b"callable-dsn"
    await broker.kick(
        BrokerMessage(
            task_id=uuid.uuid4().hex,
            task_name=uuid.uuid4().hex,
            message=payload,
            labels={},
        ),
    )
    claimed = await broker._store.claim_due(broker.channel_name)
    assert claimed is not None
    assert bytes(claimed[broker.columns.message.name]) == payload
    assert await broker._store.claim_due(broker.channel_name) is None


async def _use_result_backend(backend: PostgresqlResultBackend[Any]) -> None:
    task_id = uuid.uuid4().hex
    result: TaskiqResult[str] = TaskiqResult(
        is_err=False,
        log=None,
        return_value="resolved",
        execution_time=0.1,
    )
    await backend.set_result(task_id, result)
    assert (await backend.get_result(task_id)).return_value == "resolved"


async def _use_scheduler_source(source: PostgresqlSchedulerSource) -> None:
    assert await source.get_schedules() == []


USES: dict[str, Callable[[Any], Any]] = {
    "PostgresqlBroker": _use_broker,
    "PostgresqlResultBackend": _use_result_backend,
    "PostgresqlSchedulerSource": _use_scheduler_source,
}


@pytest.mark.anyio
@pytest.mark.parametrize("component", COMPONENTS)
async def test_when_dsn_is_callable__then_startup_resolves_it_once(
    component: Component,
    postgresql_dsn: str,
    postgres_table: str,
    driver: str,
) -> None:
    dsn = CountingDsn(postgresql_dsn)
    kwargs: dict[str, Any] = {"table_name": postgres_table, "driver": driver}
    if component is PostgresqlBroker:
        kwargs["channel_name"] = f"{postgres_table}_channel"
    instance = component(dsn=dsn, run_migrations=True, **kwargs)
    assert dsn.calls == 0

    await instance.startup()
    try:
        assert dsn.calls == 1
        assert connection_string_of(instance) == postgresql_dsn
        if isinstance(instance, PostgresqlBroker):
            assert listen_connection_string_of(instance) == postgresql_dsn
        await USES[component.__name__](instance)
    finally:
        await drop_and_shutdown(instance, postgres_table)


@pytest.mark.anyio
async def test_when_dsn_is_callable__then_drivers_do_not_connect_before_startup(
    driver: str,
) -> None:
    dsn = CountingDsn(DSN)
    backend: PostgresqlResultBackend[Any] = PostgresqlResultBackend(
        dsn=dsn,
        driver=driver,
    )

    with pytest.raises(DatabaseConnectionError, match=r"startup\(\)"):
        await backend.is_result_ready(uuid.uuid4().hex)
    assert dsn.calls == 0
