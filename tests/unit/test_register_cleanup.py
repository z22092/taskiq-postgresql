"""
``register_cleanup``, without a database.

Brokers are built with no connection (the constructors open nothing), so what
is checked is what the call registers and refuses. The new names are imported
inside the tests: the file collects, and each test fails on its own, where
``register_cleanup`` does not exist yet.
"""

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from taskiq import InMemoryBroker
from taskiq.abc.broker import AsyncBroker
from taskiq.result_backends.dummy import DummyResultBackend
from taskiq.schedule_sources import LabelScheduleSource

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.result_backend import PostgresqlResultBackend

DSN = "postgresql://u@localhost/db"
CRON = "0 3 * * *"
DEFAULT_NAME = "taskiq_postgresql:cleanup_results"
COUNT = 7


def register(broker: AsyncBroker, **options: Any) -> Any:
    """Call ``register_cleanup`` (imported late, so a missing module fails here)."""
    from taskiq_postgresql.cleanup import register_cleanup  # noqa: PLC0415

    return register_cleanup(broker, **options)


def make_backend(**options: Any) -> PostgresqlResultBackend[Any]:
    """A backend that is ready to be registered: a ttl and no timer."""
    options.setdefault("result_ttl", timedelta(days=7))
    options.setdefault("cleanup_interval", None)
    return PostgresqlResultBackend(DSN, **options)


def make_broker(**options: Any) -> InMemoryBroker:
    return InMemoryBroker().with_result_backend(make_backend(**options))


def test_the_default_name_is_the_one_in_the_module() -> None:
    from taskiq_postgresql.cleanup import CLEANUP_TASK_NAME  # noqa: PLC0415

    assert DEFAULT_NAME == CLEANUP_TASK_NAME


def test_register_when_only_cron_is_given__then_one_cron_schedule_is_labelled() -> None:
    broker = make_broker()

    task = register(broker, cron=CRON)

    assert task.task_name == DEFAULT_NAME
    assert task.labels == {"schedule": [{"cron": CRON}]}
    assert "cron_offset" not in task.labels["schedule"][0]


@pytest.mark.parametrize("offset", ["Europe/Lisbon", timedelta(hours=1)])
def test_register_when_an_offset_is_given__then_the_schedule_carries_it(
    offset: Any,
) -> None:
    broker = make_broker()

    task = register(broker, cron=CRON, cron_offset=offset)

    assert task.labels == {"schedule": [{"cron": CRON, "cron_offset": offset}]}


def test_register_when_a_name_is_given__then_the_task_has_that_name() -> None:
    broker = make_broker()

    task = register(broker, cron=CRON, task_name="my_app:purge")

    assert task.task_name == "my_app:purge"
    assert set(broker.get_all_tasks()) == {"my_app:purge"}


def test_register_when_the_broker_is_a_postgresql_broker__then_it_registers() -> None:
    broker = PostgresqlBroker(DSN).with_result_backend(make_backend())

    task = register(broker, cron=CRON)

    assert broker.get_all_tasks() == {DEFAULT_NAME: task}


def test_register_then_it_returns_the_task_the_broker_finds_by_name() -> None:
    broker = make_broker()

    task = register(broker, cron=CRON)

    assert broker.find_task(DEFAULT_NAME) is task
    assert task.broker is broker


@pytest.mark.parametrize(
    ("options", "offset"),
    [
        ({}, None),
        ({"cron_offset": "Europe/Lisbon"}, "Europe/Lisbon"),
        ({"cron_offset": timedelta(hours=1)}, timedelta(hours=1)),
    ],
)
@pytest.mark.anyio
async def test_label_schedule_source_when_it_reads_the_broker__then_it_finds_the_cron(
    options: Any,
    offset: Any,
) -> None:
    broker = make_broker()
    register(broker, cron=CRON, **options)
    source = LabelScheduleSource(broker)

    await source.startup()
    (schedule,) = await source.get_schedules()

    # Not its labels: on taskiq 0.11.7 they still hold the schedule key.
    assert schedule.task_name == DEFAULT_NAME
    assert schedule.cron == CRON
    assert schedule.cron_offset == offset


@pytest.mark.anyio
async def test_the_task_when_it_runs__then_it_calls_cleanup_once_and_returns_the_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = make_backend()
    broker = InMemoryBroker().with_result_backend(backend)
    calls: list[None] = []

    async def counted() -> int:
        calls.append(None)
        return COUNT

    monkeypatch.setattr(backend, "cleanup", counted)
    task = register(broker, cron=CRON)

    assert await task.original_func() == COUNT
    assert calls == [None]


def test_the_package_root_exports_register_cleanup() -> None:
    import taskiq_postgresql  # noqa: PLC0415
    from taskiq_postgresql import cleanup  # noqa: PLC0415

    assert "register_cleanup" in taskiq_postgresql.__all__
    assert taskiq_postgresql.register_cleanup is cleanup.register_cleanup


def assert_refused(
    broker: AsyncBroker,
    error: type[Exception],
    argument: str,
    **options: Any,
) -> pytest.ExceptionInfo[Exception]:
    """Check a refused call names ``argument`` and leaves the broker as it was."""
    before = dict(broker.get_all_tasks())

    with pytest.raises(error, match=argument) as caught:
        register(broker, **options)

    assert broker.get_all_tasks() == before
    return caught


@pytest.mark.parametrize(
    "broker",
    [InMemoryBroker(), PostgresqlBroker(DSN)],
    ids=["inmemory-result-backend", "no-result-backend"],
)
def test_register_when_the_backend_is_not_postgresql__then_it_raises_type_error(
    broker: AsyncBroker,
) -> None:
    caught = assert_refused(broker, TypeError, "result_backend", cron=CRON)

    assert "with_result_backend(PostgresqlResultBackend(" in str(caught.value)


def test_register_when_the_backend_has_no_ttl__then_it_raises_value_error() -> None:
    broker = make_broker(result_ttl=None)

    assert_refused(broker, ValueError, "result_ttl", cron=CRON)


@pytest.mark.parametrize(
    "options",
    [{}, {"cleanup_interval": 60}, {"cleanup_interval": timedelta(minutes=5)}],
    ids=["default", "seconds", "timedelta"],
)
def test_register_when_the_timer_is_on__then_it_raises_value_error(
    options: Any,
) -> None:
    backend = PostgresqlResultBackend(DSN, result_ttl=timedelta(days=7), **options)
    broker = InMemoryBroker().with_result_backend(backend)
    interval = backend.cleanup_interval

    caught = assert_refused(broker, ValueError, "cleanup_interval", cron=CRON)

    assert "cleanup_interval=None" in str(caught.value)
    # The backend is the caller's: a refused call never changes it.
    assert backend.cleanup_interval == interval


@pytest.mark.parametrize("cron", [None, 5, b"0 3 * * *", ["0 3 * * *"]])
def test_register_when_cron_is_not_a_string__then_it_raises_type_error(
    cron: Any,
) -> None:
    assert_refused(make_broker(), TypeError, "cron", cron=cron)


@pytest.mark.parametrize("cron", ["", " ", "\t\n"])
def test_register_when_cron_is_blank__then_it_raises_value_error(cron: str) -> None:
    assert_refused(make_broker(), ValueError, "cron", cron=cron)


@pytest.mark.parametrize("offset", [5, 1.5, b"UTC", ["UTC"], True])
def test_register_when_the_offset_is_not_a_name_or_a_timedelta__then_type_error(
    offset: Any,
) -> None:
    assert_refused(
        make_broker(), TypeError, "cron_offset", cron=CRON, cron_offset=offset
    )


@pytest.mark.parametrize("name", ["", "   "])
def test_register_when_the_name_is_empty__then_it_raises_value_error(name: str) -> None:
    assert_refused(make_broker(), ValueError, "task_name", cron=CRON, task_name=name)


@pytest.mark.parametrize("name", [5, None, b"app:purge"])
def test_register_when_the_name_is_not_a_string__then_it_raises_type_error(
    name: Any,
) -> None:
    assert_refused(make_broker(), TypeError, "task_name", cron=CRON, task_name=name)


def test_register_when_it_is_called_twice__then_the_second_call_is_refused() -> None:
    broker = make_broker()
    first = register(broker, cron=CRON)

    assert_refused(broker, ValueError, "task_name", cron=CRON)

    assert broker.find_task(DEFAULT_NAME) is first


def test_register_when_the_name_belongs_to_another_task__then_it_is_refused() -> None:
    broker = make_broker()

    async def other() -> None:
        return None

    taken = broker.register_task(other, task_name="taken")

    assert_refused(broker, ValueError, "task_name", cron=CRON, task_name="taken")

    assert broker.find_task("taken") is taken


@pytest.mark.parametrize("offset", ["Europe/Lisbn", "PT1H", "01:00:00"])
def test_register_when_the_offset_names_no_time_zone__then_it_raises_value_error(
    offset: str,
) -> None:
    # A duration string reads as a timedelta on taskiq 0.13 and as a zone name
    # on 0.11.7, where the unknown name stops the scheduler.
    caught = assert_refused(
        make_broker(), ValueError, "cron_offset", cron=CRON, cron_offset=offset
    )

    assert "timedelta" in str(caught.value)


@pytest.mark.parametrize("offset", ["Europe/Lisbon", timedelta(hours=1), None])
def test_register_when_the_offset_is_usable__then_it_registers(offset: Any) -> None:
    broker = make_broker()

    task = register(broker, cron=CRON, cron_offset=offset)

    assert broker.find_task(DEFAULT_NAME) is task


@pytest.mark.parametrize(
    "cron",
    [
        "0 3 * * *",
        "*/15 * * * *",
        "0 0-6/2 * * 1-5",
        "0,30 * * * *",
        "0 3 * * 0",
    ],
)
def test_register_when_cron_is_one_the_scheduler_reads__then_it_registers(
    cron: str,
) -> None:
    broker = make_broker()

    task = register(broker, cron=cron)

    assert task.labels == {"schedule": [{"cron": cron}]}


@pytest.mark.parametrize(
    "cron",
    [
        "*/0 * * * *",
        "0 3 * * 7",
        "60 * * * *",
        "abc * * * *",
        "0 3 * *",
        "0  3 * * *",
        "0 3 * * mon",
        "0 5-1 * * *",
        "0 3 * * 5-1",
        "*,5 * * * *",
    ],
)
def test_register_when_cron_is_one_the_scheduler_cannot_use__then_value_error(
    cron: str,
) -> None:
    # Each is a ValueError at registration: the scheduler would crash on a zero
    # step, never fire on a value out of range, or read the form as something
    # else (a name, a range that wraps, `*` inside a list).
    assert_refused(make_broker(), ValueError, "cron", cron=cron)


def test_register_when_sunday_is_seven__then_the_error_says_it_is_zero() -> None:
    caught = assert_refused(make_broker(), ValueError, "cron", cron="0 3 * * 7")

    assert "Sunday is 0" in str(caught.value)


@pytest.mark.anyio
async def test_the_task_when_the_backend_is_swapped__then_it_cleans_the_new_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, second = make_backend(), make_backend()
    calls: list[str] = []

    def counting(name: str) -> Any:
        async def cleanup() -> int:
            calls.append(name)
            return COUNT

        return cleanup

    monkeypatch.setattr(first, "cleanup", counting("first"))
    monkeypatch.setattr(second, "cleanup", counting("second"))
    broker = InMemoryBroker().with_result_backend(first)
    task = register(broker, cron=CRON)
    broker.with_result_backend(second)

    assert await task.original_func() == COUNT
    assert calls == ["second"]


@pytest.mark.anyio
async def test_the_task_when_the_backend_is_unusable__then_it_raises_type_error() -> (
    None
):
    broker = make_broker()
    task = register(broker, cron=CRON)
    broker.with_result_backend(DummyResultBackend())

    with pytest.raises(TypeError, match="result_backend"):
        await task.original_func()


@pytest.mark.anyio
async def test_the_task_when_cleanup_fails__then_the_error_leaks_no_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = make_backend()
    broker = InMemoryBroker().with_result_backend(backend)

    async def failing() -> int:
        msg = "row value 42 must not leak"
        raise RuntimeError(msg)

    monkeypatch.setattr(backend, "cleanup", failing)
    task = register(broker, cron=CRON)

    with pytest.raises(RuntimeError, match="Cleaning up old results failed") as caught:
        await task.original_func()

    assert "must not leak" not in str(caught.value)
    assert "RuntimeError" in str(caught.value)
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__
    assert caught.value.__context__ is None


@pytest.mark.anyio
async def test_the_task_when_it_is_cancelled__then_the_cancellation_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = make_backend()
    broker = InMemoryBroker().with_result_backend(backend)

    async def cancelled() -> int:
        raise asyncio.CancelledError

    monkeypatch.setattr(backend, "cleanup", cancelled)
    task = register(broker, cron=CRON)

    with pytest.raises(asyncio.CancelledError):
        await task.original_func()
