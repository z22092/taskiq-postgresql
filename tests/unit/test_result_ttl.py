"""
Deleting old results, without a database.

The options the backend accepts at construction, and the timer that runs
``cleanup()``. The statements ``cleanup()`` itself sends are pinned with the
other statements the components send, in ``test_component_driver_calls.py``;
the timer runs here over the same stand-in of the driver port.
"""

import asyncio
import logging
import math
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

from taskiq_postgresql.core.stores.schema import schema_store
from taskiq_postgresql.result_backend import PostgresqlResultBackend
from tests.unit.fake_port import FakePort, catalog_text
from tests.unit.test_component_driver_calls import (
    CLEANED,
    RESULTS_LOGGER,
    answer_catalog,
    catalog_statement,
    fetches,
    make_result_backend,
)

DSN = "postgresql://u@localhost/db"
HUNDRED_YEARS = 36525 * 86400
MAX_BATCH = 2**31 - 1


def build(**options: Any) -> PostgresqlResultBackend[Any]:
    return PostgresqlResultBackend(DSN, **options)


def test_nothing_is_deleted_by_default_and_the_timer_settings_are_set() -> None:
    backend = build()

    assert backend.result_ttl is None
    assert backend.cleanup_interval == 3600.0  # noqa: PLR2004
    assert backend.cleanup_batch_size == 1000  # noqa: PLR2004


@pytest.mark.parametrize(
    ("given", "seconds"),
    [
        (timedelta(hours=2), 7200.0),
        (timedelta(days=7), 604800.0),
        (90, 90.0),
        (0.5, 0.5),
    ],
)
def test_the_ttl_is_kept_as_seconds(given: Any, seconds: float) -> None:
    backend = build(result_ttl=given)

    assert backend.result_ttl == seconds
    assert type(backend.result_ttl) is float


@pytest.mark.parametrize(
    ("given", "seconds"),
    [(timedelta(minutes=5), 300.0), (10, 10.0), (None, None)],
)
def test_the_interval_is_kept_as_seconds_or_none(
    given: Any,
    seconds: Any,
) -> None:
    backend = build(result_ttl=60, cleanup_interval=given)

    assert backend.cleanup_interval == seconds


@pytest.mark.parametrize(
    "value",
    [0, -1, 0.0, math.nan, math.inf, True, "1h", b"60", timedelta(0), timedelta(-1)],
)
def test_a_ttl_that_is_not_a_duration_above_zero_is_refused(value: Any) -> None:
    with pytest.raises(ValueError, match="result_ttl"):
        build(result_ttl=value)


@pytest.mark.parametrize(
    "value",
    [0, -1, math.nan, math.inf, True, "1h", timedelta(0)],
)
def test_an_interval_that_is_not_a_duration_above_zero_is_refused(
    value: Any,
) -> None:
    with pytest.raises(ValueError, match="cleanup_interval"):
        build(result_ttl=60, cleanup_interval=value)


@pytest.mark.parametrize("value", [0, -1, True, False, 1.5, "10", None, 2**31])
def test_a_batch_size_that_is_not_an_int_from_1_to_2_to_the_31_less_1_is_refused(
    value: Any,
) -> None:
    with pytest.raises(ValueError, match="cleanup_batch_size"):
        build(result_ttl=60, cleanup_batch_size=value)


@pytest.mark.parametrize("value", [1, 1000, MAX_BATCH])
def test_a_batch_size_inside_the_range_is_kept(value: int) -> None:
    assert build(result_ttl=60, cleanup_batch_size=value).cleanup_batch_size == value


def test_a_ttl_of_a_hundred_years_is_the_most_it_takes() -> None:
    assert build(result_ttl=HUNDRED_YEARS).result_ttl == float(HUNDRED_YEARS)
    assert build(result_ttl=timedelta(seconds=HUNDRED_YEARS)).result_ttl == float(
        HUNDRED_YEARS,
    )


@pytest.mark.parametrize(
    "value",
    [HUNDRED_YEARS + 1, timedelta(seconds=HUNDRED_YEARS + 1), 10**9 * 86400],
)
def test_a_ttl_beyond_a_hundred_years_is_refused_by_name(value: Any) -> None:
    # now() minus the interval would leave the range of timestamptz.
    with pytest.raises(ValueError, match="result_ttl") as caught:
        build(result_ttl=value)

    assert "100 years" in str(caught.value)


def test_a_refused_ttl_and_batch_size_name_the_constructors_argument() -> None:
    # The catalog's checks give the rule; the text names the constructor's
    # argument, not the catalog's "seconds" and "batch size".
    with pytest.raises(ValueError) as ttl:
        build(result_ttl=HUNDRED_YEARS + 1)
    with pytest.raises(ValueError) as batch:
        build(result_ttl=60, cleanup_batch_size=0)
    with pytest.raises(ValueError) as boolean:
        build(result_ttl=60, cleanup_batch_size=True)

    assert str(ttl.value) == (
        f"result_ttl must be at most 100 years, got {HUNDRED_YEARS + 1}"
    )
    assert str(batch.value) == (
        f"cleanup_batch_size must be an int from 1 to {MAX_BATCH}, got 0"
    )
    assert str(boolean.value) == (
        f"cleanup_batch_size must be an int from 1 to {MAX_BATCH}, got True"
    )


def test_a_bad_value_is_refused_before_a_driver_is_built() -> None:
    # The check is the constructor's own: no connection is made to find out.
    with pytest.raises(ValueError, match="result_ttl"):
        PostgresqlResultBackend("postgresql://u@invalid.invalid/db", result_ttl=-1)


def test_a_refused_value_is_not_echoed_whole() -> None:
    with pytest.raises(ValueError, match="cleanup_interval") as caught:
        build(result_ttl=60, cleanup_interval="x" * 500)

    assert "x" * 100 not in str(caught.value)


class FakeClock:
    """
    A stand-in for the ``sleep`` the timer awaits.

    It records each delay and returns at once, for the first ``runs`` sleeps;
    the next one parks until it is cancelled, so a test reads a steady state.
    """

    def __init__(self, runs: int) -> None:
        self.runs = runs
        self.delays: list[float] = []

    async def sleep(self, delay: float) -> None:
        """Record ``delay`` and return, or park once the runs are used up."""
        self.delays.append(delay)
        if len(self.delays) > self.runs:
            await asyncio.Event().wait()
        await asyncio.sleep(0)

    @property
    def parked(self) -> bool:
        """Tell whether the timer is waiting on the sleep that never returns."""
        return len(self.delays) > self.runs


async def until(check: Callable[[], bool]) -> None:
    """Yield to the loop until ``check`` holds; a bounded number of turns."""
    for _ in range(500):
        if check():
            return
        await asyncio.sleep(0)
    raise AssertionError("the condition never held")


def with_clock(monkeypatch: pytest.MonkeyPatch, runs: int) -> FakeClock:
    """Replace the timer's sleep, and its jitter with half the interval."""
    clock = FakeClock(runs)
    monkeypatch.setattr("taskiq_postgresql.result_backend.sleep", clock.sleep)
    monkeypatch.setattr(
        "taskiq_postgresql.result_backend.random.uniform",
        lambda low, high: (low + high) / 2,
    )
    return clock


def timer_backend(
    **options: Any,
) -> tuple[PostgresqlResultBackend[Any], FakePort]:
    """A backend with a ttl and an interval, over a driver that answers."""
    options = {"result_ttl": 60, "cleanup_interval": 10, **options}
    backend, port = make_result_backend(**options)
    schema = schema_store(backend).schema
    read = catalog_statement(backend)

    def answer(statement: Any, params: Any) -> list[dict[str, Any]]:
        # The startup reads the catalog; every other statement is a cleanup.
        if statement.text == read:
            return [{"catalog": catalog_text(schema, len(schema.steps))}]
        return [dict(CLEANED)]

    port.connection_.answer = answer
    return backend, port


@pytest.mark.anyio
async def test_the_timer_when_it_starts__then_it_waits_a_jitter_then_the_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = with_clock(monkeypatch, runs=3)
    backend, port = timer_backend()

    await backend.startup()
    await until(lambda: clock.parked)

    # The first wait is the jitter, within the interval; then the interval.
    assert clock.delays == [5.0, 10.0, 10.0, 10.0]
    assert fetches(backend, port) == 3  # noqa: PLR2004
    await backend.shutdown()


@pytest.mark.anyio
async def test_the_timer_draws_its_jitter_between_zero_and_the_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = with_clock(monkeypatch, runs=0)
    drawn: list[tuple[float, float]] = []

    def uniform(low: float, high: float) -> float:
        drawn.append((low, high))
        return high

    monkeypatch.setattr("taskiq_postgresql.result_backend.random.uniform", uniform)
    backend, _ = timer_backend(cleanup_interval=timedelta(minutes=2))

    await backend.startup()
    await until(lambda: clock.parked)

    assert drawn == [(0, 120.0)]
    assert clock.delays == [120.0]
    await backend.shutdown()


@pytest.mark.anyio
async def test_the_timer_when_a_run_fails__then_it_logs_the_type_and_goes_on(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = with_clock(monkeypatch, runs=2)
    backend, port = timer_backend()

    with caplog.at_level(logging.INFO, logger=RESULTS_LOGGER):
        await backend.startup()
        # Set once the startup read the catalog; the timer has not run yet.
        port.connection_.error = RuntimeError("postgresql://user:hunter2@host/db")
        await until(lambda: fetches(backend, port) == 1)
        port.connection_.error = None
        await until(lambda: clock.parked)
        await backend.shutdown()

    assert fetches(backend, port) == 2  # noqa: PLR2004
    failures = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(failures) == 1
    assert "RuntimeError" in failures[0].getMessage()
    # Neither the message of the error nor a traceback reaches the log.
    assert "hunter2" not in caplog.text
    assert failures[0].exc_info is None
    assert failures[0].exc_text is None


@pytest.mark.anyio
async def test_the_timer_when_it_is_cancelled__then_the_cancel_is_not_swallowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = with_clock(monkeypatch, runs=0)
    backend, _ = timer_backend()

    await backend.startup()
    await until(lambda: clock.parked)
    task = backend._cleanup_task
    assert task is not None

    await backend.shutdown()

    assert task.cancelled()


@pytest.mark.anyio
async def test_the_timer_when_the_backend_shuts_down__then_it_stops_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = with_clock(monkeypatch, runs=1)
    backend, port = timer_backend()
    await backend.startup()
    await until(lambda: clock.parked)
    task = backend._cleanup_task
    assert task is not None
    stopped_when_closed: list[bool] = []
    original = port.handle.release

    async def release(*, timeout: Any) -> None:
        stopped_when_closed.append(task.done())
        await original(timeout=timeout)

    monkeypatch.setattr(port.handle, "release", release)
    before = fetches(backend, port)

    await backend.shutdown()
    for _ in range(20):
        await asyncio.sleep(0)

    assert stopped_when_closed == [True]
    assert fetches(backend, port) == before
    assert backend._cleanup_task is None
    # The handle is the last thing given back: nothing runs on the pool after.
    assert port.handle.releases == [None]
    assert port.events[-1] == "pool.closed"


@pytest.mark.anyio
async def test_the_timer_when_the_backend_starts_twice__then_there_is_one_timer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = with_clock(monkeypatch, runs=0)
    backend, _ = timer_backend()

    await backend.startup()
    first = backend._cleanup_task
    await backend.startup()
    await until(lambda: clock.parked)

    assert first is not None
    assert backend._cleanup_task is first
    assert clock.delays == [5.0]
    await backend.shutdown()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "options",
    [
        {"result_ttl": None, "cleanup_interval": 10},
        {"result_ttl": 60, "cleanup_interval": None},
        {},
    ],
)
async def test_the_timer_without_a_ttl_or_an_interval__then_there_is_none(
    monkeypatch: pytest.MonkeyPatch,
    options: dict[str, Any],
) -> None:
    clock = with_clock(monkeypatch, runs=5)
    backend, port = make_result_backend(**options)
    answer_catalog(backend, port)
    tasks_before = asyncio.all_tasks()

    await backend.startup()
    for _ in range(20):
        await asyncio.sleep(0)

    assert asyncio.all_tasks() == tasks_before
    assert clock.delays == []
    # The startup only checks the table: no cleanup statement is sent.
    assert port.connection_.calls == [(catalog_statement(backend), ())]
    assert fetches(backend, port) == 0
    await backend.shutdown()


@pytest.mark.anyio
async def test_the_timer_when_the_backend_shuts_down__then_no_task_is_left(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = with_clock(monkeypatch, runs=0)
    tasks_before = asyncio.all_tasks()
    backend, _ = timer_backend()

    await backend.startup()
    await until(lambda: clock.parked)
    await backend.shutdown()

    assert asyncio.all_tasks() == tasks_before


class PrivilegeError(Exception):
    """A stand-in for a driver's own error: it carries a SQLSTATE."""

    def __init__(self, message: str, sqlstate: Any = "42501") -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


# A fake value that stands for a DSN or a row inside an error message.
LEAKED = "swordfish-1f3c"


async def warning_of(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: BaseException,
) -> str:
    """Run the timer once over a driver that raises ``error``; return its warning."""
    clock = with_clock(monkeypatch, runs=1)
    backend, port = timer_backend()

    with caplog.at_level(logging.INFO, logger=RESULTS_LOGGER):
        await backend.startup()
        # Set once the startup read the catalog; the timer has not run yet.
        port.connection_.error = error
        await until(lambda: clock.parked)
        await backend.shutdown()

    failures = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(failures) == 1
    assert failures[0].exc_info is None
    assert failures[0].exc_text is None
    assert LEAKED not in caplog.text
    return failures[0].getMessage()


def wrapped(cause: BaseException) -> RuntimeError:
    """An error that wraps ``cause`` the way psycopg and psqlpy wrap a failure."""
    error = RuntimeError(f"wrapper of {LEAKED}")
    error.__cause__ = cause
    return error


@pytest.mark.anyio
async def test_the_timer_when_the_error_wraps_a_cause__then_it_names_both_and_sqlstate(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    message = await warning_of(
        monkeypatch,
        caplog,
        wrapped(PrivilegeError(f"permission denied for {LEAKED}")),
    )

    assert "RuntimeError" in message
    assert "PrivilegeError" in message
    assert "42501" in message


@pytest.mark.anyio
async def test_the_timer_when_the_error_carries_the_sqlstate__then_it_is_logged(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # asyncpg raises its own error, with the SQLSTATE on it and no cause.
    message = await warning_of(
        monkeypatch,
        caplog,
        PrivilegeError(f"permission denied for {LEAKED}"),
    )

    assert "PrivilegeError" in message
    assert "42501" in message


@pytest.mark.anyio
async def test_the_timer_when_the_cause_has_no_sqlstate__then_it_names_the_types_only(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # psqlpy exposes no SQLSTATE: nothing is promised, nothing invented.
    message = await warning_of(
        monkeypatch,
        caplog,
        wrapped(ConnectionResetError(LEAKED)),
    )

    assert "RuntimeError" in message
    assert "ConnectionResetError" in message
    assert "SQLSTATE" not in message.upper()


@pytest.mark.anyio
@pytest.mark.parametrize("sqlstate", [None, 42501, "4250", "425010", b"42501"])
async def test_the_timer_when_the_sqlstate_is_not_5_characters__then_it_is_left_out(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    sqlstate: Any,
) -> None:
    message = await warning_of(
        monkeypatch,
        caplog,
        wrapped(PrivilegeError("denied", sqlstate=sqlstate)),
    )

    assert "PrivilegeError" in message
    assert "SQLSTATE" not in message.upper()


@pytest.mark.anyio
async def test_the_timer_when_the_cause_is_the_context__then_it_names_the_context(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    try:
        try:
            raise PrivilegeError(f"permission denied for {LEAKED}")
        except PrivilegeError:
            raise RuntimeError(LEAKED) from None
    except RuntimeError as suppressed:
        hidden = suppressed
    try:
        try:
            raise PrivilegeError(f"permission denied for {LEAKED}")
        except PrivilegeError:
            raise RuntimeError(LEAKED)  # noqa: B904
    except RuntimeError as implicit:
        chained = implicit

    shown = await warning_of(monkeypatch, caplog, chained)
    caplog.clear()
    left_out = await warning_of(monkeypatch, caplog, hidden)

    # ``raise ... from None`` hides the context; an implicit one is shown.
    assert "PrivilegeError" in shown
    assert "42501" in shown
    assert "PrivilegeError" not in left_out
    assert "42501" not in left_out


@pytest.mark.anyio
async def test_the_timer_when_the_cause_has_a_cause__then_only_one_level_is_named(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    deepest = ConnectionAbortedError(LEAKED)
    middle = PrivilegeError("denied")
    middle.__cause__ = deepest

    message = await warning_of(monkeypatch, caplog, wrapped(middle))

    assert "PrivilegeError" in message
    assert "ConnectionAbortedError" not in message


@pytest.mark.anyio
async def test_shutdown_when_the_wait_for_the_timer_raises__then_the_pool_is_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = with_clock(monkeypatch, runs=0)
    backend, port = timer_backend()
    await backend.startup()
    await until(lambda: clock.parked)

    async def wait(tasks: Any, **options: Any) -> None:
        # What asyncio raises for a task of a loop that is already closed.
        raise RuntimeError("Event loop is closed")

    monkeypatch.setattr("taskiq_postgresql.result_backend.wait", wait)

    with pytest.raises(RuntimeError, match="Event loop is closed"):
        await backend.shutdown()

    assert port.handle.releases == [None]
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"
    assert backend._cleanup_task is None


@pytest.mark.anyio
async def test_shutdown_when_it_is_cancelled_while_it_waits__then_the_pool_is_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = with_clock(monkeypatch, runs=0)
    backend, port = timer_backend()
    await backend.startup()
    await until(lambda: clock.parked)
    waiting = asyncio.Event()

    async def wait(tasks: Any, **options: Any) -> None:
        waiting.set()
        await asyncio.Event().wait()

    monkeypatch.setattr("taskiq_postgresql.result_backend.wait", wait)
    stopping = asyncio.create_task(backend.shutdown())
    await waiting.wait()

    stopping.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stopping

    assert port.handle.releases == [None]
    assert port.handle.holders == 0
    assert port.events[-1] == "pool.closed"
