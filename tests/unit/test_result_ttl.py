"""
The options that delete old results: what the backend accepts at construction.

Nothing here needs a database. The calls the timer and ``cleanup()`` make are
pinned with the other driver calls, in ``test_component_driver_calls.py``.
"""

import math
from datetime import timedelta
from typing import Any

import pytest

from taskiq_postgresql.result_backend import PostgresqlResultBackend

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


def test_a_bad_value_is_refused_before_a_driver_is_built() -> None:
    # The check is the constructor's own: no connection is made to find out.
    with pytest.raises(ValueError, match="result_ttl"):
        PostgresqlResultBackend("postgresql://u@invalid.invalid/db", result_ttl=-1)


def test_a_refused_value_is_not_echoed_whole() -> None:
    with pytest.raises(ValueError, match="cleanup_interval") as caught:
        build(result_ttl=60, cleanup_interval="x" * 500)

    assert "x" * 100 not in str(caught.value)
