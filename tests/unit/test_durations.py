"""
The rule for a duration in seconds that a component's option takes.

It is the rule the broker's ``delay`` options already follow, with a
``timedelta`` accepted too. Nothing here needs a database.
"""

import math
import sys
from datetime import timedelta
from typing import Any

import pytest


def parse_seconds(value: Any, name: str) -> float:
    # Imported when called, so a missing module fails these tests one by one.
    from taskiq_postgresql.utils.durations import (  # noqa: PLC0415
        parse_seconds as parse,
    )

    return parse(value, name)


def test_it_is_exported_from_the_utils_package() -> None:
    from taskiq_postgresql.utils.durations import (  # noqa: PLC0415
        parse_seconds as from_module,
    )

    from taskiq_postgresql import utils  # noqa: PLC0415

    assert utils.parse_seconds is from_module
    assert "parse_seconds" in utils.__all__


@pytest.mark.parametrize(
    ("value", "expected"),
    [(1, 1.0), (3600, 3600.0), (0.25, 0.25), (1e-9, 1e-9)],
)
def test_a_number_above_zero_is_returned_as_a_float(
    value: Any,
    expected: float,
) -> None:
    seconds = parse_seconds(value, "result_ttl")

    assert seconds == expected
    assert type(seconds) is float


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (timedelta(seconds=90), 90.0),
        (timedelta(days=1), 86400.0),
        (timedelta(milliseconds=1500), 1.5),
    ],
)
def test_a_timedelta_is_converted_to_seconds(
    value: timedelta,
    expected: float,
) -> None:
    seconds = parse_seconds(value, "result_ttl")

    assert seconds == expected
    assert type(seconds) is float


@pytest.mark.parametrize(
    "value",
    [
        0,
        0.0,
        -1,
        -0.5,
        math.nan,
        math.inf,
        -math.inf,
        timedelta(0),
        timedelta(seconds=-5),
    ],
)
def test_a_value_that_is_not_finite_and_above_zero_is_refused(value: Any) -> None:
    with pytest.raises(ValueError, match="finite number of seconds above zero"):
        parse_seconds(value, "result_ttl")


@pytest.mark.parametrize("value", [True, False])
def test_a_bool_is_refused_though_it_is_an_int(value: bool) -> None:
    with pytest.raises(ValueError, match="finite number of seconds above zero"):
        parse_seconds(value, "cleanup_interval")


@pytest.mark.parametrize("value", ["60", b"60", None, [60], {"seconds": 60}])
def test_a_value_that_is_no_number_is_refused(value: Any) -> None:
    with pytest.raises(ValueError, match="finite number of seconds above zero"):
        parse_seconds(value, "result_ttl")


def test_an_int_beyond_the_float_range_is_refused() -> None:
    # float() raises OverflowError on it; the caller sees the same ValueError.
    too_big = 10 ** (sys.float_info.max_10_exp + 10)

    with pytest.raises(ValueError, match="finite number of seconds above zero"):
        parse_seconds(too_big, "result_ttl")


def test_the_message_names_the_argument_and_shows_the_value() -> None:
    with pytest.raises(ValueError) as caught:
        parse_seconds(-3, "cleanup_interval")

    assert str(caught.value) == (
        "cleanup_interval must be a finite number of seconds above zero, got -3"
    )


def test_a_long_value_is_cut_in_the_message() -> None:
    with pytest.raises(ValueError) as caught:
        parse_seconds("x" * 500, "result_ttl")

    assert "x" * 100 not in str(caught.value)


def test_a_timedelta_is_checked_after_it_is_converted() -> None:
    with pytest.raises(ValueError) as caught:
        parse_seconds(timedelta(seconds=-5), "result_ttl")

    assert str(caught.value).startswith("result_ttl must be a finite number")
