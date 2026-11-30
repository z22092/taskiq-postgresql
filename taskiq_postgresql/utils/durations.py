import math
from contextlib import suppress
from datetime import timedelta
from typing import Any


def parse_seconds(value: Any, name: str) -> float:
    """
    Check a duration argument of a component.

    The rule is the one the broker's own duration options follow, with a
    ``timedelta`` accepted as well.

    Args:
        value: the value given to the component: a number of seconds or a
            ``timedelta``.
        name: the argument's name, for the error message.

    Returns:
        The duration in seconds.

    Raises:
        ValueError: if it is not a finite number of seconds above zero.
    """
    if isinstance(value, timedelta):
        value = value.total_seconds()
    # bool is an int subclass, so True would silently mean 1 second.
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        # OverflowError: float() of an int beyond the float range.
        with suppress(OverflowError):
            seconds = float(value)
            if math.isfinite(seconds) and seconds > 0:
                return seconds
    msg = f"{name} must be a finite number of seconds above zero, got {value!r:.50}"
    raise ValueError(msg)
