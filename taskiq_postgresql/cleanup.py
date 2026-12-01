"""
Run the result cleanup as a scheduled taskiq task.

``register_cleanup`` registers ``PostgresqlResultBackend.cleanup`` on a broker
with a ``schedule`` label, so ``taskiq scheduler`` reads it through
``LabelScheduleSource`` and kicks one message per tick, which one worker runs.
It replaces the backend's built-in timer, which runs in every process that
starts the broker.
"""

import re
from collections.abc import Coroutine
from datetime import timedelta
from typing import Any, Final, Optional, Union
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from taskiq.abc.broker import AsyncBroker
from taskiq.decor import AsyncTaskiqDecoratedTask

from taskiq_postgresql.result_backend import (
    PostgresqlResultBackend,
    _describe_failure,
)

# The module:function style taskiq gives a task it names itself.
CLEANUP_TASK_NAME: Final = "taskiq_postgresql:cleanup_results"

# The five fields of a cron expression with the range each accepts, in the
# scheduler's numbering: its matcher counts Sunday as 0 and has no 7.
_CRON_FIELDS: Final = (
    ("minute", 0, 59),
    ("hour", 0, 23),
    ("day of month", 1, 31),
    ("month", 1, 12),
    ("day of week", 0, 6),
)

# ASCII digits only (``\d`` and ``str.isdigit`` accept other scripts), and short
# enough that ``int`` never refuses the text (its limit is 4300 digits).
_NUMBER: Final = re.compile(r"[0-9]{1,9}")


def _cleanup_backend(broker: AsyncBroker) -> PostgresqlResultBackend[Any]:
    """
    Return the broker's result backend if it can be cleaned by a task.

    Args:
        broker: The broker the task is registered on.

    Returns:
        The broker's ``PostgresqlResultBackend``.

    Raises:
        TypeError: if the broker's result backend is not a
            ``PostgresqlResultBackend``.
        ValueError: if the backend has no ``result_ttl``, or its built-in timer
            is on (``cleanup_interval`` is not ``None``).
    """
    backend = broker.result_backend
    if not isinstance(backend, PostgresqlResultBackend):
        msg = (
            "broker.result_backend must be a PostgresqlResultBackend, got "
            f"{type(backend).__name__}; call register_cleanup after "
            "broker.with_result_backend(PostgresqlResultBackend(...))"
        )
        raise TypeError(msg)
    if backend.result_ttl is None:
        # The task would raise this on every run, so refuse it up front.
        msg = (
            "the result backend needs result_ttl: it says how old a result "
            "must be before the cleanup task deletes it"
        )
        raise ValueError(msg)
    if backend.cleanup_interval is not None:
        # Not changed for the caller: register_cleanup runs at import and
        # cannot tell a typed 3600 from the default, and a timer that
        # already started could not be stopped from here.
        msg = (
            "the result backend must be built with cleanup_interval=None: the "
            "scheduled task replaces the built-in timer, which would run in "
            "every process that starts the broker beside the task"
        )
        raise ValueError(msg)
    return backend


def _step_error(step: str) -> Optional[str]:
    """Return what is wrong with the step after a slash, or ``None``."""
    if not _NUMBER.fullmatch(step) or int(step) < 1:
        return "has a step that is not a whole number from 1"
    return None


def _range_error(text: str, low: int, high: int) -> Optional[str]:
    """Return what is wrong with ``A`` or ``A-B``, or ``None``."""
    first, dash, last = text.partition("-")
    ends = [first, last] if dash else [first]
    if not all(map(_NUMBER.fullmatch, ends)):
        return "holds something that is not a number, a range or */n"
    numbers = [int(end) for end in ends]
    if any(not low <= number <= high for number in numbers):
        return f"has a number outside {low}-{high}"
    if numbers != sorted(numbers):
        return "has a descending range"
    return None


def _item_error(item: str, low: int, high: int) -> Optional[str]:
    """Return what is wrong with one item of a field, or ``None``."""
    body, slash, step = item.partition("/")
    if not slash:
        if body == "*":
            # The scheduler reads `*` as "every" only as the whole field.
            return "has `*` in a list: write it alone"
        return _range_error(body, low, high)
    error = _step_error(step)
    if error is not None or body == "*":
        return error
    if "-" not in body:
        return "has a step after a single number: use `*` or a range"
    return _range_error(body, low, high)


def _field_error(field: str, low: int, high: int) -> Optional[str]:
    """Return what is wrong with one field of the cron, or ``None``."""
    if field == "*":
        return None
    for item in field.split(","):
        error = _item_error(item, low, high)
        if error is not None:
            return error
    return None


def _check_cron(cron: str) -> None:
    """
    Refuse a ``cron`` the scheduler would crash on or never run.

    The grammar is numbers only: ``*`` alone, or a comma list of ``*/n``,
    ``a``, ``a-b`` and ``a-b/n``. It does not check that a listed month has the
    listed day of month, so ``31`` in month ``2`` passes and never runs.

    Args:
        cron: The cron expression.

    Raises:
        ValueError: if ``cron`` has not five fields separated by single spaces,
            or a field is outside the grammar.
    """
    fields = cron.split(" ")
    if len(fields) != len(_CRON_FIELDS):
        msg = (
            f"cron {cron!r:.50} must have five fields separated by single "
            f"spaces, got {len(fields)}"
        )
        raise ValueError(msg)
    for field, (name, low, high) in zip(fields, _CRON_FIELDS, strict=True):
        problem = _field_error(field, low, high)
        if problem is not None:
            hint = "; Sunday is 0, there is no 7" if name == "day of week" else ""
            msg = f"cron {cron!r:.50}: the {name} field {field!r:.50} {problem}{hint}"
            raise ValueError(msg)


def _check_time_zone(name: str) -> None:
    """
    Refuse a ``cron_offset`` name the scheduler could not read.

    Args:
        name: The ``cron_offset`` given as a ``str``.

    Raises:
        ValueError: if ``zoneinfo`` finds no time zone of that name.
    """
    try:
        ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        msg = (
            "cron_offset must be an IANA time zone name that Python's zoneinfo "
            "finds on this host (the system tz database, or the tzdata package "
            "where there is none, such as Windows or Alpine), or a timedelta "
            f"for a fixed offset, got {name!r:.50}"
        )
        raise ValueError(msg) from None


def _cleanup_schedule(
    cron: str,
    cron_offset: Optional[Union[str, timedelta]],
) -> dict[str, Any]:
    """
    Check the schedule and build the entry of the ``schedule`` label.

    Args:
        cron: The cron expression.
        cron_offset: The offset of the clock ``cron`` is read in.

    Returns:
        The entry ``LabelScheduleSource`` reads: ``cron``, and ``cron_offset``
        only when one is given.

    Raises:
        TypeError: if ``cron`` is not a ``str``, or ``cron_offset`` is not
            ``None``, a ``str`` or a ``timedelta``.
        ValueError: if ``cron`` is empty or the scheduler cannot use it, or
            ``cron_offset`` is a ``str`` that names no time zone.
    """
    if not isinstance(cron, str):
        msg = f"cron must be a str, got {type(cron).__name__}"
        raise TypeError(msg)
    if not cron.strip():
        msg = "cron must not be empty"
        raise ValueError(msg)
    _check_cron(cron)
    if cron_offset is not None and not isinstance(cron_offset, (str, timedelta)):
        msg = (
            "cron_offset must be None, a time zone name or a timedelta, got "
            f"{type(cron_offset).__name__}"
        )
        raise TypeError(msg)
    if isinstance(cron_offset, str):
        _check_time_zone(cron_offset)
    schedule: dict[str, Any] = {"cron": cron}
    if cron_offset is not None:
        schedule["cron_offset"] = cron_offset
    return schedule


def _cleanup_task_name(broker: AsyncBroker, task_name: str) -> str:
    """
    Check the name the task is registered under.

    Args:
        broker: The broker the task is registered on.
        task_name: The name asked for.

    Returns:
        The name, unchanged.

    Raises:
        TypeError: if ``task_name`` is not a ``str``.
        ValueError: if ``task_name`` is blank or already registered.
    """
    if not isinstance(task_name, str):
        msg = f"task_name must be a str, got {type(task_name).__name__}"
        raise TypeError(msg)
    if not task_name.strip():
        msg = "task_name must not be empty"
        raise ValueError(msg)
    if task_name in broker.get_all_tasks():
        # Registering again would replace the first task without a word.
        msg = f"task_name {task_name!r:.50} is already registered on the broker"
        raise ValueError(msg)
    return task_name


def register_cleanup(
    broker: AsyncBroker,
    *,
    cron: str,
    cron_offset: Optional[Union[str, timedelta]] = None,
    task_name: str = CLEANUP_TASK_NAME,
) -> AsyncTaskiqDecoratedTask[[], Coroutine[Any, Any, int]]:
    """
    Register the result cleanup as a task that ``taskiq scheduler`` kicks.

    Call it in the module both ``taskiq worker`` and ``taskiq scheduler``
    import, the broker's. Build the backend with ``result_ttl`` set and
    ``cleanup_interval=None``, which this call checks and never changes: the
    task replaces the built-in timer. See "Cleaning up old results" in the
    README for the rest.

    ``cron`` is read in UTC, shifted by ``cron_offset``. It must be five fields
    separated by single spaces, numbers only (Sunday is 0): ``*`` alone, or a
    comma list of ``*/n``, ``a``, ``a-b`` and ``a-b/n``. Anything else raises
    ``ValueError`` here. A day of month that none of the listed months has,
    such as ``31`` in February, is not refused and never runs.

    A failed run raises an error that carries only the type and SQLSTATE of the
    failure, because taskiq logs the error and stores it in the result row.

    Args:
        broker: The broker, with a ``PostgresqlResultBackend`` already set
            through ``with_result_backend``.
        cron: The cron expression of the runs, such as ``"0 3 * * *"``.
        cron_offset: A time zone name that Python's ``zoneinfo`` finds on this
            host, such as ``"Europe/Lisbon"``, or a ``timedelta`` added to the
            clock; ``None`` reads ``cron`` in UTC.
        task_name: The name of the task; change it to register the cleanup of
            a second broker's backend beside this one.

    Returns:
        The registered task; ``await task.kiq()`` runs one cleanup on demand.

    Raises:
        TypeError: if the broker's result backend is not a
            ``PostgresqlResultBackend``, ``cron`` or ``task_name`` is not a
            ``str``, or ``cron_offset`` is not ``None``, a ``str`` or a
            ``timedelta``.
        ValueError: if the backend has no ``result_ttl`` or has a
            ``cleanup_interval``, ``cron`` is empty or outside the grammar,
            ``cron_offset`` names no time zone, or ``task_name`` is empty or
            already registered on the broker.

    Example:
        ::

            result_backend = PostgresqlResultBackend(
                dsn,
                result_ttl=timedelta(days=7),
                cleanup_interval=None,
            )
            broker = PostgresqlBroker(dsn).with_result_backend(result_backend)
            register_cleanup(broker, cron="0 3 * * *")
            scheduler = TaskiqScheduler(
                broker,
                sources=[LabelScheduleSource(broker)],
            )
    """
    # Checked here for the caller at import time, and again on every run.
    _cleanup_backend(broker)
    schedule = _cleanup_schedule(cron, cron_offset)
    name = _cleanup_task_name(broker, task_name)

    async def cleanup_results() -> int:
        """Delete the results older than ``result_ttl``."""
        # Looked up on each run so a later with_result_backend is honoured; a
        # backend that became unusable raises its own message, which holds
        # only type names.
        backend = _cleanup_backend(broker)
        try:
            return await backend.cleanup()
        except Exception as error:
            detail = _describe_failure(error)
        # Raised outside the handler so no context keeps the original message:
        # taskiq logs this error and stores it in the result row.
        msg = f"Cleaning up old results failed: {detail}"
        raise RuntimeError(msg) from None

    return broker.register_task(
        cleanup_results,
        task_name=name,
        schedule=[schedule],
    )
