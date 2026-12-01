"""
Run the result cleanup as a scheduled taskiq task.

``register_cleanup`` registers ``PostgresqlResultBackend.cleanup`` on a broker
with a ``schedule`` label, so ``taskiq scheduler`` reads it through
``LabelScheduleSource`` and kicks one message per tick, which one worker runs.
It replaces the backend's built-in timer, which runs in every process that
starts the broker.
"""

from collections.abc import Coroutine
from datetime import timedelta
from typing import Any, Final, Optional, Union

from taskiq.abc.broker import AsyncBroker
from taskiq.decor import AsyncTaskiqDecoratedTask

from taskiq_postgresql.result_backend import PostgresqlResultBackend

# The module:function style taskiq gives a task it names itself.
CLEANUP_TASK_NAME: Final = "taskiq_postgresql:cleanup_results"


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
        ValueError: if ``cron`` is empty.
    """
    if not isinstance(cron, str):
        msg = f"cron must be a str, got {type(cron).__name__}"
        raise TypeError(msg)
    if not cron.strip():
        msg = "cron must not be empty"
        raise ValueError(msg)
    if cron_offset is not None and not isinstance(cron_offset, (str, timedelta)):
        msg = (
            "cron_offset must be None, a time zone name or a timedelta, got "
            f"{type(cron_offset).__name__}"
        )
        raise TypeError(msg)
    schedule: dict[str, Any] = {"cron": cron}
    if cron_offset is not None:
        schedule["cron_offset"] = cron_offset
    return schedule


def register_cleanup(
    broker: AsyncBroker,
    *,
    cron: str,
    cron_offset: Optional[Union[str, timedelta]] = None,
    task_name: str = CLEANUP_TASK_NAME,
) -> AsyncTaskiqDecoratedTask[[], Coroutine[Any, Any, int]]:
    """
    Register the result cleanup as a task that ``taskiq scheduler`` kicks.

    The task calls ``cleanup()`` of the broker's result backend, so one worker
    deletes the results older than ``result_ttl`` each time the schedule
    fires. Its count is stored as an ordinary result and ages like any other.
    Call it in the module both ``taskiq worker`` and ``taskiq scheduler``
    import, the broker's: the scheduler needs the label to schedule the task
    and the worker needs the task to run it. Run one scheduler; with two, the
    cleanup's lock lets one delete and the other return 0.

    Build the backend with ``result_ttl`` set and ``cleanup_interval=None``:
    the task replaces the built-in timer, which otherwise runs in every
    process that starts the broker (workers, ``taskiq scheduler`` and any
    client) beside it. The call refuses a backend that is not set that way and
    never changes it.

    ``cron`` is not parsed here: ``taskiq scheduler`` logs a warning and sends
    nothing for a ``cron`` it cannot parse. It is read in UTC, shifted by
    ``cron_offset``.

    Args:
        broker: The broker, with a ``PostgresqlResultBackend`` already set
            through ``with_result_backend``.
        cron: The cron expression of the runs, such as ``"0 3 * * *"``.
        cron_offset: A time zone name such as ``"Europe/Lisbon"``, or a
            ``timedelta`` added to the clock; ``None`` reads ``cron`` in UTC.
        task_name: The name of the task; change it to register the cleanup of
            a second broker's backend beside this one.

    Returns:
        The registered task; ``await task.kiq()`` runs one cleanup on demand.

    Raises:
        TypeError: if the broker's result backend is not a
            ``PostgresqlResultBackend``, ``cron`` is not a ``str``, or
            ``cron_offset`` is not ``None``, a ``str`` or a ``timedelta``.
        ValueError: if the backend has no ``result_ttl`` or has a
            ``cleanup_interval``, ``cron`` is empty, or ``task_name`` is empty
            or already registered on the broker.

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
    backend = _cleanup_backend(broker)
    schedule = _cleanup_schedule(cron, cron_offset)
    if not isinstance(task_name, str) or not task_name.strip():
        msg = "task_name must be a non-empty str"
        raise ValueError(msg)
    if task_name in broker.get_all_tasks():
        # Registering again would replace the first task without a word.
        msg = f"task_name {task_name!r:.50} is already registered on the broker"
        raise ValueError(msg)

    async def cleanup_results() -> int:
        """Delete the results older than ``result_ttl``."""
        return await backend.cleanup()

    return broker.register_task(
        cleanup_results,
        task_name=task_name,
        schedule=[schedule],
    )
