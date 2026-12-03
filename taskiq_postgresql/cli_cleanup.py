"""
``taskiq postgresql cleanup``: delete the results a result backend no longer needs.

Deletes them, counts them (``--dry-run``), or prints the ``pg_cron`` call that
does (``--pg-cron``). It shares only the dispatch and a few helpers with the
other commands, so it has a module of its own; ``taskiq_postgresql.cli``
registers it.

``taskiq_postgresql.cli`` loads this module when it builds its parser, so the
rule of that module holds here: only the standard library and
``taskiq_postgresql.cli`` at module level. The catalog, the stores and the
result backend are imported inside the functions that use them.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    NamedTuple,
    Sequence,
    TypeVar,
)

from taskiq_postgresql.cli import _add_targets, _connecting, _say

if TYPE_CHECKING:
    from types import ModuleType

    from taskiq_postgresql.core.stores.results import CleanupRun, ResultStore
    from taskiq_postgresql.migrations import Component
    from taskiq_postgresql.result_backend import PostgresqlResultBackend

_Result = TypeVar("_Result")

_EXIT_STATUS = (
    "Exit status: 0 success, also when another session held the cleanup lock; "
    "1 error, or no result backend found; 2 usage error, also --pg-cron for a "
    "result backend whose built-in timer would run (result_ttl and "
    "cleanup_interval both set)."
)


class _CleanupJob(NamedTuple):
    """
    What ``cleanup`` does for one result backend.

    The backend is the one source of the table, the store, the connection
    string, the ``result_ttl`` and the timer: they are read from it when asked,
    so none can differ from it.
    """

    backend: PostgresqlResultBackend[Any]
    seconds: float
    batch_size: int

    @property
    def store(self) -> ResultStore:
        """The backend's result store."""
        return _store_of(self.backend)

    @property
    def table(self) -> str:
        """The table's name, as configured."""
        return _table_of(self.backend)

    @property
    def dsn(self) -> str:
        """
        The connection string.

        A callable is called here, so only the modes that connect read it.
        """
        return self.backend.dsn

    @property
    def ttl(self) -> float | None:
        """The ``result_ttl`` of the backend, in seconds."""
        return self.backend.result_ttl

    @property
    def timer_on(self) -> bool:
        """Whether ``startup()`` would start the built-in timer."""
        # A backend without result_ttl never runs one, whatever its
        # cleanup_interval.
        return (
            self.backend.result_ttl is not None
            and self.backend.cleanup_interval is not None
        )


class _CleanupUsageError(ValueError):
    """A usage error that shows only once the targets are imported."""


def _store_of(backend: PostgresqlResultBackend[Any]) -> ResultStore:
    from taskiq_postgresql.core.stores.results import result_store  # noqa: PLC0415

    return result_store(backend)


def _table_of(backend: PostgresqlResultBackend[Any]) -> str:
    return _store_of(backend).schema.declaration.table.configured


def _checked(
    check: str,
    *,
    convert: Callable[[str], Any] = str,
    expected: str = "",
    before: Callable[[Any], object] | None = None,
) -> Callable[[str], Any]:
    """
    Build the ``type`` of an argument: convert the text, then check it.

    The catalog is imported when the argument is parsed, not before: the
    command's module is loaded for every ``taskiq`` call.

    Args:
        check: The name of the catalog function that checks the converted value
            and returns it as the type the code writes.
        convert: Turns the text into the value; its ``ValueError`` is a usage
            error that names ``expected``.
        expected: What the text should have been, for that error.
        before: A check run first on the converted value, which raises
            ``ValueError`` to refuse it.

    Returns:
        The function ``argparse`` calls, which raises ``ArgumentTypeError``.
    """

    def parse(text: str) -> Any:
        from taskiq_postgresql.core.sql import catalog  # noqa: PLC0415

        try:
            value = convert(text)
        except ValueError as error:
            msg = f"expected {expected}, got {text!r:.50}"
            raise argparse.ArgumentTypeError(msg) from error
        try:
            if before is not None:
                before(value)
            return getattr(catalog, check)(value)
        except ValueError as error:
            raise argparse.ArgumentTypeError(str(error)) from error

    return parse


def _register_cleanup_grammar(text: str) -> None:
    # The grammar of register_cleanup comes first, then what the catalog can
    # write: the catalog is the one that quotes the text, so its rule has the
    # last word.
    from taskiq_postgresql.cleanup import _check_cron  # noqa: PLC0415

    _check_cron(text)


def add_parser(subparsers: Any) -> argparse.ArgumentParser:
    """
    Add the ``cleanup`` command to ``subparsers``.

    Args:
        subparsers: The ``add_subparsers`` action of the command's parser.

    Returns:
        The parser of ``cleanup``.
    """
    cleanup = subparsers.add_parser(
        "cleanup",
        help="delete the results older than result_ttl, or print the pg_cron SQL "
        "that does",
        description="Delete the results a result backend has not written for "
        "result_ttl (or --older-than), one batch at a time, and say how many "
        "went. A batch runs only while no other session runs one on the same "
        "table: a session that finds the cleanup lock held stops there. "
        "--dry-run counts the results that are due and deletes none. "
        "--pg-cron connects to nothing: it prints the cron.schedule call, one "
        "per result backend, that has the pg_cron extension run one batch on "
        "a schedule. Without either flag the command deletes for real. The "
        "table needs the migration step that adds updated_at: run "
        "taskiq postgresql migrate first.",
        epilog=_EXIT_STATUS,
    )
    _add_targets(cleanup, nargs="+")
    cleanup.add_argument(
        "--older-than",
        type=_checked(
            "check_cleanup_seconds",
            convert=float,
            expected="a number of seconds",
        ),
        metavar="SECONDS",
        help="age in seconds from which a result is deleted; default: the "
        "result_ttl of each result backend. A value below a backend's "
        "result_ttl deletes results clients may not have read yet, with a "
        "warning; on a backend without result_ttl it alone sets the age",
    )
    cleanup.add_argument(
        "--batch-size",
        type=_checked(
            "check_cleanup_batch_size",
            convert=int,
            expected="a whole number of results",
        ),
        metavar="N",
        help="the most results one statement deletes; default: the "
        "cleanup_batch_size of each result backend",
    )
    mode = cleanup.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="count the results that are due, and delete none",
    )
    mode.add_argument(
        "--pg-cron",
        type=_checked("check_cron_schedule_text", before=_register_cleanup_grammar),
        metavar="SCHEDULE",
        help="print the cron.schedule call of each result backend on stdout, "
        "and connect to nothing; SCHEDULE has the five numeric fields "
        "register_cleanup takes, such as '*/5 * * * *'",
    )
    cleanup.add_argument(
        "--job-name",
        type=_checked("check_cron_job_name"),
        metavar="NAME",
        help="with --pg-cron and one result backend: the name of the pg_cron "
        "job; default: taskiq_postgresql.cleanup. and the table's name",
    )
    cleanup.add_argument(
        "--database",
        type=_checked("check_cron_database_name"),
        metavar="NAME",
        help="with --pg-cron and one result backend: run the pg_cron job in "
        "this database with cron.schedule_in_database; without it, the job "
        "runs in cron.database_name",
    )
    return cleanup


def run(
    namespace: argparse.Namespace,
    parser: argparse.ArgumentParser,
    migrations: ModuleType,
) -> int:
    """
    Run ``cleanup``: delete, count or print, as the flags say.

    Args:
        namespace: The parsed command line.
        parser: The parser of ``cleanup``, whose usage line a usage error shows.
        migrations: The ``taskiq_postgresql.migrations`` module.

    Returns:
        0; an error raises, and a usage error exits with 2.
    """
    try:
        if namespace.pg_cron is None:
            _delete(namespace, migrations)
        else:
            _print_cron(namespace, migrations)
    except _CleanupUsageError as error:
        # The one way out of a usage error that shows only once the targets
        # are imported, or that needs the flags together.
        parser.error(str(error))
    return 0


def _delete(namespace: argparse.Namespace, migrations: ModuleType) -> None:
    # Before the targets are imported: these need nothing of the application.
    if namespace.job_name is not None:
        msg = "--job-name needs --pg-cron: it names the pg_cron job"
        raise _CleanupUsageError(msg)
    if namespace.database is not None:
        msg = (
            "--database needs --pg-cron: it names the database the pg_cron job runs in"
        )
        raise _CleanupUsageError(msg)
    jobs = _cleanup_jobs(_collect(namespace, migrations), namespace)
    _warn_below_result_ttl(jobs, namespace.older_than)
    if namespace.dry_run:
        asyncio.run(_run_jobs(jobs, _count_due, _say_count))
    else:
        asyncio.run(_run_jobs(jobs, _delete_due, _say_run))


def _print_cron(namespace: argparse.Namespace, migrations: ModuleType) -> None:
    jobs = _cleanup_jobs(_collect(namespace, migrations), namespace)
    _check_pg_cron(jobs, namespace)
    _warn_below_result_ttl(jobs, namespace.older_than)
    sys.stdout.write(_cron_output(jobs, namespace))


def _collect(namespace: argparse.Namespace, migrations: ModuleType) -> list[Component]:
    """
    Collect the components of the TARGETs, and say what a repeated table drops.

    ``collect_components`` keeps the first result backend of a table. A backend
    it leaves out for another connection string would otherwise never be
    cleaned and never be mentioned, so each is named on stderr, by its TARGET
    and its table, never by its connection string.
    """
    from taskiq_postgresql.result_backend import (  # noqa: PLC0415
        PostgresqlResultBackend,
    )

    kept: list[Component] = []
    owners: dict[str, tuple[str, PostgresqlResultBackend[Any]]] = {}
    for target in namespace.targets:
        brought = migrations.collect_components(target, app_dir=namespace.app_dir)
        kept = migrations.collect_components(*kept, *brought)
        kept_ids = {id(component) for component in kept}
        for component in brought:
            if not isinstance(component, PostgresqlResultBackend):
                continue
            folded = _store_of(component).schema.declaration.table.name
            owner = owners.get(folded)
            if id(component) in kept_ids:
                owners.setdefault(folded, (target, component))
            elif owner is not None and _another_dsn(component, owner[1]):
                _say(
                    f"warning: {target}: the result backend of "
                    f"{_table_of(component)} is left out, as {owner[0]} brings "
                    "a result backend of the same table with another "
                    "connection string: run cleanup once for each database",
                )
    return kept


def _another_dsn(
    left: PostgresqlResultBackend[Any],
    right: PostgresqlResultBackend[Any],
) -> bool:
    # The links hold the string a backend was given, and nothing for a
    # callable: a callable is never called here, since --pg-cron connects to
    # nothing and a callable's answer is not known until startup.
    first, second = _store_of(left).link.dsn, _store_of(right).link.dsn
    return (
        isinstance(first, str)
        and isinstance(second, str)
        and bool(first)
        and bool(second)
        and first != second
    )


def _cleanup_jobs(
    components: Sequence[Component],
    namespace: argparse.Namespace,
) -> list[_CleanupJob]:
    """Describe what to clean for each result backend of ``components``."""
    from taskiq_postgresql.result_backend import (  # noqa: PLC0415
        PostgresqlResultBackend,
    )

    jobs: list[_CleanupJob] = []
    for component in components:
        if not isinstance(component, PostgresqlResultBackend):
            continue
        seconds = (
            component.result_ttl
            if namespace.older_than is None
            else namespace.older_than
        )
        if seconds is None:
            msg = (
                f"cleanup needs --older-than, or result_ttl on the result backend "
                f"of {_table_of(component)}: it says how old a result must be"
            )
            raise ValueError(msg)
        batch_size = (
            component.cleanup_batch_size
            if namespace.batch_size is None
            else namespace.batch_size
        )
        jobs.append(_CleanupJob(component, seconds, batch_size))
    if not jobs:
        msg = (
            f"{', '.join(namespace.targets)} hold no PostgresqlResultBackend: "
            "cleanup deletes the rows of a result backend's table"
        )
        raise LookupError(msg)
    return jobs


def _check_pg_cron(jobs: Sequence[_CleanupJob], namespace: argparse.Namespace) -> None:
    """Refuse a ``--pg-cron`` that would run beside a timer, or name two jobs."""
    for job in jobs:
        if job.timer_on:
            msg = (
                f"{job.table}: --pg-cron needs the result backend built with "
                "cleanup_interval=None: its built-in timer would run the "
                "cleanup in every process beside the pg_cron job"
            )
            raise _CleanupUsageError(msg)
    if namespace.job_name is not None and len(jobs) != 1:
        msg = (
            f"--job-name names one pg_cron job, but the targets hold {len(jobs)} "
            "result backends: run cleanup once per backend"
        )
        raise _CleanupUsageError(msg)
    if namespace.database is not None and len(jobs) != 1:
        msg = (
            f"--database names one database, but the targets hold {len(jobs)} "
            "result backends: run cleanup once per database"
        )
        raise _CleanupUsageError(msg)


def _warn_below_result_ttl(
    jobs: Sequence[_CleanupJob],
    older_than: float | None,
) -> None:
    if older_than is None:
        return
    for job in jobs:
        ttl = job.ttl
        if ttl is not None and older_than < ttl:
            # The table and two numbers: nothing here can hold the connection
            # string.
            _say(
                f"warning: {job.table}: --older-than {older_than!r} is below "
                f"result_ttl ({ttl!r} seconds): results younger than result_ttl, "
                "which clients may not have read yet, are deleted",
            )


def _cron_output(jobs: Sequence[_CleanupJob], namespace: argparse.Namespace) -> str:
    from taskiq_postgresql.core.sql.catalog import script_lines  # noqa: PLC0415

    # Every call is rendered before any is written, so an error leaves stdout
    # empty.
    return script_lines(
        [
            job.store.cron_script(
                job.seconds,
                job.batch_size,
                namespace.pg_cron,
                job_name=namespace.job_name,
                database=namespace.database,
            )
            for job in jobs
        ],
    )


async def _run_jobs(
    jobs: Sequence[_CleanupJob],
    operation: Callable[[_CleanupJob], Awaitable[_Result]],
    report: Callable[[_CleanupJob, _Result], None],
) -> None:
    """Run ``operation`` on each job's table, then ``report`` what it returned."""
    for job in jobs:
        dsn = job.dsn
        # The store binds and closes itself, closing also when the operation
        # fails; the connecting block keeps the connection string out of an
        # error.
        async with _connecting(dsn), job.store.bound(dsn):
            result = await operation(job)
        report(job, result)


async def _count_due(job: _CleanupJob) -> int:
    return await job.store.count_older(job.seconds)


async def _delete_due(job: _CleanupJob) -> CleanupRun:
    return await job.store.cleanup_run(job.seconds, job.batch_size)


def _say_count(job: _CleanupJob, due: int) -> None:
    batches = -(-due // job.batch_size)
    _say(
        f"{job.table}: dry run: {due} results are older than {job.seconds} "
        f"seconds ({batches} batches of up to {job.batch_size}); nothing was "
        "deleted",
    )


def _say_run(job: _CleanupJob, outcome: CleanupRun) -> None:
    _say(
        f"{job.table}: deleted {outcome.deleted} results older than "
        f"{job.seconds} seconds",
    )
    if outcome.lock_held:
        _say(
            f"{job.table}: another session held the cleanup lock, so this run "
            "stopped there; run it again for the rest",
        )
