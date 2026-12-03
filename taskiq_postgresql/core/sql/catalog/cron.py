"""
The calls that schedule the result cleanup with ``pg_cron``, as scripts.

``pg_cron`` is not a dependency: nothing here connects to it, creates it or
reads its tables. The module only renders the text of a call a person runs on
a server that has it, and the terminator a file of such calls needs. A job is
the cleanup script (see ``cleanup_script``) as the command of
``cron.schedule``, or of ``cron.schedule_in_database`` to run it in another
database.
"""

import re
import unicodedata
from collections.abc import Iterable
from typing import Final, Literal, Optional, Union

from taskiq_postgresql.core.sql.catalog.base import _sql_literal
from taskiq_postgresql.core.sql.catalog.columns import Column
from taskiq_postgresql.core.sql.catalog.locks import CLEANUP_LOCK_NAMESPACE
from taskiq_postgresql.core.sql.catalog.rows import cleanup_script
from taskiq_postgresql.core.sql.identifier import Identifier, as_identifier
from taskiq_postgresql.core.sql.statement import Script

MAX_CRON_JOB_NAME: Final = 100
# What the schedule text may hold: a bound this module sets, not pg_cron's.
MAX_CRON_SCHEDULE_TEXT: Final = 100
# PostgreSQL's NAMEDATALEN - 1: it truncates a longer database name, so no
# database has the long name a user could type.
MAX_CRON_DATABASE_NAME_BYTES: Final = 63

# ASCII on purpose: the classes are spelled out, never ``\w`` or ``\d``. The
# job name is the key ``cron.unschedule`` finds the job by, so it is kept to a
# set with no quote, no backslash and no space; ``$`` is allowed because a
# table name may hold it, and inside a quoted literal it means nothing.
_JOB_NAME: Final = re.compile(
    rf"[A-Za-z0-9_][A-Za-z0-9_.$-]{{0,{MAX_CRON_JOB_NAME - 1}}}",
)
# What a cron field is written with: digits, ``*``, ``,``, ``/``, ``-`` and the
# space between fields. The grammar of the fields is the caller's.
_SCHEDULE_TEXT: Final = re.compile(rf"[0-9*,/ -]{{1,{MAX_CRON_SCHEDULE_TEXT}}}")
# Control characters and line breaks, which no database name should hold and
# which would break the line of a file or of a log; the surrogates, which have
# no UTF-8 spelling; the format characters (zero-width and bidirectional
# controls), which print as nothing or reorder what is around them, so the SQL
# a person reads before running it could differ from what the server gets.
_REFUSED_IN_DATABASE: Final = frozenset({"Cc", "Cf", "Cs", "Zl", "Zp"})

# One template for every call: the function and its arguments, each argument a
# literal. ``cron.schedule`` and ``cron.schedule_in_database`` differ only in
# the arguments, so they cannot be written two ways.
_CRON_SCHEDULE: Final = "SELECT cron.{function}({arguments})"


def _plain(text: str) -> str:
    """Return ``text`` as an exact ``str``, so a subclass cannot write its own."""
    return str.__str__(text)


def check_cron_job_name(name: str) -> str:
    """
    Refuse a ``pg_cron`` job name that is not a plain, short name.

    Args:
        name: The job name.

    Returns:
        ``name``.

    Raises:
        TypeError: if ``name`` is not a ``str``.
        ValueError: if ``name`` is not 1 to 100 ASCII letters, digits, ``_``,
            ``.``, ``$`` and ``-``, or starts with ``.``, ``$`` or ``-``.
    """
    if not isinstance(name, str):
        msg = f"job name must be a str, not {type(name).__name__}"
        raise TypeError(msg)
    # fullmatch: ``$`` in a pattern would also match before a trailing newline.
    if not _JOB_NAME.fullmatch(name):
        msg = (
            f"job name must be 1 to {MAX_CRON_JOB_NAME} characters from "
            "letters, digits, '_', '.', '$' and '-', not starting with '.', "
            f"'$' or '-', got {name!r:.50}"
        )
        raise ValueError(msg)
    return _plain(name)


def check_cron_schedule_text(schedule: str) -> str:
    """
    Refuse a schedule written with a character no cron field uses.

    Args:
        schedule: The schedule, five cron fields.

    Returns:
        ``schedule``. Whether its fields mean something is for the caller to
        check; this only keeps the text to digits, ``*``, ``,``, ``/``, ``-``
        and spaces, so it can be quoted as it is.

    Raises:
        TypeError: if ``schedule`` is not a ``str``.
        ValueError: if ``schedule`` is empty, over 100 characters or holds any
            other character.
    """
    if not isinstance(schedule, str):
        msg = f"schedule must be a str, not {type(schedule).__name__}"
        raise TypeError(msg)
    if not _SCHEDULE_TEXT.fullmatch(schedule):
        msg = (
            f"schedule must be 1 to {MAX_CRON_SCHEDULE_TEXT} characters from "
            f"digits, '*', ',', '/', '-' and spaces, got {schedule!r:.50}"
        )
        raise ValueError(msg)
    return _plain(schedule)


def check_cron_database_name(name: str) -> str:
    """
    Refuse a database name that no database can have, or that would surprise.

    PostgreSQL takes any character in a quoted database name but NUL, up to 63
    bytes. The literal's quoting is what makes the name safe; this only turns
    away what a person did not mean to type.

    Args:
        name: The database the job runs in, as it is spelled on the server.

    Returns:
        ``name``, with its case kept: the server compares it as it is.

    Raises:
        TypeError: if ``name`` is not a ``str``.
        ValueError: if ``name`` is empty, is over 63 bytes in UTF-8, or holds a
            control character (Unicode ``Cc``, which includes NUL, tab, line
            breaks and DEL), a format character (``Cf``, such as a
            zero-width space or a right-to-left override), a surrogate
            (``Cs``) or a line or paragraph separator (``Zl``, ``Zp``).
    """
    if not isinstance(name, str):
        msg = f"database name must be a str, not {type(name).__name__}"
        raise TypeError(msg)
    # The characters first: a surrogate has no UTF-8 spelling, so it is refused
    # before the name is encoded.
    if (
        not name
        or any(unicodedata.category(char) in _REFUSED_IN_DATABASE for char in name)
        or len(name.encode("utf-8")) > MAX_CRON_DATABASE_NAME_BYTES
    ):
        msg = (
            f"database name must be 1 to {MAX_CRON_DATABASE_NAME_BYTES} bytes "
            "with no control character, line break or invisible format "
            f"character, got {name!r:.50}"
        )
        raise ValueError(msg)
    return _plain(name)


def cleanup_job_name(table: Union[Identifier, str]) -> str:
    """
    Return the name of the job that cleans ``table``, unless the caller names it.

    Args:
        table: The table, as configured or already checked; the job is named
            after the folded name, the one the lock is keyed by.

    Returns:
        ``taskiq_postgresql.cleanup.<table>``; at most 26 + 63 characters, so
        it always passes ``check_cron_job_name``.
    """
    return f"{CLEANUP_LOCK_NAMESPACE}.{as_identifier(table, what='table name').name}"


def _job(table: Union[Identifier, str], job_name: Optional[str]) -> str:
    # The default goes through the check too: one rule for every name.
    return check_cron_job_name(
        cleanup_job_name(table) if job_name is None else job_name,
    )


def _cron_schedule(
    function: Literal["schedule", "schedule_in_database", "unschedule"],
    *values: str,
) -> Script:
    """
    Return the call of ``cron.<function>`` with ``values`` as its arguments.

    The one place a call to ``pg_cron`` is written: every value is a literal,
    never a bind (a script has none) and never ``$$``, which a value could end.
    """
    return Script(
        _CRON_SCHEDULE.format(
            function=function,
            arguments=", ".join(_sql_literal(value) for value in values),
        ),
    )


def cleanup_cron_script(
    table: Union[Identifier, str],
    primary_key: Column,
    updated_at: Column,
    *,
    seconds: float,
    batch_size: int,
    schedule: str,
    job_name: Optional[str] = None,
    database: Optional[str] = None,
) -> Script:
    """
    Return the call that has ``pg_cron`` run the cleanup script on a schedule.

    The script is the command, quoted whole as one literal. It deletes at most
    one batch, so each run of the job takes one batch.

    Args:
        table: The table, as configured or already checked.
        primary_key: The column the rows are deleted by.
        updated_at: The clock column a row's age is read from.
        seconds: The age in seconds a row must have to be deleted.
        batch_size: The most rows one run deletes.
        schedule: The cron schedule, five fields (see
            ``check_cron_schedule_text``).
        job_name: The job's name; by default ``cleanup_job_name(table)``.
        database: The database the job runs in, as ``cron.schedule_in_database``
            takes it; ``None`` for ``cron.schedule``, which runs the job in
            the database ``pg_cron`` is installed in.

    Returns:
        ``SELECT cron.schedule(job, schedule, command)``, or
        ``SELECT cron.schedule_in_database(job, schedule, command, database)``.

    Raises:
        TypeError: if ``job_name``, ``schedule`` or ``database`` is not a
            ``str``.
        ValueError: if a value is one its check refuses, see
            ``check_cron_job_name``, ``check_cron_schedule_text``,
            ``check_cron_database_name``, ``check_cleanup_seconds`` and
            ``check_cleanup_batch_size``.
    """
    identifier = as_identifier(table, what="table name")
    # Every value is checked again here: a call is run by a server, and nothing
    # it holds can be left to the caller.
    values = (
        _job(identifier, job_name),
        check_cron_schedule_text(schedule),
        cleanup_script(
            identifier,
            primary_key,
            updated_at,
            seconds=seconds,
            batch_size=batch_size,
        ).text,
    )
    if database is None:
        return _cron_schedule("schedule", *values)
    return _cron_schedule(
        "schedule_in_database",
        *values,
        check_cron_database_name(database),
    )


def cleanup_unschedule_script(
    table: Union[Identifier, str],
    *,
    job_name: Optional[str] = None,
) -> Script:
    """
    Return the call that removes the job ``cleanup_cron_script`` schedules.

    It takes no database: ``cron.unschedule`` takes the job's name only.

    Args:
        table: The table, as configured or already checked.
        job_name: The job's name, as given to ``cleanup_cron_script``.

    Returns:
        ``SELECT cron.unschedule(job)``.

    Raises:
        TypeError: if ``job_name`` is not a ``str``.
        ValueError: if ``job_name`` is one ``check_cron_job_name`` refuses.
    """
    return _cron_schedule("unschedule", _job(table, job_name))


def script_lines(scripts: Iterable[Script]) -> str:
    """
    Return ``scripts`` as the lines of a file: each one ended by ``;`` and a newline.

    The catalog is the one place a script gets its terminator.

    Args:
        scripts: The scripts, in order.

    Returns:
        The text; empty for no script.
    """
    return "".join(f"{script.text};\n" for script in scripts)
