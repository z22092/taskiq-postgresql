"""
The cleanup script wrapped in the calls ``pg_cron`` schedules it with.

``cron.schedule`` takes the job, the schedule and the command; the command is
the cleanup script, quoted whole as one literal. ``cron.schedule_in_database``
takes the same three and a database. Both are one template, so the tests pin
the text, that the two cannot drift apart, and that every value the caller
types ends up inside exactly one literal or is refused. The builders are
imported inside each test, so the file collects and each test fails on its own
when one is missing.
"""

from typing import Any

import pytest

from taskiq_postgresql.core.sql.catalog import PrimaryKeyColumn, UpdatedAtColumn
from taskiq_postgresql.core.sql.catalog.base import _sql_literal
from taskiq_postgresql.core.sql.identifier import Identifier
from tests.unit.test_cleanup_script import RESULTS_SCRIPT

TASK_ID = PrimaryKeyColumn("task_id", "UUID")
SCHEDULE = "*/5 * * * *"
RESULTS_JOB = "taskiq_postgresql.cleanup.results"
# The command as a literal, written without the helper under test: the script's
# own quotes doubled, the whole text between single quotes.
RESULTS_COMMAND = "'" + RESULTS_SCRIPT.replace("'", "''") + "'"


def read_arguments(text: str, function: str) -> list[str]:
    """
    Read ``SELECT cron.<function>(<literal>, ...)`` back into its argument values.

    It reads only what the catalog may write: single-quoted literals, a doubled
    quote for a quote and, after ``E``, a doubled backslash for a backslash, each
    followed by ``, `` or the closing parenthesis. Anything else fails, so a
    value that leaked out of its literal, or a second statement, cannot be read
    as the arguments.
    """
    prefix = f"SELECT cron.{function}("
    assert text.startswith(prefix), text
    assert text.endswith(")"), text
    body = text[len(prefix) : -1]
    values: list[str] = []
    position = 0
    while True:
        escaped = body.startswith("E'", position)
        assert escaped or body.startswith("'", position), body[position:]
        position += 2 if escaped else 1
        pieces: list[str] = []
        while True:
            end = body.index("'", position)
            pieces.append(body[position:end])
            if body.startswith("''", end):
                pieces.append("'")
                position = end + 2
                continue
            position = end + 1
            break
        value = "".join(pieces)
        values.append(value.replace("\\\\", "\\") if escaped else value)
        if position == len(body):
            return values
        assert body.startswith(", ", position), body[position:]
        position += 2


def results_cron(**options: Any) -> str:
    """The cron script of the table ``results`` with a one hour age."""
    from taskiq_postgresql.core.sql.catalog import cleanup_cron_script  # noqa: PLC0415

    return cleanup_cron_script(
        "results",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=3600,
        batch_size=1000,
        schedule=options.pop("schedule", SCHEDULE),
        **options,
    ).text


def test_the_cron_script_schedules_the_cleanup_script_quoted_once() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        cleanup_cron_script,
        cleanup_script,
    )
    from taskiq_postgresql.core.sql.statement import Script  # noqa: PLC0415

    script = cleanup_cron_script(
        "results",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=3600,
        batch_size=1000,
        schedule=SCHEDULE,
    )
    command = cleanup_script(
        "results",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=3600,
        batch_size=1000,
    ).text

    assert isinstance(script, Script)
    assert script.text == (
        f"SELECT cron.schedule('{RESULTS_JOB}', '{SCHEDULE}', {RESULTS_COMMAND})"
    )
    assert script.text.endswith(f", {_sql_literal(command)})")
    assert read_arguments(script.text, "schedule") == [RESULTS_JOB, SCHEDULE, command]


def test_the_job_is_named_after_the_folded_table() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        cleanup_cron_script,
        cleanup_job_name,
    )

    table = Identifier.parse("Jobs", what="table name", warn=False)

    text = cleanup_cron_script(
        table,
        TASK_ID,
        UpdatedAtColumn(),
        seconds=3600,
        batch_size=1000,
        schedule=SCHEDULE,
    ).text

    assert cleanup_job_name(table) == "taskiq_postgresql.cleanup.jobs"
    assert read_arguments(text, "schedule")[0] == "taskiq_postgresql.cleanup.jobs"
    # The command still names the table as configured and keys the lock by the
    # folded name, as the cleanup script does.
    assert "FROM Jobs" in text
    assert "hashtext(''jobs''::text)" in text


def test_the_unschedule_script_names_the_same_job() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        cleanup_unschedule_script,
    )
    from taskiq_postgresql.core.sql.statement import Script  # noqa: PLC0415

    script = cleanup_unschedule_script("results")
    named = cleanup_unschedule_script("results", job_name="taskiq_cleanup_orders")

    assert isinstance(script, Script)
    assert script.text == f"SELECT cron.unschedule('{RESULTS_JOB}')"
    assert read_arguments(script.text, "unschedule") == [
        read_arguments(results_cron(), "schedule")[0],
    ]
    assert named.text == "SELECT cron.unschedule('taskiq_cleanup_orders')"


def test_a_dollar_in_the_table_name_stays_inside_the_quoted_command() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        cleanup_cron_script,
        cleanup_script,
    )

    command = cleanup_script(
        "jobs$$x",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=3600,
        batch_size=1000,
    ).text
    text = cleanup_cron_script(
        "jobs$$x",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=3600,
        batch_size=1000,
        schedule=SCHEDULE,
    ).text

    assert "FROM jobs$$x" in command
    # The three arguments are the whole call: the command is one quoted literal,
    # so the ``$$`` of the name opens no dollar-quote and closes nothing.
    assert read_arguments(text, "schedule") == [
        "taskiq_postgresql.cleanup.jobs$$x",
        SCHEDULE,
        command,
    ]
    assert text.endswith(f", {_sql_literal(command)})")


@pytest.mark.parametrize(
    "schedule",
    [
        pytest.param("", id="empty"),
        pytest.param("0 3 * * *'", id="quote"),
        pytest.param("0 3 * * *;", id="semicolon"),
        pytest.param("0 3 * * *\n", id="trailing-newline"),
        pytest.param("0 3\n* * *", id="newline"),
        pytest.param("0 3 * * *\\", id="backslash"),
        pytest.param("0 3 * * *$$", id="dollar-quote"),
        pytest.param("$", id="dollar"),
        pytest.param("0 3 * * *\x00", id="nul"),
        pytest.param("@daily", id="at-word"),
        pytest.param("30 seconds", id="seconds"),
        pytest.param("0 3 * * mon", id="name"),
        pytest.param("\u0663 * * * *", id="arabic-indic-digit"),
        pytest.param("1" * 101, id="too-long"),
    ],
)
def test_a_schedule_with_a_character_no_cron_field_uses_is_refused(
    schedule: str,
) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_schedule_text,
    )

    with pytest.raises(ValueError, match="schedule"):
        check_cron_schedule_text(schedule)
    with pytest.raises(ValueError, match="schedule"):
        results_cron(schedule=schedule)


def test_a_schedule_that_is_not_text_is_refused() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_schedule_text,
    )

    not_text: Any = 5

    with pytest.raises(TypeError):
        check_cron_schedule_text(not_text)
    with pytest.raises(TypeError):
        results_cron(schedule=not_text)


@pytest.mark.parametrize(
    "schedule",
    [
        pytest.param("*", id="star"),
        pytest.param("0 3 * * *", id="daily"),
        pytest.param("*/5 * * * *", id="step"),
        pytest.param("0,30 1-5 * * 0", id="list-and-range"),
        pytest.param("1" * 100, id="longest"),
    ],
)
def test_a_schedule_of_cron_characters_is_written_as_given(schedule: str) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_schedule_text,
    )

    assert check_cron_schedule_text(schedule) == schedule
    assert read_arguments(results_cron(schedule=schedule), "schedule")[1] == schedule


@pytest.mark.parametrize(
    "name",
    [
        pytest.param("taskiq_cleanup_orders", id="plain"),
        pytest.param("a" * 100, id="longest"),
        pytest.param("a.b-c_1", id="dot-dash-underscore"),
        pytest.param("a$$b", id="dollar-quote"),
        pytest.param("9lives", id="leading-digit"),
        pytest.param("_x", id="leading-underscore"),
    ],
)
def test_a_job_name_is_written_as_given(name: str) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_job_name,
        cleanup_unschedule_script,
    )

    cron = results_cron(job_name=name)

    assert check_cron_job_name(name) == name
    assert cron.startswith(f"SELECT cron.schedule('{name}', '{SCHEDULE}', ")
    assert read_arguments(cron, "schedule")[0] == name
    assert cleanup_unschedule_script("results", job_name=name).text == (
        f"SELECT cron.unschedule('{name}')"
    )


@pytest.mark.parametrize(
    "name",
    [
        pytest.param("", id="empty"),
        pytest.param("a b", id="space"),
        pytest.param("a'b", id="quote"),
        pytest.param("a;b", id="semicolon"),
        pytest.param("$x", id="leading-dollar"),
        pytest.param("a\\b", id="backslash"),
        pytest.param("job\n", id="trailing-newline"),
        pytest.param("a\nb", id="newline"),
        pytest.param("a\x00b", id="nul"),
        pytest.param("jöb", id="non-ascii"),
        pytest.param("\u0661a", id="arabic-indic-digit"),
        pytest.param(".a", id="leading-dot"),
        pytest.param("-a", id="leading-dash"),
        pytest.param("a" * 101, id="too-long"),
    ],
)
def test_a_job_name_outside_the_allowed_set_is_refused(name: str) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_job_name,
        cleanup_unschedule_script,
    )

    with pytest.raises(ValueError, match="job name must be"):
        check_cron_job_name(name)
    with pytest.raises(ValueError, match="job name must be"):
        results_cron(job_name=name)
    with pytest.raises(ValueError, match="job name must be"):
        cleanup_unschedule_script("results", job_name=name)


@pytest.mark.parametrize(
    "name",
    [pytest.param(5, id="int"), pytest.param(b"job", id="bytes")],
)
def test_a_job_name_that_is_not_text_is_refused(name: Any) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_job_name,
        cleanup_unschedule_script,
    )

    with pytest.raises(TypeError):
        check_cron_job_name(name)
    with pytest.raises(TypeError):
        results_cron(job_name=name)
    with pytest.raises(TypeError):
        cleanup_unschedule_script("results", job_name=name)


def test_every_default_job_name_passes_the_job_name_check() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_job_name,
        cleanup_cron_script,
        cleanup_job_name,
    )

    # The longest name the rule lets through, with dollars: 63 bytes, so the
    # job name is 26 + 63 = 89 characters.
    table = Identifier.parse("t" + "a$" * 31, what="table name", warn=False)
    name = cleanup_job_name(table)

    assert len(table.name) == 63  # noqa: PLR2004
    assert len(name) == 89  # noqa: PLR2004
    assert check_cron_job_name(name) == name

    def schedule(**options: Any) -> str:
        return cleanup_cron_script(
            table,
            TASK_ID,
            UpdatedAtColumn(),
            seconds=3600,
            batch_size=1000,
            schedule=SCHEDULE,
            **options,
        ).text

    # --job-name can spell any default.
    assert schedule(job_name=name) == schedule()


def test_the_default_job_name_of_a_dollar_table_stays_inside_one_literal() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        cleanup_cron_script,
    )

    text = cleanup_cron_script(
        "jobs$$x",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=3600,
        batch_size=1000,
        schedule=SCHEDULE,
    ).text

    assert text.startswith(
        f"SELECT cron.schedule('taskiq_postgresql.cleanup.jobs$$x', '{SCHEDULE}', '",
    )
    assert read_arguments(text, "schedule")[0] == "taskiq_postgresql.cleanup.jobs$$x"


def test_the_cron_script_with_a_database_schedules_it_in_that_database() -> None:
    text = results_cron(database="billing")

    assert text == (
        f"SELECT cron.schedule_in_database('{RESULTS_JOB}', '{SCHEDULE}', "
        f"{RESULTS_COMMAND}, 'billing')"
    )
    assert read_arguments(text, "schedule_in_database") == [
        RESULTS_JOB,
        SCHEDULE,
        RESULTS_SCRIPT,
        "billing",
    ]


def test_both_schedule_wrappers_come_from_one_template() -> None:
    for options in ({}, {"job_name": "taskiq_cleanup_orders"}):
        plain = results_cron(**options)
        in_database = results_cron(database="billing", **options)

        function = "SELECT cron.schedule_in_database("
        assert in_database.startswith(function)
        assert in_database.endswith(", 'billing')")
        # Drop what the database adds: the call, its name and its argument.
        rebuilt = (
            "SELECT cron.schedule("
            + in_database[len(function) : -len(", 'billing')")]
            + ")"
        )
        assert rebuilt == plain


@pytest.mark.parametrize(
    ("database", "literal"),
    [
        pytest.param("orders", "'orders'", id="plain"),
        pytest.param("App-DB", "'App-DB'", id="mixed-case-dash"),
        pytest.param("2024_data", "'2024_data'", id="leading-digit"),
        pytest.param("my$db", "'my$db'", id="dollar"),
        pytest.param("a b", "'a b'", id="space"),
        pytest.param("o'neil", "'o''neil'", id="quote"),
        pytest.param("a\\b", "E'a\\\\b'", id="backslash"),
        pytest.param("é" * 31 + "a", "'" + "é" * 31 + "a'", id="63-bytes"),
        # Private use (Co) and unassigned (Cn) are not format characters: only
        # Cf is refused besides the control, surrogate and separator classes.
        pytest.param("a\ue000b", "'a\ue000b'", id="private-use"),
        pytest.param("a\u0378b", "'a\u0378b'", id="unassigned"),
    ],
)
def test_a_real_database_name_is_written_as_a_literal(
    database: str,
    literal: str,
) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_database_name,
    )

    text = results_cron(database=database)

    assert check_cron_database_name(database) == database
    assert text.endswith(f", {literal})")
    assert read_arguments(text, "schedule_in_database")[3] == database


@pytest.mark.parametrize(
    "database",
    [
        pytest.param("", id="empty"),
        pytest.param("a\x00b", id="nul"),
        pytest.param("a\nb", id="newline"),
        pytest.param("orders\n", id="trailing-newline"),
        pytest.param("a\rb", id="carriage-return"),
        pytest.param("a\tb", id="tab"),
        pytest.param("\x7f", id="del"),
        pytest.param("\x85", id="c1"),
        pytest.param("\u2028", id="line-separator"),
        pytest.param("\u2029", id="paragraph-separator"),
        pytest.param("\ud800", id="surrogate"),
        pytest.param("a\u202eb", id="right-to-left-override"),
        pytest.param("a\u2066b", id="left-to-right-isolate"),
        pytest.param("a\u200bb", id="zero-width-space"),
        pytest.param("a\u200db", id="zero-width-joiner"),
        pytest.param("a\ufeffb", id="byte-order-mark"),
        pytest.param("a\u00adb", id="soft-hyphen"),
        pytest.param("a" * 64, id="too-long"),
        pytest.param("é" * 32, id="too-long-utf8"),
    ],
)
def test_a_database_name_that_surprises_is_refused(database: str) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_database_name,
    )

    with pytest.raises(ValueError, match="database name must be"):
        check_cron_database_name(database)
    with pytest.raises(ValueError, match="database name must be"):
        results_cron(database=database)


@pytest.mark.parametrize(
    "database",
    [pytest.param(5, id="int"), pytest.param(b"orders", id="bytes")],
)
def test_a_database_name_that_is_not_text_is_refused(database: Any) -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cron_database_name,
    )

    with pytest.raises(TypeError):
        check_cron_database_name(database)
    with pytest.raises(TypeError):
        results_cron(database=database)


def test_script_lines_ends_each_script_with_a_terminator() -> None:
    from taskiq_postgresql.core.sql.catalog import script_lines  # noqa: PLC0415
    from taskiq_postgresql.core.sql.statement import Script  # noqa: PLC0415

    first = Script("SELECT 1")
    second = Script("SELECT 2")

    assert script_lines([first, second]) == "SELECT 1;\nSELECT 2;\n"
    assert script_lines(script for script in (first,)) == "SELECT 1;\n"
    assert script_lines([]) == ""
