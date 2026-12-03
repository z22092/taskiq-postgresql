"""
``taskiq postgresql cleanup`` without a database.

Every test names the application in a module written for it, and runs the
command in process. The ``pg_cron`` mode and every usage error stop before a
connection, so ``POSTGRESQL_URL`` points at a closed local port or at a string
nothing reads: a test that reached a server would fail on its own.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Iterator, NoReturn
from urllib.parse import urlsplit

import pytest

from taskiq_postgresql.core.sql.catalog import (
    PrimaryKeyColumn,
    UpdatedAtColumn,
    cleanup_cron_script,
    script_lines,
)
from taskiq_postgresql.core.stores.results import ResultStore
from tests.helpers import (
    UNUSED_DSN,
    closed_local_port,
    importable_modules,
    with_netloc,
    word,
)
from tests.test_cli import APP, run_in_process

PROG = "taskiq postgresql"
SCHEDULE = "*/5 * * * *"
TABLE = "jobs_results"
TASK_ID = PrimaryKeyColumn("task_id", "UUID")
WEEK = 7 * 86400.0
# The text a parser that does not know the command answers: none of the
# fragments below may be found in it, or the test would pass without the
# command.
UNKNOWN_COMMAND = "invalid choice"
# Five cron fields the scheduler's grammar accepts, 177 characters long: the
# builder takes 100.
LONG_SCHEDULE = ",".join(str(minute) for minute in range(60)) + " * * * *"

Modules = Callable[..., str]


def app_source(
    *,
    table: str = TABLE,
    messages: str = "jobs_messages",
    dsn: str = 'os.environ["POSTGRESQL_URL"]',
    **options: str,
) -> str:
    """
    Return the source of an application with one broker and its result backend.

    Args:
        table: The table of the result backend.
        messages: The table of the broker.
        dsn: The source text of the connection string both components take; the
            environment's by default.
        **options: Further options of the result backend, as source text, such
            as ``result_ttl="timedelta(days=7)"``.

    Returns:
        The module's source; it reads the connection string and the driver
        from the environment, as the application in ``tests/test_cli.py`` does.
    """
    arguments = "".join(f",\n    {key}={value}" for key, value in options.items())
    return (
        "import os\n"
        "from datetime import timedelta\n\n"
        "from taskiq_postgresql import PostgresqlBroker, PostgresqlResultBackend\n\n"
        f"dsn = {dsn}\n"
        'driver = os.environ.get("APP_DRIVER", "asyncpg")\n\n'
        "result_backend = PostgresqlResultBackend(\n"
        "    dsn=dsn,\n"
        "    driver=driver,\n"
        f"    table_name={table!r}{arguments},\n"
        ")\n"
        "broker = PostgresqlBroker(\n"
        f"    dsn=dsn, driver=driver, table_name={messages!r}\n"
        ").with_result_backend(result_backend)\n"
    )


def expected(
    *,
    seconds: float,
    batch_size: int = 1000,
    table: str = TABLE,
    schedule: str = SCHEDULE,
    **options: Any,
) -> str:
    """The stdout of ``--pg-cron`` for one result backend, as the catalog renders it."""
    return script_lines(
        [
            cleanup_cron_script(
                table,
                TASK_ID,
                UpdatedAtColumn(),
                seconds=seconds,
                batch_size=batch_size,
                schedule=schedule,
                **options,
            ),
        ],
    )


@pytest.fixture
def modules(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Modules]:
    """Write an application module and return its name, with no server to reach."""
    monkeypatch.setenv("POSTGRESQL_URL", UNUSED_DSN)
    monkeypatch.delenv("APP_DRIVER", raising=False)
    with importable_modules(tmp_path, monkeypatch) as write:
        yield lambda **options: write(app_source(**options))


@pytest.fixture
def cleanup(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> Callable[..., tuple[int, str, str]]:
    """Run ``taskiq postgresql cleanup`` in process, with ``--app-dir``."""

    def run(*args: str) -> tuple[int, str, str]:
        return run_in_process(["cleanup", *args, "--app-dir", str(tmp_path)], capsys)

    return run


def at_a_closed_port(monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the application at a port nobody listens on: a connection would fail."""
    monkeypatch.setenv(
        "POSTGRESQL_URL",
        f"postgresql://u@127.0.0.1:{closed_local_port()}/db",
    )


# --- usage errors: status 2, with the command's own message ---------------------

# Each fragment is one the answer to an unknown command cannot hold.
USAGE_ERRORS = [
    pytest.param([], "TARGET", id="no-target"),
    pytest.param(["app"], "module:object", id="not-an-import-path"),
    pytest.param(
        ["TARGET", "--older-than", "soon"],
        "expected a number of seconds",
        id="older-than-not-a-number",
    ),
    pytest.param(["TARGET", "--older-than", "0"], "--older-than", id="older-than-zero"),
    pytest.param(
        ["TARGET", "--older-than", "-1"],
        "--older-than",
        id="older-than-negative",
    ),
    pytest.param(
        ["TARGET", "--older-than", "inf"],
        "--older-than",
        id="older-than-inf",
    ),
    pytest.param(
        ["TARGET", "--older-than", "nan"],
        "--older-than",
        id="older-than-nan",
    ),
    pytest.param(
        ["TARGET", "--older-than", str(36525 * 86400 + 1)],
        "--older-than",
        id="older-than-beyond-100-years",
    ),
    pytest.param(["TARGET", "--batch-size", "0"], "--batch-size", id="batch-size-zero"),
    pytest.param(
        ["TARGET", "--batch-size", str(2**31)],
        "--batch-size",
        id="batch-size-above-int32",
    ),
    pytest.param(
        ["TARGET", "--batch-size", "1.5"],
        "--batch-size",
        id="batch-size-not-whole",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", "* * * * mon"],
        "--pg-cron",
        id="pg-cron-day-name",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", "* * * * 7"],
        "--pg-cron",
        id="pg-cron-sunday-as-7",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", "* * * *"], "--pg-cron", id="pg-cron-four-fields"
    ),
    pytest.param(["TARGET", "--pg-cron", "* * * * '"], "--pg-cron", id="pg-cron-quote"),
    pytest.param(
        ["TARGET", "--pg-cron", LONG_SCHEDULE],
        "schedule must be 1 to 100 characters",
        id="pg-cron-over-100-characters",
    ),
    pytest.param(
        ["TARGET", "--dry-run", "--pg-cron", SCHEDULE],
        "not allowed with",
        id="dry-run-with-pg-cron",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", SCHEDULE, "--job-name", "a'b"],
        "job name must be",
        id="job-name-quote",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", SCHEDULE, "--job-name", "a b"],
        "job name must be",
        id="job-name-space",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", SCHEDULE, "--job-name", "$x"],
        "job name must be",
        id="job-name-leading-dollar",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", SCHEDULE, "--job-name", "a" * 101],
        "job name must be",
        id="job-name-too-long",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", SCHEDULE, "--job-name", ".x"],
        "job name must be",
        id="job-name-leading-dot",
    ),
    pytest.param(
        ["TARGET", "--job-name", "orders"],
        "--job-name needs --pg-cron",
        id="job-name-without-pg-cron",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", SCHEDULE, "--database", ""],
        "database name must be",
        id="database-empty",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", SCHEDULE, "--database", "billing\n"],
        "database name must be",
        id="database-newline",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", SCHEDULE, "--database", "a\x00b"],
        "database name must be",
        id="database-nul",
    ),
    pytest.param(
        ["TARGET", "--pg-cron", SCHEDULE, "--database", "a" * 64],
        "database name must be",
        id="database-too-long",
    ),
    pytest.param(
        ["TARGET", "--database", "billing"],
        "--database needs --pg-cron",
        id="database-without-pg-cron",
    ),
]


@pytest.mark.parametrize(("args", "fragment"), USAGE_ERRORS)
def test_a_cleanup_usage_error_exits_with_2(
    args: list[str],
    fragment: str,
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    target = f"{modules()}:broker"

    code, out, err = cleanup(*[target if arg == "TARGET" else arg for arg in args])

    # The status alone proves nothing: a parser that does not know the command
    # exits with 2 as well, so the message has to be the command's own.
    assert UNKNOWN_COMMAND not in err
    assert fragment in err
    assert (code, out) == (2, "")


def test_a_schedule_the_catalog_refuses_is_refused_before_a_target_is_imported(
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    # A schedule the scheduler's grammar takes but the builder cannot write:
    # the usage error comes from the parse, so the import that would fail with 1
    # never runs.
    code, out, err = cleanup("no_such_module_here:broker", "--pg-cron", LONG_SCHEDULE)

    assert UNKNOWN_COMMAND not in err
    assert "schedule must be 1 to 100 characters" in err
    assert (code, out) == (2, "")


def test_cleanup_pg_cron_refuses_a_backend_whose_timer_is_on(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    # result_ttl and the default cleanup_interval: startup() would start the
    # timer in every process beside the pg_cron job.
    module = modules(result_ttl="timedelta(days=7)")

    code, out, err = cleanup(f"{module}:broker", "--pg-cron", SCHEDULE)

    assert UNKNOWN_COMMAND not in err
    assert "cleanup_interval=None" in err
    assert f"{TABLE}: --pg-cron" in err
    assert (code, out) == (2, "")


def test_cleanup_pg_cron_prints_nothing_when_one_of_two_timers_is_on(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    quiet = modules(
        table="quiet_results",
        result_ttl="timedelta(days=7)",
        cleanup_interval="None",
    )
    loud = modules(table="loud_results", result_ttl="timedelta(days=7)")

    code, out, err = cleanup(f"{quiet}:broker", f"{loud}:broker", "--pg-cron", SCHEDULE)

    assert UNKNOWN_COMMAND not in err
    assert "loud_results: --pg-cron" in err
    assert "quiet_results: --pg-cron" not in err
    assert (code, out) == (2, "")


def test_cleanup_pg_cron_prints_the_sql_for_a_backend_without_result_ttl(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # No result_ttl, so the timer never runs whatever cleanup_interval is (its
    # default is 3600): the age comes from --older-than alone.
    module = modules()
    at_a_closed_port(monkeypatch)

    code, out, err = cleanup(
        f"{module}:broker",
        "--pg-cron",
        SCHEDULE,
        "--older-than",
        "3600",
    )

    assert "cleanup_interval=None" not in err
    assert out == expected(seconds=3600.0)
    assert (code, err) == (0, "")


def test_cleanup_pg_cron_with_database_prints_schedule_in_database(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = modules(result_ttl="timedelta(days=7)", cleanup_interval="None")
    at_a_closed_port(monkeypatch)

    code, out, err = cleanup(
        f"{module}:broker",
        "--pg-cron",
        SCHEDULE,
        "--database",
        "billing",
    )

    assert out == expected(seconds=WEEK, database="billing")
    assert out.startswith("SELECT cron.schedule_in_database(")
    assert out.endswith(", 'billing');\n")
    assert (code, err) == (0, "")


def test_cleanup_pg_cron_with_database_and_job_name_names_the_job_first(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = modules(result_ttl="timedelta(days=7)", cleanup_interval="None")
    at_a_closed_port(monkeypatch)

    code, out, err = cleanup(
        f"{module}:broker",
        "--pg-cron",
        SCHEDULE,
        "--job-name",
        "taskiq_cleanup_billing",
        "--database",
        "billing",
    )

    assert out == expected(
        seconds=WEEK,
        job_name="taskiq_cleanup_billing",
        database="billing",
    )
    assert out.startswith("SELECT cron.schedule_in_database('taskiq_cleanup_billing', ")
    assert (code, err) == (0, "")


def test_cleanup_job_name_refuses_more_than_one_result_backend(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    first = modules(table="first_results", cleanup_interval="None")
    second = modules(table="second_results", cleanup_interval="None")

    code, out, err = cleanup(
        f"{first}:broker",
        f"{second}:broker",
        "--pg-cron",
        SCHEDULE,
        "--older-than",
        "3600",
        "--job-name",
        "x",
    )

    assert UNKNOWN_COMMAND not in err
    assert "names one pg_cron job" in err
    assert (code, out) == (2, "")


def test_cleanup_database_refuses_more_than_one_result_backend(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    # One name for every job would put a table in a database that lacks it.
    first = modules(table="first_results", cleanup_interval="None")
    second = modules(table="second_results", cleanup_interval="None")

    code, out, err = cleanup(
        f"{first}:broker",
        f"{second}:broker",
        "--pg-cron",
        SCHEDULE,
        "--older-than",
        "3600",
        "--database",
        "billing",
    )

    assert UNKNOWN_COMMAND not in err
    assert "names one database" in err
    assert (code, out) == (2, "")


def shared_table(modules: Modules, *dsns: str) -> list[str]:
    """Write one application per DSN source, all with the same result table."""
    return [
        modules(
            table="shared_results",
            dsn=dsn,
            result_ttl="timedelta(days=7)",
            cleanup_interval="None",
        )
        for dsn in dsns
    ]


def test_cleanup_says_which_result_backend_a_repeated_table_leaves_out(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    first, second = shared_table(
        modules,
        repr("postgresql://u@one.invalid/orders"),
        repr("postgresql://u@two.invalid/billing"),
    )

    code, out, err = cleanup(
        f"{first}:broker",
        f"{second}:broker",
        "--pg-cron",
        SCHEDULE,
    )

    # One call, as before: the first result backend keeps the table.
    assert out == expected(table="shared_results", seconds=WEEK)
    assert code == 0
    (line,) = err.splitlines()
    assert line.startswith(f"{PROG}: warning: {second}:broker")
    assert "shared_results" in line
    assert f"{first}:broker" in line
    # Never a connection string, not even its host.
    assert "invalid" not in err


def test_cleanup_stays_silent_when_a_repeated_table_has_one_connection_string(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    first, second = shared_table(
        modules,
        repr("postgresql://u@one.invalid/orders"),
        repr("postgresql://u@one.invalid/orders"),
    )

    code, out, err = cleanup(
        f"{first}:broker",
        f"{second}:broker",
        "--pg-cron",
        SCHEDULE,
    )

    assert out == expected(table="shared_results", seconds=WEEK)
    assert (code, err) == (0, "")


def test_cleanup_never_resolves_a_dsn_callable_to_compare_a_repeated_table(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    # The callable raises when it is called: a comparison that resolved it
    # would end with 1, and --pg-cron connects to nothing.
    first, second = shared_table(
        modules,
        repr("postgresql://u@one.invalid/orders"),
        "(lambda: 1 / 0)",
    )

    code, out, err = cleanup(
        f"{first}:broker",
        f"{second}:broker",
        "--pg-cron",
        SCHEDULE,
    )

    assert out == expected(table="shared_results", seconds=WEEK)
    assert (code, err) == (0, "")


def test_cleanup_pg_cron_prints_one_schedule_per_result_backend_and_connects_nowhere(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = modules(
        table="first_results",
        result_ttl="timedelta(days=7)",
        cleanup_interval="None",
    )
    second = modules(
        table="second_results",
        result_ttl="timedelta(days=1)",
        cleanup_interval="None",
    )
    # Any attempt to connect would fail on this port and exit with 1.
    at_a_closed_port(monkeypatch)

    code, out, err = cleanup(
        f"{first}:broker",
        f"{second}:broker",
        "--pg-cron",
        SCHEDULE,
    )

    assert out == expected(table="first_results", seconds=WEEK) + expected(
        table="second_results",
        seconds=86400.0,
    )
    assert out.count("cron.schedule(") == 2  # noqa: PLR2004
    assert (code, err) == (0, "")


def test_cleanup_pg_cron_takes_a_scheduler_target_and_connects_nowhere(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = APP.replace(
        '    field_for_task_id="Text",\n',
        '    field_for_task_id="Text",\n    result_ttl=7 * 86400,\n'
        "    cleanup_interval=None,\n",
    )
    assert "cleanup_interval=None" in source
    at_a_closed_port(monkeypatch)
    with importable_modules(tmp_path, monkeypatch) as write:
        module = write(source)

        code, out, err = run_in_process(
            [
                "cleanup",
                f"{module}:scheduler",
                "--pg-cron",
                SCHEDULE,
                "--app-dir",
                str(tmp_path),
            ],
            capsys,
        )

    # The scheduler brings a broker, a result backend and a source: one result
    # backend, so one call.
    assert out == expected(
        table="cli_results",
        seconds=WEEK,
    )
    assert (code, err) == (0, "")


def test_cleanup_pg_cron_never_binds_a_store(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A link that raises, besides the closed port: the mode must not so much as
    # point a store at the connection string.
    def refuse(self: ResultStore, dsn: str) -> NoReturn:
        msg = "pg_cron mode bound a store"
        raise AssertionError(msg)

    monkeypatch.setattr(ResultStore, "bind", refuse)
    module = modules(result_ttl="timedelta(days=7)", cleanup_interval="None")

    code, out, err = cleanup(f"{module}:broker", "--pg-cron", SCHEDULE)

    assert out == expected(seconds=WEEK)
    assert (code, err) == (0, "")


def test_cleanup_pg_cron_takes_the_age_and_the_batch_from_the_flags(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    module = modules(result_ttl="timedelta(days=1)", cleanup_interval="None")

    code, out, err = cleanup(
        f"{module}:broker",
        "--pg-cron",
        SCHEDULE,
        "--older-than",
        "604800",
        "--batch-size",
        "10",
    )

    assert out == expected(seconds=604800.0, batch_size=10)
    assert (code, err) == (0, "")


def test_cleanup_pg_cron_takes_the_age_and_the_batch_of_the_backend(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    module = modules(
        result_ttl="timedelta(hours=2)",
        cleanup_interval="None",
        cleanup_batch_size="25",
    )

    code, out, err = cleanup(f"{module}:broker", "--pg-cron", SCHEDULE)

    assert out == expected(seconds=7200.0, batch_size=25)
    assert (code, err) == (0, "")


@pytest.mark.parametrize(
    "name",
    ["taskiq_cleanup_orders", "taskiq_postgresql.cleanup.jobs$$x"],
    ids=["a-name", "a-default-name-with-dollars"],
)
def test_cleanup_pg_cron_names_the_job_from_the_flag(
    name: str,
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    module = modules(result_ttl="timedelta(days=7)", cleanup_interval="None")

    code, out, err = cleanup(
        f"{module}:broker",
        "--pg-cron",
        SCHEDULE,
        "--job-name",
        name,
    )

    assert out == expected(seconds=WEEK, job_name=name)
    assert out.startswith(f"SELECT cron.schedule('{name}', ")
    assert (code, err) == (0, "")


def test_cleanup_warns_when_older_than_is_below_result_ttl(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    halves = (word(), word())
    password = f"{halves[0]}x{halves[1]}"
    monkeypatch.setenv(
        "POSTGRESQL_URL",
        with_netloc(
            urlsplit("postgresql://u@localhost/db"),
            password=password,
            address=f"127.0.0.1:{closed_local_port()}",
        ).geturl(),
    )
    module = modules(result_ttl="timedelta(days=7)", cleanup_interval="None")

    code, out, err = cleanup(
        f"{module}:broker",
        "--pg-cron",
        SCHEDULE,
        "--older-than",
        "60",
    )

    assert f"{PROG}: warning: {TABLE}: --older-than 60.0 is below result_ttl" in err
    assert "(604800.0 seconds)" in err
    assert out == expected(seconds=60.0)
    assert code == 0
    # The warning is built from the table and two numbers, never the string.
    assert password not in out + err
    for half in halves:
        assert half not in out + err


@pytest.mark.parametrize(
    "flags",
    [["--older-than", "604800"], [], ["--older-than", "1000000"]],
    ids=["at-result-ttl", "no-flag", "above-result-ttl"],
)
def test_cleanup_does_not_warn_at_or_above_result_ttl(
    flags: list[str],
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    module = modules(result_ttl="timedelta(days=7)", cleanup_interval="None")

    code, out, err = cleanup(f"{module}:broker", "--pg-cron", SCHEDULE, *flags)

    # A printed script is the positive signal that the command ran at all.
    assert out.startswith("SELECT cron.schedule(")
    assert (code, err) == (0, "")


def test_cleanup_does_not_warn_on_a_backend_without_result_ttl(
    modules: Modules,
    cleanup: Callable[..., tuple[int, str, str]],
) -> None:
    # Nothing to compare the age with.
    module = modules()

    code, out, err = cleanup(
        f"{module}:broker",
        "--pg-cron",
        SCHEDULE,
        "--older-than",
        "1",
    )

    assert out == expected(seconds=1.0)
    assert (code, err) == (0, "")


def test_cleanup_fails_with_1_without_result_ttl_or_older_than(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The application of tests/test_cli.py: its result backend has no
    # result_ttl. The port is closed, so only a refusal before the connection
    # can end with this message.
    at_a_closed_port(monkeypatch)
    with importable_modules(tmp_path, monkeypatch) as write:
        module = write(APP)

        code, out, err = run_in_process(
            ["cleanup", f"{module}:broker", "--app-dir", str(tmp_path)],
            capsys,
        )

    assert UNKNOWN_COMMAND not in err
    assert err.startswith(f"{PROG}: error: ValueError: cleanup needs --older-than")
    assert "cli_results" in err
    assert (code, out) == (1, "")


def test_cleanup_fails_with_1_on_a_target_without_a_result_backend(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("POSTGRESQL_URL", UNUSED_DSN)
    with importable_modules(tmp_path, monkeypatch) as write:
        module = write(APP)

        code, out, err = run_in_process(
            [
                "cleanup",
                f"{module}:source",
                "--older-than",
                "60",
                "--app-dir",
                str(tmp_path),
            ],
            capsys,
        )

    assert UNKNOWN_COMMAND not in err
    assert err.startswith(f"{PROG}: error: LookupError: ")
    assert "PostgresqlResultBackend" in err
    assert (code, out) == (1, "")


def test_cleanup_is_listed_by_the_command_and_its_help_names_the_exit_status(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, out, _ = run_in_process(["cleanup", "--help"], capsys)

    assert code == 0
    # argparse wraps the help to the terminal's width.
    out = " ".join(out.split())
    for fragment in (
        "Exit status:",
        "--job-name",
        "--database",
        "cron.schedule_in_database",
        "below a backend's result_ttl",
    ):
        assert fragment in out


def test_the_command_help_lists_cleanup(capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = run_in_process(["--help"], capsys)

    assert code == 0
    assert "cleanup" in out
