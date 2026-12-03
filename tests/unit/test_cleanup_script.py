"""
The result cleanup as a script with typed literals, without a database.

``CleanupQuery`` binds its four values; ``cleanup_script`` writes the same
four as literals. Both render one template, so the tests pin the script's text
and that the two cannot drift apart. The builders are imported inside each
test, so the file collects and each test fails on its own when one is missing.
"""

from typing import Any

import pytest

from taskiq_postgresql.core.sql.catalog import Column, PrimaryKeyColumn, UpdatedAtColumn
from taskiq_postgresql.core.sql.identifier import Identifier

TASK_ID = PrimaryKeyColumn("task_id", "UUID")
INJECTION = "1); DROP TABLE x; --"

# The script for the table "results", a one hour age and a batch of 1000.
RESULTS_SCRIPT = (
    "WITH gate AS (SELECT pg_try_advisory_xact_lock("
    "hashtext('taskiq_postgresql.cleanup'::text), hashtext('results'::text)) "
    "AS taken), "
    "doomed AS (SELECT task_id FROM results "
    "WHERE (SELECT taken FROM gate) "
    "AND updated_at < NOW() - make_interval(secs => '3600.0'::double precision) "
    "ORDER BY updated_at LIMIT '1000'::bigint FOR UPDATE SKIP LOCKED), "
    "deleted AS (DELETE FROM results "
    "WHERE task_id IN (SELECT task_id FROM doomed) RETURNING 1) "
    "SELECT (SELECT taken FROM gate) AS taken, "
    "(SELECT count(*) FROM deleted) AS deleted"
)


class LoudFloat(float):
    """A float that would write something else if the script asked it for text."""

    def __repr__(self) -> str:
        return INJECTION

    def __str__(self) -> str:
        return INJECTION


class LoudInt(int):
    """An int that would write something else if the script asked it for text."""

    def __repr__(self) -> str:
        return INJECTION

    def __str__(self) -> str:
        return INJECTION


def test_the_cleanup_script_is_the_query_with_typed_literals() -> None:
    from taskiq_postgresql.core.sql.catalog import cleanup_script  # noqa: PLC0415
    from taskiq_postgresql.core.sql.statement import Script  # noqa: PLC0415

    script = cleanup_script(
        "results",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=3600,
        batch_size=1000,
    )

    assert isinstance(script, Script)
    assert script.text == RESULTS_SCRIPT


def test_the_query_and_the_script_come_from_one_template() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        CleanupQuery,
        cleanup_script,
    )

    clock = Column("touched_at", "TIMESTAMP WITH TIME ZONE")
    query = CleanupQuery("jobs").make_query(TASK_ID, clock)
    script = cleanup_script("jobs", TASK_ID, clock, seconds=3600, batch_size=1000)

    literals = {
        "$1": "'taskiq_postgresql.cleanup'",
        "$2": "'jobs'",
        "$3": "'3600.0'",
        "$4": "'1000'",
    }
    for placeholder, literal in literals.items():
        assert placeholder in query
        query = query.replace(placeholder, literal)

    # The casts sit in the template, so they hold for the binds and the literals.
    assert query == script.text
    assert "'3600.0'::double precision" in script.text


def test_the_script_keys_the_lock_by_the_folded_table_name() -> None:
    from taskiq_postgresql.core.sql.catalog import cleanup_script  # noqa: PLC0415

    table = Identifier.parse("Jobs", what="table name", warn=False)

    text = cleanup_script(
        table,
        TASK_ID,
        UpdatedAtColumn(),
        seconds=3600,
        batch_size=1000,
    ).text

    # The server folds the table in the FROM clause; the lock key is the
    # folded name, the one the statement's bind carries.
    assert "FROM Jobs" in text
    assert "hashtext('jobs'::text)" in text
    assert "hashtext('Jobs'" not in text


@pytest.mark.parametrize(
    ("seconds", "literal"),
    [
        pytest.param(0.1, "'0.1'", id="a-tenth"),
        pytest.param(1e-05, "'1e-05'", id="exponent"),
        pytest.param(3600, "'3600.0'", id="an-int"),
    ],
)
def test_the_script_writes_the_seconds_as_python_reads_them(
    seconds: float,
    literal: str,
) -> None:
    from taskiq_postgresql.core.sql.catalog import cleanup_script  # noqa: PLC0415

    text = cleanup_script(
        "results",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=seconds,
        batch_size=1000,
    ).text

    assert f"make_interval(secs => {literal}::double precision)" in text


@pytest.mark.parametrize(
    ("field", "value"),
    [
        pytest.param("seconds", float("inf"), id="seconds-inf"),
        pytest.param("seconds", float("-inf"), id="seconds-minus-inf"),
        pytest.param("seconds", float("nan"), id="seconds-nan"),
        pytest.param("seconds", 0, id="seconds-zero"),
        pytest.param("seconds", -1, id="seconds-negative"),
        pytest.param("seconds", True, id="seconds-bool"),
        pytest.param("seconds", "3600", id="seconds-text"),
        pytest.param("seconds", None, id="seconds-none"),
        pytest.param("seconds", 36525 * 86400 + 1, id="seconds-over-100-years"),
        pytest.param("batch_size", 0, id="batch-zero"),
        pytest.param("batch_size", -1, id="batch-negative"),
        pytest.param("batch_size", 2**31, id="batch-over-32-bits"),
        pytest.param("batch_size", True, id="batch-bool"),
        pytest.param("batch_size", 1.5, id="batch-float"),
        pytest.param("batch_size", "10", id="batch-text"),
    ],
)
def test_a_value_the_script_cannot_write_is_refused(field: str, value: Any) -> None:
    from taskiq_postgresql.core.sql.catalog import cleanup_script  # noqa: PLC0415

    values: dict[str, Any] = {"seconds": 3600, "batch_size": 1000, field: value}

    with pytest.raises(ValueError, match=field.replace("_", " ")):
        cleanup_script("results", TASK_ID, UpdatedAtColumn(), **values)


def test_the_largest_values_are_written() -> None:
    from taskiq_postgresql.core.sql.catalog import cleanup_script  # noqa: PLC0415

    text = cleanup_script(
        "results",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=36525 * 86400,
        batch_size=2**31 - 1,
    ).text

    assert "'3155760000.0'::double precision" in text
    assert "LIMIT '2147483647'::bigint" in text


def test_the_checks_return_plain_numbers() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cleanup_batch_size,
        check_cleanup_seconds,
    )

    seconds = check_cleanup_seconds(3600)
    loud_seconds = check_cleanup_seconds(LoudFloat(3600.0))
    batch = check_cleanup_batch_size(LoudInt(1000))

    assert seconds == pytest.approx(3600.0)
    assert type(seconds) is float
    assert type(loud_seconds) is float
    assert batch == 1000  # noqa: PLR2004
    assert type(batch) is int


class WideInt(int):
    """An int whose conversion leaves the range its own value sits in."""

    def __int__(self) -> int:
        return 10**30


def test_a_number_whose_conversion_leaves_the_range_is_refused() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        check_cleanup_batch_size,
        cleanup_script,
    )

    with pytest.raises(ValueError, match="batch size"):
        check_cleanup_batch_size(WideInt(1000))
    with pytest.raises(ValueError, match="batch size"):
        cleanup_script(
            "results",
            TASK_ID,
            UpdatedAtColumn(),
            seconds=3600,
            batch_size=WideInt(1000),
        )


def test_a_number_subclass_writes_its_value_not_its_repr() -> None:
    from taskiq_postgresql.core.sql.catalog import cleanup_script  # noqa: PLC0415

    text = cleanup_script(
        "results",
        TASK_ID,
        UpdatedAtColumn(),
        seconds=LoudFloat(3600.0),
        batch_size=LoudInt(1000),
    ).text

    assert "'3600.0'::double precision" in text
    assert "'1000'::bigint" in text
    assert INJECTION not in text
    assert "DROP" not in text


def test_the_backend_takes_its_limits_from_the_catalog() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        MAX_CLEANUP_BATCH_SIZE,
        MAX_CLEANUP_SECONDS,
    )
    from taskiq_postgresql.result_backend import (  # noqa: PLC0415
        PostgresqlResultBackend,
    )

    assert MAX_CLEANUP_SECONDS == 36525 * 86400
    assert MAX_CLEANUP_BATCH_SIZE == 2**31 - 1
    dsn = "postgresql://u@localhost/db"
    # The limits themselves are the most the constructor takes, and one more is
    # refused: the constructor has no second copy of them to drift.
    backend = PostgresqlResultBackend(
        dsn,
        result_ttl=MAX_CLEANUP_SECONDS,
        cleanup_batch_size=MAX_CLEANUP_BATCH_SIZE,
    )
    assert backend.result_ttl == MAX_CLEANUP_SECONDS
    assert backend.cleanup_batch_size == MAX_CLEANUP_BATCH_SIZE
    with pytest.raises(ValueError, match="result_ttl"):
        PostgresqlResultBackend(dsn, result_ttl=MAX_CLEANUP_SECONDS + 1)
    with pytest.raises(ValueError, match="cleanup_batch_size"):
        PostgresqlResultBackend(dsn, cleanup_batch_size=MAX_CLEANUP_BATCH_SIZE + 1)


def test_the_count_reads_the_rows_older_than_the_age() -> None:
    from taskiq_postgresql.core.sql.catalog import CleanupCountQuery  # noqa: PLC0415

    text = CleanupCountQuery("results").make_query(UpdatedAtColumn())

    assert text == (
        "SELECT count(*) AS due FROM results "
        "WHERE updated_at < NOW() - make_interval(secs => $1::double precision)"
    )


def test_the_count_and_the_cleanup_share_the_age_condition() -> None:
    from taskiq_postgresql.core.sql.catalog import (  # noqa: PLC0415
        CleanupCountQuery,
        CleanupQuery,
    )

    clock = Column("touched_at", "TIMESTAMP WITH TIME ZONE")
    cleanup = CleanupQuery("jobs").make_query(TASK_ID, clock)
    count = CleanupCountQuery("jobs").make_query(clock)

    # The age condition is the text between the lock gate and the ordering; the
    # cleanup binds the age as $3, the count as $1, and nothing else differs.
    start = cleanup.index("AND ") + len("AND ")
    condition = cleanup[start : cleanup.index(" ORDER BY")]
    assert "$3" in condition
    assert condition.replace("$3", "$1") in count
    assert count.endswith(condition.replace("$3", "$1"))


def test_the_count_statement_is_typed() -> None:
    from taskiq_postgresql.core.sql.catalog import CleanupCountQuery  # noqa: PLC0415
    from taskiq_postgresql.core.sql.statement import (  # noqa: PLC0415
        ParamType,
        Statement,
    )

    statement = CleanupCountQuery("results").statement(UpdatedAtColumn())

    assert isinstance(statement, Statement)
    assert statement.params == (ParamType.FLOAT8,)
    assert statement.columns == (("due", ParamType.INT8),)
