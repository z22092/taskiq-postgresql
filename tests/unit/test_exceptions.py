"""
What ``SchemaNotReadyError`` tells a person.

The error is built from a plan's pending steps and problems, so these tests
need no database.
"""

import pytest

from taskiq_postgresql.core.registry import driver_registry
from taskiq_postgresql.exceptions import SchemaNotReadyError, UnknownDriverError
from taskiq_postgresql.migrations import PendingStep, SchemaProblem, table_schema
from tests.helpers import word

# Commands that only run migration steps.
STEP_COMMANDS = ("taskiq postgresql migrate", "taskiq postgresql plan")


def test_a_problem_no_step_fixes_is_not_sent_to_the_steps() -> None:
    broker = table_schema("broker")
    step_2 = broker.steps[1]
    # A table that lost a column the CREATE TABLE of step 1 makes, and that
    # also lacks the index of step 2.
    lost_column = SchemaProblem(
        table=broker.name,
        code="missing_column",
        severity="required",
        detail=(
            f"{broker.name} has no column labels, which step 1 creates with "
            "the table: add it by hand"
        ),
    )
    index_only = PendingStep(
        table=broker.name,
        kind="broker",
        step=step_2,
        table_missing=False,
        missing_columns=(),
        missing_indexes=tuple(index.name for index in step_2.objects.indexes),
    )

    message = str(SchemaNotReadyError(broker.name, [index_only], [lost_column]))

    assert lost_column.detail in message
    # Running the steps would add the index and leave the column missing.
    for command in STEP_COMMANDS:
        assert command not in message
    assert "run_migrations=True" not in message


# A connection string given where a driver name belongs holds a password, and an
# error is logged, printed and sent to trackers: it quotes none of it.


@pytest.mark.parametrize(
    "template",
    [
        "postgresql://user:{secret}@db.invalid/app",
        "user:{secret}@db.invalid",
        "host=db.invalid user=app password={secret}",
    ],
)
def test_a_connection_string_given_as_the_driver_name_is_quoted_nowhere(
    template: str,
) -> None:
    secret = word()
    given = template.format(secret=secret)

    error = UnknownDriverError(given, ["asyncpg", "psycopg"])

    assert "looks like a connection string" in str(error)
    assert "available drivers: asyncpg, psycopg" in str(error)
    shown = (
        str(error),
        repr(error),
        *(repr(arg) for arg in error.args),
        *(repr(value) for value in vars(error).values()),
    )
    for text in shown:
        assert secret not in text
        assert "db.invalid" not in text


def test_a_connection_string_given_to_the_registry_is_quoted_nowhere() -> None:
    secret = word()

    with pytest.raises(UnknownDriverError) as unknown:
        driver_registry(list).load(f"postgresql://user:{secret}@db.invalid/app")

    assert "looks like a connection string" in str(unknown.value)
    assert secret not in repr(unknown.value)
    assert secret not in repr(vars(unknown.value))


def test_an_unknown_name_that_is_no_connection_string_is_still_quoted() -> None:
    error = UnknownDriverError("nope", ["asyncpg"])

    assert str(error) == "unknown driver 'nope'; available drivers: asyncpg"
    assert error.driver_name == "nope"
