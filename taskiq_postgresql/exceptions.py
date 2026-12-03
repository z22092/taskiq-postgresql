from typing import TYPE_CHECKING, Final, Iterable, Optional, Sequence

from taskiq_postgresql.core.sql.identifier import excerpt

if TYPE_CHECKING:
    from taskiq_postgresql.migrations import PendingStep, SchemaProblem

HOW_TO_MIGRATE: Final = (
    "Create what is missing with `taskiq postgresql migrate <module>:<object>`, "
    "with the SQL `taskiq postgresql plan <module>:<object>` prints, or with an "
    "Alembic revision (`alembic revision --autogenerate`); or start once with "
    "run_migrations=True."
)
"""
What creates a missing table, column or index: the ways to run the steps.

``<module>:<object>`` stays for the reader to fill in: a component cannot
know the import path of the application that built it.
"""


CONNECTION_STRING_SHOWN: Final = "<connection string>"
"""What an error shows in place of a value that looks like a connection string."""

_CONNECTION_STRING_MARKERS: Final = ("://", "@", "=")


class BaseTaskiqAsyncpgError(Exception):
    """Base error for all possible exception in the lib."""


class DatabaseConnectionError(BaseTaskiqAsyncpgError):
    """Error if cannot connect to PostgreSQL."""


class UnknownDriverError(LookupError, ValueError):
    """
    No installed package registers the driver asked for.

    A ``ValueError`` too, so code that caught the error for an unsupported
    driver name keeps catching it.

    A value that looks like a connection string (it holds ``://``, ``@`` or
    ``=``) was most likely given where the driver name belongs, and a connection
    string holds a password: the error says so and quotes none of it, and no
    attribute, argument or ``repr`` of the error keeps it.

    Attributes:
        driver_name: The name asked for; ``CONNECTION_STRING_SHOWN`` for a value
            that looks like a connection string.
        available: The driver names available.
    """

    def __init__(
        self,
        driver_name: str,
        available: Iterable[str],
        bundled: Optional[str] = None,
    ) -> None:
        """
        Build the error.

        Args:
            driver_name: The name asked for.
            available: The driver names available.
            bundled: The bundled driver whose name ``driver_name`` only
                differs from by case, if any.
        """
        self.available = tuple(available)
        listed = f"available drivers: {', '.join(self.available) or 'none'}"
        if any(marker in driver_name for marker in _CONNECTION_STRING_MARKERS):
            self.driver_name = CONNECTION_STRING_SHOWN
            message = (
                "unknown driver: the value given as the driver looks like a "
                f"connection string, not a driver name; {listed}"
            )
        elif bundled is not None:
            self.driver_name = driver_name
            # The name comes from configuration: keep it on one line and cut.
            message = (
                f"unknown driver {excerpt(driver_name)}: the bundled driver is "
                f"spelled {bundled!r}; {listed}"
            )
        else:
            self.driver_name = driver_name
            message = f"unknown driver {excerpt(driver_name)}; {listed}"
        super().__init__(message)


class AmbiguousDriverError(LookupError):
    """
    Several installed packages register the driver asked for.

    Attributes:
        driver_name: The name asked for.
        distributions: The packages that register it, sorted.
    """

    def __init__(self, driver_name: str, distributions: Iterable[str]) -> None:
        self.driver_name = driver_name
        self.distributions = tuple(distributions)
        super().__init__(
            f"driver {driver_name!r} is registered by several installed "
            f"packages: {', '.join(self.distributions)}; uninstall all but "
            "one of them",
        )


class ResultIsMissingError(BaseTaskiqAsyncpgError):
    """Error if cannot retrieve result from PostgreSQL."""


class SchemaNotReadyError(BaseTaskiqAsyncpgError):
    """
    A component's table lacks what the component needs, and it does not migrate.

    With ``run_migrations=False``, ``startup()`` raises it before anything else
    starts when the table is missing, when a migration step that adds columns
    has not run (a broker table created by 0.4.x lacks ``channel`` and
    ``not_before``), when a step that makes a column nullable has not run, or
    when something no step fixes keeps the component from working. Nothing is
    created: the message says how to create what a step creates
    (``HOW_TO_MIGRATE``), and what to do about the rest.

    Attributes:
        table: The table name.
        pending: The migration steps the table still needs.
        problems: What is wrong in a way no step fixes, each with what to do.
    """

    def __init__(
        self,
        table: str,
        pending: Sequence["PendingStep"] = (),
        problems: Sequence["SchemaProblem"] = (),
    ) -> None:
        self.table = table
        self.pending = tuple(pending)
        self.problems = tuple(problems)
        super().__init__(_not_ready_message(table, self.pending, self.problems))


def _not_ready_message(
    table: str,
    pending: Sequence["PendingStep"],
    problems: Sequence["SchemaProblem"],
) -> str:
    required = [item for item in pending if item.severity == "required"]
    found = []
    if any(item.table_missing for item in required):
        steps = ", ".join(f"step {item.step.number}" for item in pending)
        found.append(f"the table does not exist ({steps} not run)")
    else:
        found.extend(
            f"step {item.step.number} has not run ({item.describe()})"
            for item in required
        )
    found.extend(problem.detail for problem in problems)
    message = f"{table} is not ready and run_migrations is off: {'; '.join(found)}."
    # Running the steps only helps when a step is what is missing; a problem
    # keeps its own advice, and an index alone does not stop a start.
    return f"{message} {HOW_TO_MIGRATE}" if required else message
