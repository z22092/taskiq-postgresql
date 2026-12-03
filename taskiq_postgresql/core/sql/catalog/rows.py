"""The row queries the components run, and the notification the broker sends."""

import math
from typing import Final, Literal, Optional, Sequence, Union

from taskiq_postgresql.core.sql.catalog.base import QueryBase, _sql_literal
from taskiq_postgresql.core.sql.catalog.columns import ClaimColumns, Column
from taskiq_postgresql.core.sql.catalog.locks import CLEANUP_LOCK_NAMESPACE
from taskiq_postgresql.core.sql.identifier import Identifier, as_identifier
from taskiq_postgresql.core.sql.statement import ParamType, Script, Statement

# 100 years (36525 days): NOW() minus a longer age leaves the range of
# timestamptz, and the statement would fail on every run.
MAX_CLEANUP_SECONDS: Final = 36525 * 86400
# The server reads the batch size as a bigint and LIMIT takes no more; a
# 32-bit ceiling keeps one statement's work and locks bounded.
MAX_CLEANUP_BATCH_SIZE: Final = 2**31 - 1

# One template for the cleanup in both forms: the query binds the four values
# (``$1`` to ``$4``), the script writes them as literals. The casts are part of
# the template, so they hold for the binds and for the literals alike.
_CLEANUP_TEMPLATE: Final = (
    "WITH gate AS (SELECT pg_try_advisory_xact_lock("
    "hashtext({namespace}::text), hashtext({key}::text)) AS taken), "
    "doomed AS (SELECT {primary_key} FROM {table} "
    "WHERE (SELECT taken FROM gate) AND {age} "
    "ORDER BY {clock} LIMIT {batch_size}::bigint FOR UPDATE SKIP LOCKED), "
    "deleted AS (DELETE FROM {table} "
    "WHERE {primary_key} IN (SELECT {primary_key} FROM doomed) RETURNING 1) "
    "SELECT (SELECT taken FROM gate) AS taken, "
    "(SELECT count(*) FROM deleted) AS deleted"
)
_AGE_CONDITION: Final = (
    "{clock} < NOW() - make_interval(secs => {seconds}::double precision)"
)


def _returning(
    columns: Optional[Sequence[Column]],
) -> tuple[tuple[str, ParamType], ...]:
    return tuple((column.name, column.result_type) for column in columns or ())


class InsertQuery(QueryBase):
    """Query to insert a row into a table."""

    def make_query(
        self,
        columns: Sequence[Column],
        returning: Optional[Sequence[Column]] = None,
    ) -> str:
        """Return the query as a string."""
        placeholders = ", ".join(
            column.placeholder(position)
            for position, column in enumerate(columns, start=1)
        )
        return (
            f"INSERT INTO {self.table_name} "  # noqa: S608
            f"({', '.join(column.name for column in columns)}) "
            f"VALUES ({placeholders})"
            + (
                f" RETURNING {', '.join(column.name for column in returning)}"
                if returning is not None
                else ""
            )
        )

    def statement(
        self,
        columns: Sequence[Column],
        returning: Optional[Sequence[Column]] = None,
    ) -> Statement:
        """Return the query typed, one parameter per column."""
        return Statement(
            self.make_query(columns, returning),
            tuple(column.bind_type for column in columns),
            _returning(returning),
        )


class InsertOrUpdateQuery(QueryBase):
    """Query to insert or update a row into a table."""

    def make_query(
        self,
        columns: Sequence[Column],
        returning: Optional[Sequence[Column]],
        on_conflict_columns: Sequence[Column],
        on_conflict_action: Literal["UPDATE", "NOTHING"] = "UPDATE",
        on_conflict_update_columns: Optional[Sequence[Column]] = None,
    ) -> str:
        """Return the query as a string."""
        insert_query = InsertQuery(self.table).make_query(columns)
        returning_query = (
            f" RETURNING {', '.join(column.name for column in returning)}"
            if returning is not None
            else ""
        )
        conflict_query = ", ".join(column.name for column in on_conflict_columns)
        if on_conflict_action == "UPDATE":
            if on_conflict_update_columns is None:
                raise ValueError(
                    "on_conflict_update_columns is required when "
                    "on_conflict_action is UPDATE",
                )

            set_query = ", ".join(
                f"{column.name} = EXCLUDED.{column.name}"
                for column in on_conflict_update_columns
            )
            update_query = f"ON CONFLICT ({conflict_query}) DO UPDATE SET {set_query}"
            return f"{insert_query} {update_query} {returning_query}"

        nothing_query = f"ON CONFLICT ({conflict_query}) DO NOTHING"
        return f"{insert_query} {nothing_query}{returning_query}"

    def statement(
        self,
        columns: Sequence[Column],
        returning: Optional[Sequence[Column]],
        on_conflict_columns: Sequence[Column],
        on_conflict_action: Literal["UPDATE", "NOTHING"] = "UPDATE",
        on_conflict_update_columns: Optional[Sequence[Column]] = None,
    ) -> Statement:
        """Return the query typed, one parameter per inserted column."""
        return Statement(
            self.make_query(
                columns,
                returning,
                on_conflict_columns,
                on_conflict_action,
                on_conflict_update_columns,
            ),
            tuple(column.bind_type for column in columns),
            _returning(returning),
        )


class DeleteQuery(QueryBase):
    """Query to delete a row from a table."""

    def make_query(self, column: Column) -> str:
        """Return the query as a string."""
        return f"DELETE FROM {self.table_name} WHERE {column.name} = $1"  # noqa: S608

    def statement(self, column: Column) -> Statement:
        """Return the query typed: ``$1`` is the value of ``column``."""
        return Statement(self.make_query(column), (column.bind_type,))


class ClaimDueQuery(QueryBase):
    """
    Query deleting the oldest due row of the channel ``$1``, returning columns.

    It skips rows another claim holds instead of waiting for them.
    """

    def make_query(
        self,
        primary_key: Column,
        claim_columns: ClaimColumns,
        returning: Sequence[Column],
    ) -> str:
        """Return the query as a string."""
        channel = claim_columns.channel.name
        not_before = claim_columns.not_before.name
        return (
            f"DELETE FROM {self.table_name} WHERE {primary_key.name} = ("  # noqa: S608
            f"SELECT {primary_key.name} FROM {self.table_name} "
            f"WHERE {channel} = $1 AND {not_before} <= NOW() "
            f"ORDER BY {not_before}, {primary_key.name} LIMIT 1 FOR UPDATE SKIP LOCKED"
            f") RETURNING {', '.join(column.name for column in returning)}"
        )

    def statement(
        self,
        primary_key: Column,
        claim_columns: ClaimColumns,
        returning: Sequence[Column],
    ) -> Statement:
        """Return the query typed: ``$1`` is the channel."""
        return Statement(
            self.make_query(primary_key, claim_columns, returning),
            (claim_columns.channel.bind_type,),
            _returning(returning),
        )


class ClaimByIdQuery(QueryBase):
    """
    Query deleting the row whose id is ``$2``, returning columns.

    It takes the row only once it is due, and only if it belongs to the
    channel ``$1`` or to none (a row written before the channel column).
    """

    def make_query(
        self,
        primary_key: Column,
        claim_columns: ClaimColumns,
        returning: Sequence[Column],
    ) -> str:
        """Return the query as a string."""
        channel = claim_columns.channel.name
        not_before = claim_columns.not_before.name
        return (
            f"DELETE FROM {self.table_name} "  # noqa: S608
            f"WHERE {primary_key.name} = $2 AND {not_before} <= NOW() "
            f"AND ({channel} = $1 OR {channel} IS NULL) "
            f"RETURNING {', '.join(column.name for column in returning)}"
        )

    def statement(
        self,
        primary_key: Column,
        claim_columns: ClaimColumns,
        returning: Sequence[Column],
    ) -> Statement:
        """Return the query typed: ``$1`` is the channel, ``$2`` the id."""
        return Statement(
            self.make_query(primary_key, claim_columns, returning),
            (claim_columns.channel.bind_type, primary_key.bind_type),
            _returning(returning),
        )


def _cleanup_sql(
    table_name: str,
    primary_key: Column,
    updated_at: Column,
    *,
    namespace: str,
    key: str,
    seconds: str,
    batch_size: str,
) -> str:
    # The values are spelled by the caller: placeholders for the query, checked
    # literals for the script. No identifier or number written here holds a
    # brace, so formatting the template twice is safe.
    age = _AGE_CONDITION.format(clock=updated_at.name, seconds=seconds)
    return _CLEANUP_TEMPLATE.format(
        namespace=namespace,
        key=key,
        primary_key=primary_key.name,
        table=table_name,
        age=age,
        clock=updated_at.name,
        batch_size=batch_size,
    )


def check_cleanup_seconds(value: float) -> float:
    """
    Refuse an age that no cleanup could use, and return it as a plain float.

    Args:
        value: The age in seconds a row must have to be deleted.

    Returns:
        ``float(value)``: the script writes this number, never the object it
        was handed, so a subclass with a ``__repr__`` of its own cannot write
        its own text.

    Raises:
        ValueError: if ``value`` is not a number above zero and at most 100
            years in seconds (a ``bool`` or a text is not a number, and an
            infinite or ``NaN`` value is refused: the server would read
            ``'inf'`` and ``'NaN'`` as a ``double precision``).
    """
    # A bool is an int, and True would read as one second.
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        msg = f"seconds must be a number of seconds, got {value!r:.50}"
        raise ValueError(msg)
    try:
        seconds = float(value)
    except OverflowError:
        # An int too large for a float is above the limit all the same.
        seconds = math.inf
    if not math.isfinite(seconds) or not 0 < seconds <= MAX_CLEANUP_SECONDS:
        msg = (
            f"seconds must be above 0 and at most {MAX_CLEANUP_SECONDS} "
            f"(100 years), got {value!r:.50}"
        )
        raise ValueError(msg)
    return seconds


def check_cleanup_batch_size(value: int) -> int:
    """
    Refuse a batch size that no cleanup could use, and return it as a plain int.

    Args:
        value: The most rows one statement deletes.

    Returns:
        ``int(value)``, for the reason ``check_cleanup_seconds`` gives.

    Raises:
        ValueError: if ``value`` is not an int from 1 to 2147483647 (a ``bool``
            is not).
    """
    # A bool is an int, and True would read as a batch of 1.
    # The range is checked on the converted number: a subclass's ``__int__`` can
    # answer with a value its own comparisons never showed.
    batch = (
        int(value) if isinstance(value, int) and not isinstance(value, bool) else None
    )
    if batch is None or not 1 <= batch <= MAX_CLEANUP_BATCH_SIZE:
        msg = (
            f"batch size must be an int from 1 to {MAX_CLEANUP_BATCH_SIZE}, "
            f"got {value!r:.50}"
        )
        raise ValueError(msg)
    return batch


def cleanup_script(
    table: Union[Identifier, str],
    primary_key: Column,
    updated_at: Column,
    *,
    seconds: float,
    batch_size: int,
) -> Script:
    """
    Return the cleanup ``CleanupQuery`` runs, with its four values as literals.

    A script has no bind parameters, so each value is written as a typed
    literal (``'3600.0'::double precision``) from the template the query
    binds. The lock key is the folded table name, as the query's bind is.

    Args:
        table: The table, as configured or already checked.
        primary_key: The column the rows are deleted by.
        updated_at: The clock column a row's age is read from.
        seconds: The age in seconds a row must have to be deleted.
        batch_size: The most rows the script deletes.

    Returns:
        The script: one statement that deletes at most one batch.

    Raises:
        ValueError: if ``seconds`` or ``batch_size`` is a value no cleanup
            could use, see ``check_cleanup_seconds`` and
            ``check_cleanup_batch_size``.
    """
    identifier = as_identifier(table, what="table name")
    # The numbers are checked again here: a script is run by something other
    # than this process, so nothing it holds can be left to the caller.
    return Script(
        _cleanup_sql(
            identifier.configured,
            primary_key,
            updated_at,
            namespace=_sql_literal(CLEANUP_LOCK_NAMESPACE),
            key=_sql_literal(identifier.name),
            seconds=_sql_literal(repr(check_cleanup_seconds(seconds))),
            batch_size=_sql_literal(str(check_cleanup_batch_size(batch_size))),
        ),
    )


class CleanupQuery(QueryBase):
    """
    Query deleting a batch of the rows whose clock is older than a limit.

    ``$1`` and ``$2`` are the two keys of an advisory try-lock (the namespace
    and the table name), ``$3`` the age in seconds and ``$4`` the batch size.
    Only one session at a time takes the lock; the others delete nothing and
    see ``taken`` false. The lock is held to the end of the statement's
    transaction, and a row another transaction has locked is skipped.
    """

    def make_query(self, primary_key: Column, updated_at: Column) -> str:
        """
        Return the query as a string.

        Returns:
            One row: ``taken`` (whether this session got the lock) and
            ``deleted`` (how many rows it deleted, oldest first).
        """
        return _cleanup_sql(
            self.table_name,
            primary_key,
            updated_at,
            namespace="$1",
            key="$2",
            seconds="$3",
            batch_size="$4",
        )

    def statement(self, primary_key: Column, updated_at: Column) -> Statement:
        """Return the query typed: text, text, seconds, batch size."""
        return Statement(
            self.make_query(primary_key, updated_at),
            (ParamType.TEXT, ParamType.TEXT, ParamType.FLOAT8, ParamType.INT8),
            (("taken", ParamType.BOOL), ("deleted", ParamType.INT8)),
        )


class CleanupCountQuery(QueryBase):
    """
    Query counting the rows ``CleanupQuery`` would delete for an age.

    ``$1`` is the age in seconds. It reads the age condition from the same
    template as the cleanup, so the count and the delete cannot disagree on
    which rows are old. It takes no lock and deletes nothing.
    """

    def make_query(self, updated_at: Column) -> str:
        """
        Return the query as a string.

        Returns:
            One row: ``due``, how many rows are older than the age.
        """
        age = _AGE_CONDITION.format(clock=updated_at.name, seconds="$1")
        return f"SELECT count(*) AS due FROM {self.table_name} WHERE {age}"  # noqa: S608

    def statement(self, updated_at: Column) -> Statement:
        """Return the query typed: the age in seconds, the count."""
        return Statement(
            self.make_query(updated_at),
            (ParamType.FLOAT8,),
            (("due", ParamType.INT8),),
        )


class DeleteByDateQuery(QueryBase):
    """
    Query deleting the rows whose ``column`` is ``$1`` or later.

    Rows later than ``$2`` are kept, unless ``$2`` is NULL: then there is no
    upper bound.
    """

    def make_query(self, column: Column) -> str:
        """
        Return the query as a string.

        Returns:
            The query, with both bounds inclusive. ``$2`` is tested for NULL
            on its own: ``BETWEEN $1 AND NULL`` is never true and would delete
            nothing. Its cast gives the server its type when it is NULL.
        """
        return (
            f"DELETE FROM {self.table_name} "  # noqa: S608
            f"WHERE {column.name} >= $1 "
            f"AND ($2::{column.type} IS NULL OR {column.name} <= $2)"
        )

    def statement(self, column: Column) -> Statement:
        """Return the query typed: both bounds have the type of ``column``."""
        return Statement(
            self.make_query(column),
            (column.bind_type, column.bind_type),
        )


class SelectQuery(QueryBase):
    """Query to select a row from a table."""

    def make_query(
        self,
        columns: Sequence[Column],
        where_columns: Optional[Sequence[Column]] = None,
        not_null: Sequence[Column] = (),
    ) -> str:
        """
        Return the query as a string.

        Args:
            columns: The columns to select.
            where_columns: The columns compared with ``$1``, ``$2``, ...
            not_null: Columns that must not be ``NULL``: a row where one is
                is left out, as if it were absent.
        """
        conditions = [
            *(
                f"{column.name} = ${i}"
                for i, column in enumerate(where_columns or (), start=1)
            ),
            *(f"{column.name} IS NOT NULL" for column in not_null),
        ]
        return (
            f"SELECT {', '.join(column.name for column in columns)} "  # noqa: S608
            f"FROM {self.table_name} "
            + (
                f"WHERE {' AND '.join(conditions)}"
                if where_columns is not None or not_null
                else ""
            )
        )

    def statement(
        self,
        columns: Sequence[Column],
        where_columns: Optional[Sequence[Column]] = None,
        not_null: Sequence[Column] = (),
    ) -> Statement:
        """Return the query typed: one parameter per ``where_columns`` item."""
        return Statement(
            self.make_query(columns, where_columns, not_null),
            tuple(column.bind_type for column in where_columns or ()),
            _returning(columns),
        )


class ExistsQuery(QueryBase):
    """Query telling whether a row with the key ``$1`` exists."""

    def make_query(self, key: Column, not_null: Sequence[Column] = ()) -> str:
        """
        Return the query as a string.

        The text does not type the key, so a third-party driver whose key
        column no ``ParamType`` covers keeps working.

        Args:
            key: The key column, compared with ``$1``.
            not_null: Columns that must not be ``NULL`` for the row to count.
        """
        return (
            f"SELECT 1 FROM {self.table_name} WHERE {key.name} = $1"  # noqa: S608
            + "".join(f" AND {column.name} IS NOT NULL" for column in not_null)
        )

    def statement(self, key: Column, not_null: Sequence[Column] = ()) -> Statement:
        """Return the query typed; the one column it returns is the constant ``1``."""
        return Statement(
            self.make_query(key, not_null),
            (key.bind_type,),
            (("?column?", ParamType.INT4),),
        )


_NOTIFY: Final = Statement(
    "SELECT FROM pg_notify($1, $2)",
    (ParamType.TEXT, ParamType.TEXT),
)


def notify_statement() -> Statement:
    """
    Return the statement that sends a notification: channel ``$1``, payload ``$2``.

    ``pg_notify`` returns ``void``. The statement selects it as a table
    function, which has no column, so no driver has to decode a ``void`` value
    (psqlpy cannot).
    """
    return _NOTIFY


def listen_script(channel: Identifier) -> Script:
    """Return the ``LISTEN`` of ``channel``, by the name PostgreSQL folds it to."""
    return Script(f"LISTEN {channel.name}")
