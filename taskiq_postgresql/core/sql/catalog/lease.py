"""
The at-least-once statements of the broker (ADR 0009).

A claim leases rows instead of deleting them: it counts the attempt, writes a
fresh ``lease_token`` and moves ``not_before`` to the end of the lease. An ack
deletes a row only while its lease still holds; a heartbeat extends leases; a
release gives the attempt back; a dead letter marks the rows that used every
attempt; adoption gives a channel to rows written before there was one.

Two integers are written into the text instead of bound: the attempt ceiling
and the ``LIMIT`` of a batch. A generic plan does not see a bound ``LIMIT``,
and PostgreSQL may switch a prepared statement to a generic plan after five
runs. Each is checked by ``check_max_attempts`` or ``check_claim_batch`` and
written as ``str(int(value))``. No other value is written into the text.

Nothing in the package runs these statements yet.
"""

from typing import Final, NamedTuple, Sequence

from taskiq_postgresql.core.sql.catalog.base import QueryBase
from taskiq_postgresql.core.sql.catalog.columns import ClaimColumns, Column
from taskiq_postgresql.core.sql.statement import ParamType, Statement

# The type limit of ``attempts INT``: with ``attempts < max``, ``attempts + 1``
# never leaves the int4 range.
MAX_ATTEMPTS_LITERAL: Final = 2**31 - 1
# The 32-bit ceiling of the cleanup batch, for the same reason: it keeps one
# statement's work and locks bounded.
MAX_CLAIM_BATCH: Final = 2**31 - 1

# The alias of the (id, lease token) pairs a heartbeat or a release unnests,
# and the one it takes on a table whose folded name is the alias itself.
_HELD: Final = "taskiq_held"
_HELD_OTHER: Final = "taskiq_held_pairs"


class LeaseColumns(NamedTuple):
    """The broker columns the at-least-once statements read and write."""

    primary_key: Column
    task_name: Column
    claim: ClaimColumns
    attempts: Column
    lease_token: Column
    dead_at: Column


def _check_literal(value: int, what: str, ceiling: int) -> int:
    # A bool is an int, and True would read as 1. The range is checked on the
    # converted number: a subclass's ``__int__`` or comparisons may lie.
    number = (
        int(value) if isinstance(value, int) and not isinstance(value, bool) else None
    )
    if number is None or not 1 <= number <= ceiling:
        msg = f"{what} must be an int from 1 to {ceiling}, got {value!r:.50}"
        raise ValueError(msg)
    return number


def check_max_attempts(value: int) -> int:
    """
    Refuse an attempt ceiling the claim cannot write, and return it as an int.

    Args:
        value: The attempts a message gets before it becomes a dead letter.

    Returns:
        ``int(value)``: the text gets this number, never the object's own text.

    Raises:
        ValueError: if ``value`` is not an int from 1 to 2147483647 (a ``bool``
            is not).
    """
    return _check_literal(value, "max_attempts", MAX_ATTEMPTS_LITERAL)


def check_claim_batch(value: int) -> int:
    """
    Refuse a batch size the claim cannot write, and return it as an int.

    Args:
        value: The most rows one statement claims, marks or adopts.

    Returns:
        ``int(value)``, for the reason ``check_max_attempts`` gives.

    Raises:
        ValueError: if ``value`` is not an int from 1 to 2147483647 (a ``bool``
            is not).
    """
    return _check_literal(value, "batch", MAX_CLAIM_BATCH)


def _names(columns: Sequence[Column]) -> str:
    return ", ".join(column.name for column in columns)


def _typed(columns: Sequence[Column]) -> tuple[tuple[str, ParamType], ...]:
    return tuple((column.name, column.result_type) for column in columns)


def _lease_end(position: int) -> str:
    return f"NOW() + make_interval(secs => ${position}::double precision)"


def _key_array(primary_key: Column) -> tuple[str, ParamType]:
    if primary_key.bind_type is not ParamType.INT4:
        msg = (
            f"the primary key {primary_key.name} ({primary_key.type}) has no "
            "array type the lease statements bind; it must be an int4 key"
        )
        raise ValueError(msg)
    return "integer[]", ParamType.INT4_ARRAY


class LeaseClaimQuery(QueryBase):
    """
    Query leasing up to ``batch`` due rows of the channel ``$1``.

    The lease ends ``$2`` seconds from now. A row that used ``max_attempts``
    attempts, or is a dead letter, is left for ``DeadLetterQuery``. Rows
    another claim holds are skipped, not waited for.
    """

    def make_query(
        self,
        columns: LeaseColumns,
        returning: Sequence[Column],
        *,
        max_attempts: int,
        batch: int,
    ) -> str:
        """Return the query as a string."""
        ceiling = check_max_attempts(max_attempts)
        limit = check_claim_batch(batch)
        pk = columns.primary_key.name
        not_before = columns.claim.not_before.name
        attempts = columns.attempts.name
        return (
            f"UPDATE {self.table_name} SET "  # noqa: S608
            f"{not_before} = {_lease_end(2)}, "
            f"{columns.lease_token.name} = gen_random_uuid(), "
            f"{attempts} = {attempts} + 1 "
            f"WHERE {pk} IN (SELECT {pk} FROM {self.table_name} "
            f"WHERE {columns.claim.channel.name} = $1 AND {not_before} <= NOW() "
            f"AND {attempts} < {ceiling} AND {columns.dead_at.name} IS NULL "
            f"ORDER BY {not_before}, {pk} LIMIT {limit} FOR UPDATE SKIP LOCKED) "
            f"RETURNING {_names(returning)}"
        )

    def statement(
        self,
        columns: LeaseColumns,
        returning: Sequence[Column],
        *,
        max_attempts: int,
        batch: int,
    ) -> Statement:
        """Return the query typed: ``$1`` the channel, ``$2`` the lease seconds."""
        return Statement(
            self.make_query(
                columns,
                returning,
                max_attempts=max_attempts,
                batch=batch,
            ),
            (columns.claim.channel.bind_type, ParamType.FLOAT8),
            _typed(returning),
        )


class LeaseClaimByIdQuery(QueryBase):
    """
    Query leasing the row whose id is ``$1``, for the channel ``$2``.

    The row must be due, under the attempt ceiling and not a dead letter. A
    row with no channel (written before there was one) is adopted into ``$2``
    only if its task name is in the list ``$3``; the lease ends ``$4`` seconds
    from now. With ``adopt_legacy`` every row with no channel is adopted, the
    list goes and the lease seconds are ``$3``, so the placeholders keep no
    gap (ADR 0009 numbers the lease ``$4`` in both).
    """

    def make_query(
        self,
        columns: LeaseColumns,
        returning: Sequence[Column],
        *,
        max_attempts: int,
        adopt_legacy: bool = False,
    ) -> str:
        """Return the query as a string."""
        ceiling = check_max_attempts(max_attempts)
        channel = columns.claim.channel.name
        not_before = columns.claim.not_before.name
        attempts = columns.attempts.name
        if adopt_legacy:
            legacy = f"{channel} IS NULL"
            lease = 3
        else:
            legacy = f"({channel} IS NULL AND {columns.task_name.name} = ANY($3))"
            lease = 4
        return (
            f"UPDATE {self.table_name} SET "  # noqa: S608
            f"{not_before} = {_lease_end(lease)}, "
            f"{columns.lease_token.name} = gen_random_uuid(), "
            f"{attempts} = {attempts} + 1, {channel} = $2 "
            f"WHERE {columns.primary_key.name} = $1 "
            f"AND ({channel} = $2 OR {legacy}) "
            f"AND {not_before} <= NOW() AND {attempts} < {ceiling} "
            f"AND {columns.dead_at.name} IS NULL "
            f"RETURNING {_names(returning)}"
        )

    def statement(
        self,
        columns: LeaseColumns,
        returning: Sequence[Column],
        *,
        max_attempts: int,
        adopt_legacy: bool = False,
    ) -> Statement:
        """
        Return the query typed.

        ``$1`` is the id and ``$2`` the channel; then the task names and the
        lease seconds, or only the lease seconds with ``adopt_legacy``.
        """
        names = () if adopt_legacy else (ParamType.TEXT_ARRAY,)
        return Statement(
            self.make_query(
                columns,
                returning,
                max_attempts=max_attempts,
                adopt_legacy=adopt_legacy,
            ),
            (
                columns.primary_key.bind_type,
                columns.claim.channel.bind_type,
                *names,
                ParamType.FLOAT8,
            ),
            _typed(returning),
        )


class LeaseAckQuery(QueryBase):
    """
    Query deleting the row ``$1`` while the lease ``$2`` still holds it.

    It returns the id it deleted: no row means the lease was lost, and the
    port's ``execute`` returns no row count to tell.
    """

    def make_query(self, columns: LeaseColumns) -> str:
        """Return the query as a string."""
        pk = columns.primary_key.name
        return (
            f"DELETE FROM {self.table_name} "  # noqa: S608
            f"WHERE {pk} = $1 AND {columns.lease_token.name} = $2 "
            f"AND {columns.dead_at.name} IS NULL RETURNING {pk}"
        )

    def statement(self, columns: LeaseColumns) -> Statement:
        """Return the query typed: ``$1`` the id, ``$2`` the lease token."""
        return Statement(
            self.make_query(columns),
            (columns.primary_key.bind_type, columns.lease_token.bind_type),
            _typed([columns.primary_key]),
        )


class _HeldLeasesQuery(QueryBase):
    """An update of the rows whose (id, lease token) pairs are ``$1`` and ``$2``."""

    def _held_update(self, columns: LeaseColumns, assignments: str) -> str:
        key_array, _ = _key_array(columns.primary_key)
        table = self.table_name
        # PostgreSQL refuses a FROM alias equal to the updated table's name,
        # which it compares folded; one table cannot have both names.
        held = _HELD_OTHER if self.table.name == _HELD else _HELD
        return (
            f"UPDATE {table} SET {assignments} "  # noqa: S608
            f"FROM unnest($1::{key_array}, $2::uuid[]) "
            f"AS {held}(held_id, held_token) "
            f"WHERE {table}.{columns.primary_key.name} = {held}.held_id "
            f"AND {table}.{columns.lease_token.name} = {held}.held_token "
            f"AND {table}.{columns.dead_at.name} IS NULL "
            f"RETURNING {table}.{columns.primary_key.name}"
        )

    def _held_params(self, columns: LeaseColumns) -> tuple[ParamType, ParamType]:
        _, key_type = _key_array(columns.primary_key)
        return key_type, ParamType.UUID_ARRAY


class LeaseHeartbeatQuery(_HeldLeasesQuery):
    """
    Query extending every lease a worker holds, in one statement.

    ``$1`` and ``$2`` are the ids and the lease tokens, in the same order;
    each lease ends ``$3`` seconds from now. It returns the ids it extended:
    a missing id is a lease lost.
    """

    def make_query(self, columns: LeaseColumns) -> str:
        """Return the query as a string."""
        not_before = columns.claim.not_before.name
        return self._held_update(columns, f"{not_before} = {_lease_end(3)}")

    def statement(self, columns: LeaseColumns) -> Statement:
        """
        Return the query typed.

        Raises:
            ValueError: the primary key is not an int4 key.
        """
        return Statement(
            self.make_query(columns),
            (*self._held_params(columns), ParamType.FLOAT8),
            _typed([columns.primary_key]),
        )


class LeaseReleaseQuery(_HeldLeasesQuery):
    """
    Query giving leased rows back at once, as on a graceful shutdown.

    ``$1`` and ``$2`` are the ids and the lease tokens. Each row becomes due
    now, loses its lease and gets its attempt back.
    """

    def make_query(self, columns: LeaseColumns) -> str:
        """Return the query as a string."""
        attempts = columns.attempts.name
        return self._held_update(
            columns,
            f"{columns.claim.not_before.name} = NOW(), "
            f"{columns.lease_token.name} = NULL, {attempts} = {attempts} - 1",
        )

    def statement(self, columns: LeaseColumns) -> Statement:
        """
        Return the query typed.

        Raises:
            ValueError: the primary key is not an int4 key.
        """
        return Statement(
            self.make_query(columns),
            self._held_params(columns),
            _typed([columns.primary_key]),
        )


class DeadLetterQuery(QueryBase):
    """
    Query marking up to ``batch`` due rows of the channel ``$1`` as dead.

    A row is dead once it used ``max_attempts`` attempts and its last lease
    ran out. It keeps its data; ``not_before`` becomes ``'infinity'`` so no
    claim reads it again. It returns the id and task name of each.
    """

    def make_query(
        self,
        columns: LeaseColumns,
        *,
        max_attempts: int,
        batch: int,
    ) -> str:
        """Return the query as a string."""
        ceiling = check_max_attempts(max_attempts)
        limit = check_claim_batch(batch)
        pk = columns.primary_key.name
        not_before = columns.claim.not_before.name
        dead_at = columns.dead_at.name
        return (
            f"UPDATE {self.table_name} SET "  # noqa: S608
            f"{dead_at} = NOW(), {not_before} = 'infinity', "
            f"{columns.lease_token.name} = NULL "
            f"WHERE {pk} IN (SELECT {pk} FROM {self.table_name} "
            f"WHERE {columns.claim.channel.name} = $1 "
            f"AND {columns.attempts.name} >= {ceiling} "
            f"AND {not_before} <= NOW() AND {dead_at} IS NULL "
            f"ORDER BY {not_before}, {pk} LIMIT {limit} FOR UPDATE SKIP LOCKED) "
            f"RETURNING {pk}, {columns.task_name.name}"
        )

    def statement(
        self,
        columns: LeaseColumns,
        *,
        max_attempts: int,
        batch: int,
    ) -> Statement:
        """Return the query typed: ``$1`` is the channel."""
        return Statement(
            self.make_query(columns, max_attempts=max_attempts, batch=batch),
            (columns.claim.channel.bind_type,),
            _typed([columns.primary_key, columns.task_name]),
        )


class AdoptLegacyQuery(QueryBase):
    """
    Query giving up to ``batch`` rows with no channel the channel ``$1``.

    Only rows whose task name is in the list ``$2`` are adopted, so a broker
    never takes another application's messages; with ``adopt_legacy`` every
    row with no channel is, and ``$2`` goes. It returns the ids it adopted.
    """

    def make_query(
        self,
        columns: LeaseColumns,
        *,
        batch: int,
        adopt_legacy: bool = False,
    ) -> str:
        """Return the query as a string."""
        limit = check_claim_batch(batch)
        pk = columns.primary_key.name
        channel = columns.claim.channel.name
        names = "" if adopt_legacy else f"AND {columns.task_name.name} = ANY($2) "
        return (
            f"UPDATE {self.table_name} SET {channel} = $1 "  # noqa: S608
            f"WHERE {pk} IN (SELECT {pk} FROM {self.table_name} "
            f"WHERE {channel} IS NULL {names}AND {columns.dead_at.name} IS NULL "
            f"ORDER BY {columns.claim.not_before.name}, {pk} "
            f"LIMIT {limit} FOR UPDATE SKIP LOCKED) "
            f"RETURNING {pk}"
        )

    def statement(
        self,
        columns: LeaseColumns,
        *,
        batch: int,
        adopt_legacy: bool = False,
    ) -> Statement:
        """Return the query typed: ``$1`` the channel, then the task names."""
        names = () if adopt_legacy else (ParamType.TEXT_ARRAY,)
        return Statement(
            self.make_query(columns, batch=batch, adopt_legacy=adopt_legacy),
            (columns.claim.channel.bind_type, *names),
            _typed([columns.primary_key]),
        )
