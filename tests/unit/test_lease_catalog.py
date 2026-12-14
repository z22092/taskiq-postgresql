"""
The at-least-once statements of ADR 0009, without a database.

Each builder's text, parameter types and result columns, the checks of the
two integers written into the text (the attempt ceiling and the batch), and
that no other number reaches the text.
"""

from __future__ import annotations

import re

import pytest

from taskiq_postgresql.core.sql.catalog import (
    MAX_ATTEMPTS_LITERAL,
    MAX_CLAIM_BATCH,
    AdoptLegacyQuery,
    ClaimColumns,
    Column,
    DeadLetterQuery,
    LeaseAckQuery,
    LeaseClaimByIdQuery,
    LeaseClaimQuery,
    LeaseColumns,
    LeaseHeartbeatQuery,
    LeaseReleaseQuery,
    NotBeforeColumn,
    PrimaryKeyColumn,
    check_claim_batch,
    check_max_attempts,
)
from taskiq_postgresql.core.sql.statement import ParamType, Statement

PK = PrimaryKeyColumn("id", "SERIAL")
TASK_NAME = Column("task_name", "VARCHAR")
COLUMNS = LeaseColumns(
    primary_key=PK,
    task_name=TASK_NAME,
    claim=ClaimColumns(Column("channel", "VARCHAR", nullable=True), NotBeforeColumn()),
    attempts=Column("attempts", "INT", default="0"),
    lease_token=Column("lease_token", "UUID", nullable=True),
    dead_at=Column("dead_at", "TIMESTAMPTZ", nullable=True),
)
RETURNING = [
    PK,
    Column("message", "BYTEA"),
    Column("labels", "JSONB"),
    COLUMNS.attempts,
    COLUMNS.lease_token,
]
RETURNED = (
    ("id", ParamType.INT4),
    ("message", ParamType.BYTEA),
    ("labels", ParamType.JSONB),
    ("attempts", ParamType.INT4),
    ("lease_token", ParamType.UUID),
)
T = "taskiq_messages"


class LyingInt(int):
    """An int whose own text and comparisons say something else."""

    def __repr__(self) -> str:
        return "1; DROP TABLE taskiq_messages"

    __str__ = __repr__

    def __lt__(self, other: object) -> bool:
        return False

    def __gt__(self, other: object) -> bool:
        return False


def test_the_batch_claim_leases_the_due_rows_under_the_ceiling() -> None:
    statement = LeaseClaimQuery(T).statement(
        COLUMNS,
        RETURNING,
        max_attempts=5,
        batch=10,
    )

    assert statement == Statement(
        "UPDATE taskiq_messages SET "
        "not_before = NOW() + make_interval(secs => $2::double precision), "
        "lease_token = gen_random_uuid(), attempts = attempts + 1 "
        "WHERE id IN (SELECT id FROM taskiq_messages "
        "WHERE channel = $1 AND not_before <= NOW() "
        "AND attempts < 5 AND dead_at IS NULL "
        "ORDER BY not_before, id LIMIT 10 FOR UPDATE SKIP LOCKED) "
        "RETURNING id, message, labels, attempts, lease_token",
        (ParamType.TEXT, ParamType.FLOAT8),
        RETURNED,
    )


def test_the_claim_by_id_adopts_a_legacy_row_of_a_registered_task() -> None:
    statement = LeaseClaimByIdQuery(T).statement(COLUMNS, RETURNING, max_attempts=5)

    assert statement == Statement(
        "UPDATE taskiq_messages SET "
        "not_before = NOW() + make_interval(secs => $4::double precision), "
        "lease_token = gen_random_uuid(), attempts = attempts + 1, channel = $2 "
        "WHERE id = $1 "
        "AND (channel = $2 OR (channel IS NULL AND task_name = ANY($3))) "
        "AND not_before <= NOW() AND attempts < 5 AND dead_at IS NULL "
        "RETURNING id, message, labels, attempts, lease_token",
        (ParamType.INT4, ParamType.TEXT, ParamType.TEXT_ARRAY, ParamType.FLOAT8),
        RETURNED,
    )


def test_the_claim_by_id_that_adopts_every_legacy_row_has_no_task_filter() -> None:
    statement = LeaseClaimByIdQuery(T).statement(
        COLUMNS,
        RETURNING,
        max_attempts=5,
        adopt_legacy=True,
    )

    # The lease moves to $3: placeholders run from $1 with no gap.
    assert statement == Statement(
        "UPDATE taskiq_messages SET "
        "not_before = NOW() + make_interval(secs => $3::double precision), "
        "lease_token = gen_random_uuid(), attempts = attempts + 1, channel = $2 "
        "WHERE id = $1 AND (channel = $2 OR channel IS NULL) "
        "AND not_before <= NOW() AND attempts < 5 AND dead_at IS NULL "
        "RETURNING id, message, labels, attempts, lease_token",
        (ParamType.INT4, ParamType.TEXT, ParamType.FLOAT8),
        RETURNED,
    )


def test_the_ack_deletes_only_the_row_its_lease_still_holds() -> None:
    assert LeaseAckQuery(T).statement(COLUMNS) == Statement(
        "DELETE FROM taskiq_messages "
        "WHERE id = $1 AND lease_token = $2 AND dead_at IS NULL RETURNING id",
        (ParamType.INT4, ParamType.UUID),
        (("id", ParamType.INT4),),
    )


def test_the_heartbeat_extends_every_held_lease_in_one_statement() -> None:
    assert LeaseHeartbeatQuery(T).statement(COLUMNS) == Statement(
        "UPDATE taskiq_messages SET "
        "not_before = NOW() + make_interval(secs => $3::double precision) "
        "FROM unnest($1::integer[], $2::uuid[]) AS taskiq_held(held_id, held_token) "
        "WHERE taskiq_messages.id = taskiq_held.held_id "
        "AND taskiq_messages.lease_token = taskiq_held.held_token "
        "AND taskiq_messages.dead_at IS NULL "
        "RETURNING taskiq_messages.id",
        (ParamType.INT4_ARRAY, ParamType.UUID_ARRAY, ParamType.FLOAT8),
        (("id", ParamType.INT4),),
    )


def test_the_release_gives_the_attempt_back_and_makes_the_rows_due() -> None:
    assert LeaseReleaseQuery(T).statement(COLUMNS) == Statement(
        "UPDATE taskiq_messages SET "
        "not_before = NOW(), lease_token = NULL, attempts = attempts - 1 "
        "FROM unnest($1::integer[], $2::uuid[]) AS taskiq_held(held_id, held_token) "
        "WHERE taskiq_messages.id = taskiq_held.held_id "
        "AND taskiq_messages.lease_token = taskiq_held.held_token "
        "AND taskiq_messages.dead_at IS NULL "
        "RETURNING taskiq_messages.id",
        (ParamType.INT4_ARRAY, ParamType.UUID_ARRAY),
        (("id", ParamType.INT4),),
    )


def test_the_dead_letter_marks_the_due_rows_at_the_ceiling() -> None:
    statement = DeadLetterQuery(T).statement(COLUMNS, max_attempts=5, batch=10)

    assert statement == Statement(
        "UPDATE taskiq_messages SET "
        "dead_at = NOW(), not_before = 'infinity', lease_token = NULL "
        "WHERE id IN (SELECT id FROM taskiq_messages "
        "WHERE channel = $1 AND attempts >= 5 "
        "AND not_before <= NOW() AND dead_at IS NULL "
        "ORDER BY not_before, id LIMIT 10 FOR UPDATE SKIP LOCKED) "
        "RETURNING id, task_name",
        (ParamType.TEXT,),
        (("id", ParamType.INT4), ("task_name", ParamType.TEXT)),
    )


def test_the_sweep_adopts_legacy_rows_of_registered_tasks() -> None:
    assert AdoptLegacyQuery(T).statement(COLUMNS, batch=10) == Statement(
        "UPDATE taskiq_messages SET channel = $1 "
        "WHERE id IN (SELECT id FROM taskiq_messages "
        "WHERE channel IS NULL AND task_name = ANY($2) AND dead_at IS NULL "
        "ORDER BY not_before, id LIMIT 10 FOR UPDATE SKIP LOCKED) "
        "RETURNING id",
        (ParamType.TEXT, ParamType.TEXT_ARRAY),
        (("id", ParamType.INT4),),
    )


def test_the_sweep_that_adopts_every_legacy_row_has_no_task_filter() -> None:
    statement = AdoptLegacyQuery(T).statement(COLUMNS, batch=10, adopt_legacy=True)

    assert statement == Statement(
        "UPDATE taskiq_messages SET channel = $1 "
        "WHERE id IN (SELECT id FROM taskiq_messages "
        "WHERE channel IS NULL AND dead_at IS NULL "
        "ORDER BY not_before, id LIMIT 10 FOR UPDATE SKIP LOCKED) "
        "RETURNING id",
        (ParamType.TEXT,),
        (("id", ParamType.INT4),),
    )


def test_make_query_is_the_text_of_the_statement() -> None:
    query = LeaseClaimQuery(T)

    assert (
        query.make_query(COLUMNS, RETURNING, max_attempts=3, batch=7)
        == query.statement(COLUMNS, RETURNING, max_attempts=3, batch=7).text
    )


@pytest.mark.parametrize("query", [LeaseHeartbeatQuery(T), LeaseReleaseQuery(T)])
@pytest.mark.parametrize("key_type", ["UUID", "BIGSERIAL", "TEXT"])
def test_a_batch_by_id_refuses_a_key_with_no_integer_array(
    query: LeaseHeartbeatQuery | LeaseReleaseQuery,
    key_type: str,
) -> None:
    columns = COLUMNS._replace(primary_key=PrimaryKeyColumn("id", key_type))

    with pytest.raises(ValueError, match="primary key"):
        query.statement(columns)


@pytest.mark.parametrize("query", [LeaseHeartbeatQuery, LeaseReleaseQuery])
@pytest.mark.parametrize("table", ["taskiq_held", "Taskiq_Held", "TASKIQ_HELD"])
def test_a_table_named_like_the_unnest_alias_gets_another_alias(
    query: type[LeaseHeartbeatQuery | LeaseReleaseQuery],
    table: str,
) -> None:
    text = query(table).make_query(COLUMNS)

    # PostgreSQL folds the table name, so the alias must differ once folded.
    alias = re.search(r"\) AS (\w+)\(held_id, held_token\)", text)
    assert alias
    assert alias.group(1).lower() != "taskiq_held"
    assert f"WHERE {table}.id = {alias.group(1)}.held_id " in text


def test_any_other_table_keeps_the_usual_alias() -> None:
    text = LeaseHeartbeatQuery("taskiq_held_x").make_query(COLUMNS)

    assert ") AS taskiq_held(held_id, held_token) " in text


# --- the two literals ------------------------------------------------------


@pytest.mark.parametrize(
    ("check", "ceiling"),
    [(check_max_attempts, MAX_ATTEMPTS_LITERAL), (check_claim_batch, MAX_CLAIM_BATCH)],
)
@pytest.mark.parametrize(
    "value",
    [True, False, 0, -1, "5", 5.0, None],
    ids=["true", "false", "zero", "negative", "text", "float", "none"],
)
def test_a_literal_that_is_not_an_int_in_range_is_refused(
    check: object,
    ceiling: int,
    value: object,
) -> None:
    assert callable(check)
    with pytest.raises(ValueError, match="int from 1 to"):
        check(value)
    with pytest.raises(ValueError, match="int from 1 to"):
        check(ceiling + 1)


@pytest.mark.parametrize("check", [check_max_attempts, check_claim_batch])
def test_a_literal_is_returned_as_a_plain_int(check: object) -> None:
    assert callable(check)
    assert check(1) == 1
    assert check(2**31 - 1) == 2**31 - 1
    checked = check(LyingInt(3))
    assert type(checked) is int
    assert checked == 3  # noqa: PLR2004


def test_the_ceilings_are_the_int4_limit() -> None:
    # attempts < max <= 2**31 - 1, so attempts + 1 stays an int4.
    assert MAX_ATTEMPTS_LITERAL == MAX_CLAIM_BATCH == 2**31 - 1


def test_a_lying_int_writes_its_number_not_its_text() -> None:
    text = LeaseClaimQuery(T).make_query(
        COLUMNS,
        RETURNING,
        max_attempts=LyingInt(4),
        batch=LyingInt(9),
    )

    assert "DROP" not in text
    assert "attempts < 4 " in text
    assert " LIMIT 9 " in text


@pytest.mark.parametrize(
    "build",
    [
        lambda: LeaseClaimQuery(T).statement(
            COLUMNS, RETURNING, max_attempts=0, batch=1
        ),
        lambda: LeaseClaimQuery(T).statement(
            COLUMNS, RETURNING, max_attempts=1, batch=True
        ),
        lambda: LeaseClaimByIdQuery(T).statement(COLUMNS, RETURNING, max_attempts=-1),
        lambda: DeadLetterQuery(T).statement(COLUMNS, max_attempts=1, batch=0),
        lambda: AdoptLegacyQuery(T).statement(COLUMNS, batch=2**31),
    ],
    ids=["claim-max", "claim-batch", "by-id-max", "dead-batch", "adopt-batch"],
)
def test_every_builder_checks_its_literals(build: object) -> None:
    assert callable(build)
    with pytest.raises(ValueError, match="int from 1 to"):
        build()


# The digit runs a lease statement may hold, besides the two literals: the
# placeholders and the constant 1 of ``attempts + 1`` and ``attempts - 1``.
_DIGITS = re.compile(r"(?<![A-Za-z_$])\d+")


def _literal_runs(text: str) -> list[str]:
    return [run for run in _DIGITS.findall(text) if run != "1"]


def test_only_the_checked_literals_are_numbers_in_the_text() -> None:
    # Names with no digit, so every digit run in the text is the builder's.
    max_attempts, batch = 271, 828
    texts = [
        LeaseClaimQuery(T).make_query(
            COLUMNS, RETURNING, max_attempts=max_attempts, batch=batch
        ),
        LeaseClaimByIdQuery(T).make_query(
            COLUMNS, RETURNING, max_attempts=max_attempts
        ),
        LeaseClaimByIdQuery(T).make_query(
            COLUMNS, RETURNING, max_attempts=max_attempts, adopt_legacy=True
        ),
        DeadLetterQuery(T).make_query(COLUMNS, max_attempts=max_attempts, batch=batch),
        AdoptLegacyQuery(T).make_query(COLUMNS, batch=batch),
        AdoptLegacyQuery(T).make_query(COLUMNS, batch=batch, adopt_legacy=True),
        LeaseAckQuery(T).make_query(COLUMNS),
        LeaseHeartbeatQuery(T).make_query(COLUMNS),
        LeaseReleaseQuery(T).make_query(COLUMNS),
    ]

    assert [_literal_runs(text) for text in texts] == [
        ["271", "828"],
        ["271"],
        ["271"],
        ["271", "828"],
        ["828"],
        ["828"],
        [],
        [],
        [],
    ]
    for text in texts:
        for literal in re.findall(r"(?<![A-Za-z_$])(?:271|828)", text):
            before = text[: text.index(literal)]
            assert before.endswith(("attempts < ", "attempts >= ", "LIMIT "))
