"""
The at-least-once statements of ADR 0009 on a real PostgreSQL, once per driver.

Nothing in the broker runs them yet: each test sends them through the
broker's own port link, with the values a later release will bind, and reads
the rows back on a connection of its own.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Sequence

import pytest

from taskiq_postgresql.broker import PostgresqlBroker
from taskiq_postgresql.core.port.protocol import Row
from taskiq_postgresql.core.sql.catalog import (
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
)
from taskiq_postgresql.core.sql.statement import Statement
from taskiq_postgresql.core.stores.port_calls import fetch_rows
from tests.helpers import (
    close_component,
    fetch_on_server,
    insert_message,
    new_database,
)

pytestmark = pytest.mark.anyio

LEASE = 60.0
MAX_ATTEMPTS = 3
# The most a busy machine may take between a statement and the read after it.
SLACK = 3.0


@pytest.fixture
def scratch_dsn(postgresql_dsn: str) -> Iterator[str]:
    """A database of its own, for a table whose name is fixed."""
    yield from new_database(postgresql_dsn)


def lease_columns(broker: PostgresqlBroker) -> LeaseColumns:
    """The broker's columns, as the lease statements take them."""
    columns = broker.columns
    return LeaseColumns(
        primary_key=columns.primary_key,
        task_name=columns.task_name,
        claim=ClaimColumns(channel=columns.channel, not_before=columns.not_before),
        attempts=columns.attempts,
        lease_token=columns.lease_token,
        dead_at=columns.dead_at,
    )


def leased(broker: PostgresqlBroker) -> list[Column]:
    """The columns a claim returns: what a worker needs to run and ack."""
    columns = broker.columns
    return [columns.primary_key, columns.message, columns.attempts, columns.lease_token]


async def run(
    broker: PostgresqlBroker,
    statement: Statement,
    *values: object,
) -> list[Row]:
    """Run ``statement`` through the broker's port link."""
    return await fetch_rows(broker._store.link, statement, values)


def claim(broker: PostgresqlBroker, *, batch: int = 10) -> Statement:
    return LeaseClaimQuery(broker.table_name).statement(
        lease_columns(broker),
        leased(broker),
        max_attempts=MAX_ATTEMPTS,
        batch=batch,
    )


async def put(broker: PostgresqlBroker, task_name: str = "task") -> int:
    """Insert a due row of the broker's channel and return its id."""
    return await insert_message(
        broker,
        task_name=task_name,
        payload=b"body",
        channel=broker.channel_name,
    )


async def state(dsn: str, table: str, row_id: int) -> tuple[object, ...]:
    """Attempts, lease token, dead or not, channel and lease left in seconds."""
    rows = await fetch_on_server(
        dsn,
        f"SELECT attempts, lease_token::text, dead_at IS NOT NULL, channel,"  # noqa: S608
        f" not_before = 'infinity',"
        # An infinite not_before has no number of seconds left.
        f" CASE WHEN not_before = 'infinity' THEN NULL"
        f" ELSE extract(epoch FROM not_before - NOW())::double precision END"
        f" FROM {table} WHERE id = $1",
        row_id,
    )
    return tuple(rows[0].values()) if rows else ()


def seconds_left(expected: float) -> object:
    """
    Equal to what ``state`` reads for a lease of ``expected`` seconds.

    The read comes after the statement, so only time passed in between can
    shorten the lease: the value is at most ``expected`` and at least
    ``expected - SLACK``. With a slack under 5 s, the 0, 5, 60 and 600 second
    leases stay apart.
    """
    return pytest.approx(expected - SLACK / 2, abs=SLACK / 2)


def tokens(rows: Sequence[Row]) -> list[str]:
    return [str(row["lease_token"]) for row in rows]


async def test_a_claim_leases_up_to_its_batch_and_skips_leased_rows(
    broker: PostgresqlBroker,
    postgresql_dsn: str,
) -> None:
    ids = [await put(broker) for _ in range(3)]

    first = await run(broker, claim(broker, batch=2), broker.channel_name, LEASE)
    second = await run(broker, claim(broker, batch=2), broker.channel_name, LEASE)
    third = await run(broker, claim(broker, batch=2), broker.channel_name, LEASE)

    assert sorted(row["id"] for row in first) == ids[:2]
    assert [row["id"] for row in second] == ids[2:]
    assert third == []
    assert {row["attempts"] for row in [*first, *second]} == {1}
    assert {row["message"] for row in first} == {b"body"}
    assert len(set(tokens([*first, *second]))) == 3  # noqa: PLR2004
    for row in [*first, *second]:
        assert await state(postgresql_dsn, broker.table_name, row["id"]) == (
            1,
            str(row["lease_token"]),
            False,
            broker.channel_name,
            False,
            seconds_left(LEASE),
        )


async def test_an_ack_deletes_only_with_the_lease_that_holds_the_row(
    broker: PostgresqlBroker,
    postgresql_dsn: str,
) -> None:
    await put(broker)
    (row,) = await run(broker, claim(broker), broker.channel_name, LEASE)
    ack = LeaseAckQuery(broker.table_name).statement(lease_columns(broker))

    wrong = await run(broker, ack, row["id"], uuid.uuid4())
    kept = await state(postgresql_dsn, broker.table_name, row["id"])
    right = await run(broker, ack, row["id"], row["lease_token"])

    assert wrong == []
    assert kept[:2] == (1, str(row["lease_token"]))
    assert right == [{"id": row["id"]}]
    assert await state(postgresql_dsn, broker.table_name, row["id"]) == ()


async def test_a_heartbeat_extends_only_the_leases_still_held(
    broker: PostgresqlBroker,
    postgresql_dsn: str,
) -> None:
    for _ in range(2):
        await put(broker)
    held = await run(broker, claim(broker), broker.channel_name, 5.0)
    first, second = sorted(held, key=lambda row: row["id"])
    heartbeat = LeaseHeartbeatQuery(broker.table_name).statement(lease_columns(broker))

    extended = await run(
        broker,
        heartbeat,
        [first["id"], second["id"]],
        [first["lease_token"], uuid.uuid4()],
        600.0,
    )

    assert extended == [{"id": first["id"]}]
    first_left = (await state(postgresql_dsn, broker.table_name, first["id"]))[5]
    second_left = (await state(postgresql_dsn, broker.table_name, second["id"]))[5]
    assert first_left == seconds_left(600.0)
    assert second_left == seconds_left(5.0)


async def test_a_release_gives_the_attempt_back_and_makes_the_row_due(
    broker: PostgresqlBroker,
    postgresql_dsn: str,
) -> None:
    await put(broker)
    (row,) = await run(broker, claim(broker), broker.channel_name, LEASE)
    release = LeaseReleaseQuery(broker.table_name).statement(lease_columns(broker))

    released = await run(broker, release, [row["id"]], [row["lease_token"]])
    after = await state(postgresql_dsn, broker.table_name, row["id"])
    (again,) = await run(broker, claim(broker), broker.channel_name, LEASE)

    assert released == [{"id": row["id"]}]
    assert after == (0, None, False, broker.channel_name, False, seconds_left(0.0))
    assert (again["id"], again["attempts"]) == (row["id"], 1)
    assert again["lease_token"] != row["lease_token"]


async def test_a_row_at_the_ceiling_becomes_a_dead_letter_and_nothing_matches_it(
    broker: PostgresqlBroker,
    postgresql_dsn: str,
) -> None:
    row_id = await put(broker, "doomed")
    await fetch_on_server(
        postgresql_dsn,
        f"UPDATE {broker.table_name} SET attempts = $1 WHERE id = $2",  # noqa: S608
        MAX_ATTEMPTS,
        row_id,
    )
    columns = lease_columns(broker)
    dead_letter = DeadLetterQuery(broker.table_name).statement(
        columns,
        max_attempts=MAX_ATTEMPTS,
        batch=10,
    )

    claimed = await run(broker, claim(broker), broker.channel_name, LEASE)
    marked = await run(broker, dead_letter, broker.channel_name)
    marked_again = await run(broker, dead_letter, broker.channel_name)
    by_id = await run(
        broker,
        LeaseClaimByIdQuery(broker.table_name).statement(
            columns,
            leased(broker),
            max_attempts=100,
            adopt_legacy=True,
        ),
        row_id,
        broker.channel_name,
        LEASE,
    )
    release = await run(
        broker,
        LeaseReleaseQuery(broker.table_name).statement(columns),
        [row_id],
        [uuid.uuid4()],
    )

    assert claimed == []
    assert marked == [{"id": row_id, "task_name": "doomed"}]
    assert marked_again == []
    assert by_id == []
    assert release == []
    assert await state(postgresql_dsn, broker.table_name, row_id) == (
        MAX_ATTEMPTS,
        None,
        True,
        broker.channel_name,
        True,
        None,
    )


async def test_a_claim_by_id_adopts_a_legacy_row_only_for_a_registered_task(
    broker: PostgresqlBroker,
    postgresql_dsn: str,
) -> None:
    known = await insert_message(broker, task_name="known", payload=b"k")
    other = await insert_message(broker, task_name="other", payload=b"o")
    columns = lease_columns(broker)
    by_id = LeaseClaimByIdQuery(broker.table_name).statement(
        columns,
        leased(broker),
        max_attempts=MAX_ATTEMPTS,
    )
    adopting = LeaseClaimByIdQuery(broker.table_name).statement(
        columns,
        leased(broker),
        max_attempts=MAX_ATTEMPTS,
        adopt_legacy=True,
    )

    refused = await run(broker, by_id, other, broker.channel_name, ["known"], LEASE)
    taken = await run(broker, by_id, known, broker.channel_name, ["known"], LEASE)
    adopted = await run(broker, adopting, other, broker.channel_name, LEASE)

    assert refused == []
    assert [(row["id"], row["attempts"]) for row in taken] == [(known, 1)]
    assert [(row["id"], row["attempts"]) for row in adopted] == [(other, 1)]
    for row_id in (known, other):
        assert (await state(postgresql_dsn, broker.table_name, row_id))[3] == (
            broker.channel_name
        )


async def test_the_sweep_adopts_legacy_rows_of_registered_tasks_only(
    broker: PostgresqlBroker,
    postgresql_dsn: str,
) -> None:
    known = await insert_message(broker, task_name="known", payload=b"k")
    other = await insert_message(broker, task_name="other", payload=b"o")
    columns = lease_columns(broker)

    adopted = await run(
        broker,
        AdoptLegacyQuery(broker.table_name).statement(columns, batch=10),
        broker.channel_name,
        ["known"],
    )
    left = await state(postgresql_dsn, broker.table_name, other)
    every = await run(
        broker,
        AdoptLegacyQuery(broker.table_name).statement(
            columns,
            batch=10,
            adopt_legacy=True,
        ),
        broker.channel_name,
    )

    assert adopted == [{"id": known}]
    assert left[3] is None
    assert every == [{"id": other}]
    assert (await state(postgresql_dsn, broker.table_name, other))[:4] == (
        0,
        None,
        False,
        broker.channel_name,
    )


async def test_the_array_binds_take_lists_or_tuples_of_str_or_uuid(
    broker: PostgresqlBroker,
) -> None:
    for _ in range(3):
        await put(broker)
    held = sorted(
        await run(broker, claim(broker), broker.channel_name, 5.0),
        key=lambda row: row["id"],
    )
    ids = tuple(row["id"] for row in held)
    # Each driver decodes a uuid its own way; the binds take either form.
    as_uuid = [uuid.UUID(str(row["lease_token"])) for row in held]
    columns = lease_columns(broker)
    heartbeat = LeaseHeartbeatQuery(broker.table_name).statement(columns)
    release = LeaseReleaseQuery(broker.table_name).statement(columns)
    adopt = AdoptLegacyQuery(broker.table_name).statement(columns, batch=10)

    # A tuple, a str and a UUID side by side, and a NULL that matches nothing.
    mixed = await run(
        broker,
        heartbeat,
        ids,
        (str(as_uuid[0]), as_uuid[1], None),
        600.0,
    )
    as_list = await run(
        broker,
        heartbeat,
        list(ids[:2]),
        [as_uuid[0], str(as_uuid[1])],
        600.0,
    )
    empty = await run(broker, release, [], [])
    empty_tuples = await run(broker, release, (), ())
    known = await insert_message(broker, task_name="known", payload=b"k")
    adopted_none = await run(broker, adopt, broker.channel_name, [])
    adopted = await run(broker, adopt, broker.channel_name, ("known",))

    assert sorted(row["id"] for row in mixed) == list(ids[:2])
    assert sorted(row["id"] for row in as_list) == list(ids[:2])
    assert empty == empty_tuples == []
    assert adopted_none == []
    assert adopted == [{"id": known}]


async def test_a_table_named_like_the_unnest_alias_takes_heartbeats_and_releases(
    driver: str,
    scratch_dsn: str,
) -> None:
    # PostgreSQL folds the name to taskiq_held, the alias the statements use
    # for every other table.
    with pytest.warns(DeprecationWarning, match="upper case"):
        broker = PostgresqlBroker(
            dsn=scratch_dsn,
            table_name="Taskiq_Held",
            channel_name="held_channel",
            driver=driver,
            run_migrations=True,
        )
    try:
        await broker.startup()
        await put(broker)
        (row,) = await run(broker, claim(broker), broker.channel_name, LEASE)
        columns = lease_columns(broker)

        extended = await run(
            broker,
            LeaseHeartbeatQuery(broker.table_name).statement(columns),
            [row["id"]],
            [row["lease_token"]],
            600.0,
        )
        released = await run(
            broker,
            LeaseReleaseQuery(broker.table_name).statement(columns),
            [row["id"]],
            [row["lease_token"]],
        )
    finally:
        await close_component(broker)

    assert extended == released == [{"id": row["id"]}]
