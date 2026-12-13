"""
A claim the worker gives up before its ``COMMIT`` leaves the row in the table.

The claim's ``DELETE`` runs in a transaction that commits only once the worker
has read the row. Here another session holds a lock that makes the ``DELETE``
wait, so the claim gets no answer within ``query_timeout`` and the worker
aborts its connection. Once the lock goes, the server runs the ``DELETE`` for
a client that is gone: in a transaction, nothing commits it and the server
rolls it back; as an autocommitted statement, it would commit and take a row
nobody receives. A later claim then gets the message.

Only a driver that declares ``capabilities.abort`` has that deadline; the test
skips on the capability, never on the driver's name.
"""

import asyncio
import logging
from typing import Optional

import asyncpg
import pytest
from taskiq import AckableMessage

from taskiq_postgresql import PostgresqlBroker
from tests.helpers import can_abort, fetch_on_server
from tests.test_listen_recovery import (
    LOGGER,
    close,
    message_for,
    messages,
    recovering_broker,
    with_one_pooled_connection,
)

pytestmark = pytest.mark.anyio

QUERY_TIMEOUT = 2.0
# How long the given-up session may take to end once the lock is gone: the
# server runs its DELETE, then finds its client gone and ends it.
SESSION_ENDS_WITHIN = 15.0
SESSION_POLL = 0.1


@pytest.mark.parametrize("by_id", [False, True], ids=["due", "by-id"])
async def test_when_a_claim_is_given_up_before_its_commit__then_the_row_stays_for_the_next_claim(  # noqa: E501
    postgresql_dsn: str,
    postgres_table: str,
    driver: str,
    by_id: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    if not can_abort(driver):
        pytest.skip(
            "this driver cannot abort one connection (capabilities.abort), so its "
            "claim has no deadline to give up at, see the README",
        )
    caplog.set_level(logging.INFO, logger=LOGGER)
    message = message_for(b"kept-after-a-lost-claim")
    worker = recovering_broker(
        postgresql_dsn,
        postgres_table,
        driver,
        query_timeout=QUERY_TIMEOUT,
    )
    # One connection, so the claim below reuses the statement the first one
    # prepared.
    with_one_pooled_connection(worker, driver)
    await worker.startup()
    try:
        # Prepared now, with nothing to claim: a statement parsed under the
        # lock would wait before its DELETE was even sent, and prove nothing.
        assert await claim(worker, by_id=by_id, message_id=0) is None
        await worker.kick(message)
        (row,) = await fetch_on_server(
            postgresql_dsn,
            f"SELECT {worker.columns.primary_key.name} AS id FROM {postgres_table}",  # noqa: S608
        )
        message_id = row["id"]

        blocker = await asyncpg.connect(postgresql_dsn)
        try:
            # SHARE conflicts with the ROW EXCLUSIVE lock a DELETE takes.
            holding = blocker.transaction()
            await holding.start()
            await blocker.execute(f"LOCK TABLE {postgres_table} IN SHARE MODE")
            try:
                claimed = await claim(worker, by_id=by_id, message_id=message_id)
                # The DELETE reached the server and still waits there, for a
                # client that gave it up: else the test would prove nothing.
                given_up = await waiting_on(postgresql_dsn, postgres_table)
            finally:
                # The server now runs the given-up DELETE.
                await holding.commit()
        finally:
            await blocker.close()

        assert claimed is None
        assert len(messages(caplog, logging.ERROR, "got no answer")) == 1
        assert len(given_up) == 1, f"backends waiting on the table: {given_up}"
        # Gone, so its DELETE was committed or rolled back for good.
        assert await session_ended(postgresql_dsn, given_up[0]), (
            f"the given-up session {given_up[0]} did not end within "
            f"{SESSION_ENDS_WITHIN} s"
        )

        again = await claim(worker, by_id=by_id, message_id=message_id)
        assert again is not None, (
            "the given-up claim committed its DELETE: the message is lost"
        )
        assert again.data == message.message
    finally:
        await close(worker, postgresql_dsn)


async def claim(
    worker: PostgresqlBroker,
    *,
    by_id: bool,
    message_id: int,
) -> Optional[AckableMessage]:
    """Run the claim under test once."""
    if by_id:
        return await worker._claim_notified(message_id)
    return await worker._claim_due()


async def waiting_on(dsn: str, table: str) -> list[int]:
    """The pids of the backends waiting for a lock on ``table``."""
    rows = await fetch_on_server(
        dsn,
        "SELECT pid FROM pg_locks WHERE relation = to_regclass($1) AND NOT granted",
        table,
    )
    return [row["pid"] for row in rows]


async def session_ended(dsn: str, pid: int) -> bool:
    """Wait until backend ``pid`` is gone; ``False`` if it outlasts the wait."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + SESSION_ENDS_WITHIN
    while loop.time() < deadline:
        if not await fetch_on_server(
            dsn,
            "SELECT 1 FROM pg_stat_activity WHERE pid = $1",
            pid,
        ):
            return True
        await asyncio.sleep(SESSION_POLL)
    return False
