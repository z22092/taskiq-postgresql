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
# How long a later claim may take to get the row back: the server rolls the
# given-up transaction back once it finds its client gone.
RECLAIM_WITHIN = 15.0
RECLAIM_PAUSE = 0.2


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
    blocker = await asyncpg.connect(postgresql_dsn)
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

        # SHARE conflicts with the ROW EXCLUSIVE lock a DELETE takes first.
        holding = blocker.transaction()
        await holding.start()
        await blocker.execute(f"LOCK TABLE {postgres_table} IN SHARE MODE")
        try:
            claimed = await claim(worker, by_id=by_id, message_id=message_id)
        finally:
            # The server now runs the given-up DELETE for a client that is gone.
            await holding.commit()

        assert claimed is None
        assert len(messages(caplog, logging.ERROR, "got no answer")) == 1

        again = await reclaimed(worker, by_id=by_id, message_id=message_id)
        assert again is not None, (
            "the given-up claim committed its DELETE: the message is lost"
        )
        assert again.data == message.message
    finally:
        await blocker.close()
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


async def reclaimed(
    worker: PostgresqlBroker,
    *,
    by_id: bool,
    message_id: int,
) -> Optional[AckableMessage]:
    """Claim until the row comes back, or ``RECLAIM_WITHIN`` seconds pass."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + RECLAIM_WITHIN
    while loop.time() < deadline:
        # The due claim skips the row while the aborted session still locks it.
        found = await claim(worker, by_id=by_id, message_id=message_id)
        if found is not None:
            return found
        await asyncio.sleep(RECLAIM_PAUSE)
    return None
