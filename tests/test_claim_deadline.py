"""
The claim of the broker keeps the deadline its driver's capability promises.

A driver that declares ``capabilities.abort`` can give one connection up, so
a claim that gets no answer ends within ``query_timeout`` plus the wait the
abort is given (``ABORT_WAIT``), and the row it asked for can be claimed
again. The test goes in through the component's claim, not the adapter: the
adapter's own deadline is checked in ``test_port_conformance.py``, and the
claim is where a driver can lose it.
"""

import asyncio
import importlib
import logging

import pytest

from taskiq_postgresql.core.port.deadlines import ABORT_WAIT
from tests.silent_proxy import SilentProxy
from tests.test_listen_recovery import (
    LOGGER,
    close,
    message_for,
    messages,
    recovering_broker,
    with_one_pooled_connection,
)

pytestmark = pytest.mark.anyio

# Long enough that a wait of twice this is far over the ceiling below.
QUERY_TIMEOUT = 6.0
# What a healthy machine adds to the deadline: scheduling and the abort itself.
GRACE = 1.5
CEILING = QUERY_TIMEOUT + ABORT_WAIT + GRACE
# The deadline starts when the query is sent, a hair after the clock starts.
STARTED_LATE = 0.1


def can_abort(driver: str) -> bool:
    """
    Whether ``driver`` declares that it can give one connection up.

    Read from the capability the adapter declares, never from the name.
    """
    module = importlib.import_module(f"taskiq_postgresql.drivers._{driver}_port")
    adapter = getattr(module, f"{driver.capitalize()}PortDriver")
    return bool(adapter.capabilities.abort)


async def test_when_a_claim_gets_no_answer__then_it_is_given_up_within_the_deadline_and_the_row_is_claimable_again(  # noqa: E501
    postgresql_dsn: str,
    postgres_table: str,
    driver: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    if not can_abort(driver):
        pytest.skip(
            "this driver cannot abort one connection (capabilities.abort), so its "
            "claim has no deadline, see the README",
        )
    caplog.set_level(logging.INFO, logger=LOGGER)
    loop = asyncio.get_running_loop()
    message = message_for(b"claimed-after-silence")
    producer = recovering_broker(postgresql_dsn, postgres_table, driver)
    async with SilentProxy(postgresql_dsn) as proxy:
        worker = recovering_broker(
            proxy.dsn,
            postgres_table,
            driver,
            query_timeout=QUERY_TIMEOUT,
        )
        with_one_pooled_connection(worker, driver)
        await worker.startup()
        try:
            await producer.startup()
            await producer.kick(message)
            # A positive signal that a query connection exists and went silent.
            assert proxy.silence(listen=False) >= 1

            started = loop.time()
            claimed = await worker._claim_due()
            elapsed = loop.time() - started

            # Without the log record, a fast failure of another kind would pass.
            assert claimed is None
            assert len(messages(caplog, logging.ERROR, "got no answer")) == 1
            assert elapsed >= QUERY_TIMEOUT - STARTED_LATE, (
                f"the claim ended after {elapsed:.2f} s, before its deadline of "
                f"{QUERY_TIMEOUT} s"
            )
            assert elapsed < CEILING, (
                f"the claim took {elapsed:.2f} s to be given up, over its ceiling "
                f"of {CEILING} s (query_timeout {QUERY_TIMEOUT} s, abort wait "
                f"{ABORT_WAIT} s, grace {GRACE} s)"
            )

            # The silent link carried the DELETE nowhere, so the row is still
            # there; the given-up connection was closed, so the pool lends a
            # new one.
            second = await asyncio.wait_for(
                worker._claim_due(),
                timeout=QUERY_TIMEOUT + 3.0,
            )
            assert second is not None
            assert second.data == message.message
            assert len(messages(caplog, logging.ERROR, "got no answer")) == 1
        finally:
            try:
                await producer.shutdown()
            finally:
                await close(worker, postgresql_dsn)
