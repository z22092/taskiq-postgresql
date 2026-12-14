"""
The health check of a LISTEN connection, shared by every listen driver.

A NAT or a load balancer can drop a connection's packets without a FIN or RST:
the client still sees an open socket, no termination callback runs, and only a
round trip tells. The probe sends the same LISTEN again, which changes nothing
on the server. It must repeat exactly the statement that registered the
channel, quoting included, since a name spelled differently is another channel
and the probe would start listening on it.
"""

from collections.abc import AsyncIterator, Awaitable
from functools import partial
from typing import Any, Callable, Optional

from taskiq_postgresql.core.port.protocol import Listener
from taskiq_postgresql.core.sql.identifier import excerpt
from taskiq_postgresql.exceptions import DatabaseConnectionError


async def check_listen(
    answer: Awaitable[Any],
    give_up: Callable[[], Awaitable[None]],
) -> None:
    """
    Await the probe's round trip; give the connection up if it fails.

    Args:
        answer: the probe, bounded by the driver's ``query_timeout``.
        give_up: closes the connection, so that nothing waits on it any more.

    Raises:
        DatabaseConnectionError: if the probe failed or got no answer in time.
    """
    try:
        await answer
    except Exception as error:
        await give_up()
        # The driver's text is external (CWE-117): escaped and cut.
        msg = (
            "the LISTEN connection failed its health check: "
            f"{type(error).__name__}: {excerpt(str(error))}"
        )
        raise DatabaseConnectionError(msg) from error


def _no_failure() -> Optional[Exception]:
    return None


async def notifications(
    listener: Listener,
    *,
    interval: float,
    timeout: Optional[float],
    failure: Callable[[], Optional[Exception]] = _no_failure,
) -> AsyncIterator[str]:
    """
    Yield the payloads of ``listener``, probing it whenever it falls idle.

    Args:
        listener: a started listener.
        interval: seconds without a payload before the connection is probed.
        timeout: seconds the probe and the closing of a failed connection get.
        failure: returns the error of the last rebuild of the driver's pool,
            while no pool was built after it; a check that finds one fails.

    Yields:
        Each payload, as the driver received it.

    Raises:
        DatabaseConnectionError: if a probe failed or got no answer in time,
            or the pool was not rebuilt after a query deadline.
    """
    async for payload in listener.receive(idle=interval):
        if payload is not None:
            yield payload
            continue
        await check_listen(
            listener.ping(timeout=timeout),
            partial(listener.stop, timeout=timeout),
        )
        rebuild = failure()
        if rebuild is not None:
            # The error is the driver's text, redacted: escaped and cut.
            msg = (
                "the pool was not rebuilt after a query deadline: "
                f"{type(rebuild).__name__}: {excerpt(str(rebuild))}"
            )
            raise DatabaseConnectionError(msg)
