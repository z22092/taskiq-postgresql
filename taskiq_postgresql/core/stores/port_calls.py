"""
One statement on the driver port, as the stores and the startup flow send it.

A facade that runs on the port hands out its handle and its codec
(``PortFacade``); a call lends one connection, encodes the values by the types
of the statement, runs it and decodes the rows. The module names no driver.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any, Optional, Protocol, runtime_checkable

from taskiq_postgresql.core.port.codec import binds, rows
from taskiq_postgresql.core.port.deadlines import bounded
from taskiq_postgresql.core.port.handle import HandleBase
from taskiq_postgresql.core.port.protocol import Connection, Driver, Row
from taskiq_postgresql.core.sql import Statement
from taskiq_postgresql.core.sql.identifier import excerpt

logger = logging.getLogger(__name__)

# What the first row is until the query has returned, None being an answer too.
_NOT_READ: Any = object()


@runtime_checkable
class PortFacade(Protocol):
    """What a facade on the port gives the core: its deadlines and its handle."""

    @property
    def query_timeout(self) -> Optional[float]:
        """Seconds a query may take before it is aborted; ``None`` for no deadline."""
        ...

    @property
    def port_lease_timeout(self) -> Optional[float]:
        """Seconds the lend of a connection may wait; ``None`` for no deadline."""
        ...

    async def port_handle(self) -> tuple[HandleBase[Any, Any], Driver]:
        """Open the handle, if it is not open, and return it with its codec."""
        ...


async def fetch_first(
    facade: PortFacade,
    statement: Statement,
    values: Sequence[object],
) -> Optional[Row]:
    """
    Run ``statement`` on one lent connection and return its first row.

    The values are encoded inside the lend, so an error they raise is the one
    the lend gives, as the facade's own methods give it. The query is bounded
    by ``query_timeout`` when the driver can abort one connection, and runs
    with no deadline when it cannot. A row read before the connection is given
    back is delivered even if giving it back fails: the query is done, and a
    claim's ``DELETE`` has already taken the row it returned.

    Args:
        facade: The driver, on the port.
        statement: The statement of the catalog.
        values: The values to bind, in the order of ``statement.params``.

    Returns:
        The first row, decoded, or ``None`` when the statement returned none.

    Raises:
        asyncio.TimeoutError: if the query got no answer within
            ``query_timeout``.
        ValueError: if ``values`` do not match the binds of ``statement``.
    """
    handle, port = await facade.port_handle()
    first: Any = _NOT_READ
    try:
        async with handle.connection(timeout=facade.port_lease_timeout) as connection:
            found = await _fetch(
                facade,
                port,
                connection,
                statement,
                binds(port, statement, values),
            )
            decoded = rows(port, statement, found[:1])
            first = decoded[0] if decoded else None
    except Exception as error:
        if first is _NOT_READ:
            raise
        logger.warning(
            "Releasing a connection to the pool failed after its query (%s)",
            excerpt(repr(error)),
        )
    return first


async def fetch_rows(
    facade: PortFacade,
    statement: Statement,
    values: Sequence[object],
    *,
    encode_before_lend: bool = False,
    decode: bool = True,
) -> list[Row]:
    """
    Run ``statement`` on one lent connection and return every row, with no deadline.

    Args:
        facade: The driver, on the port.
        statement: The statement of the catalog.
        values: The values to bind, in the order of ``statement.params``.
        encode_before_lend: Encode the values before the connection is lent, so
            that an error they raise is not the one the lend gives. A read that
            a driver's own ``select`` encodes ahead of its lend asks for it.
        decode: Decode each column by its type; ``False`` returns the rows as
            the adapter read them.

    Returns:
        The rows, in the order the statement returned them.

    Raises:
        ValueError: if ``values`` do not match the binds of ``statement``.
    """
    handle, port = await facade.port_handle()
    early = binds(port, statement, values) if encode_before_lend else None
    async with handle.connection(timeout=facade.port_lease_timeout) as connection:
        args = binds(port, statement, values) if early is None else early
        found = await connection.fetch(statement, args)
        return rows(port, statement, found) if decode else found


async def execute_statement(
    facade: PortFacade,
    statement: Statement,
    values: Sequence[object],
) -> None:
    """
    Run ``statement`` on one lent connection and discard its rows, with no deadline.

    Args:
        facade: The driver, on the port.
        statement: The statement of the catalog.
        values: The values to bind, in the order of ``statement.params``.

    Raises:
        ValueError: if ``values`` do not match the binds of ``statement``.
    """
    handle, port = await facade.port_handle()
    async with handle.connection(timeout=facade.port_lease_timeout) as connection:
        await connection.execute(statement, binds(port, statement, values))


async def _fetch(
    facade: PortFacade,
    port: Driver,
    connection: Connection,
    statement: Statement,
    args: Sequence[object],
) -> list[Row]:
    answer = connection.fetch(statement, args)
    if not port.capabilities.abort:
        return await answer
    return await bounded(answer, facade.query_timeout, connection.abort)
