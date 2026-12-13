"""The broker's table and its channel, through the driver port."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Optional

from taskiq_postgresql.core.port.errors import LISTEN_NOT_OPEN
from taskiq_postgresql.core.port.hold import ListenHold
from taskiq_postgresql.core.sql.catalog import (
    ClaimByIdQuery,
    ClaimColumns,
    ClaimDueQuery,
    InsertQuery,
    notify_statement,
)
from taskiq_postgresql.core.stores.port_calls import (
    claim_first,
    execute_statement,
    fetch_rows,
)
from taskiq_postgresql.core.stores.schema import TableStore
from taskiq_postgresql.exceptions import DatabaseConnectionError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from taskiq import BrokerMessage

    from taskiq_postgresql.broker import Table
    from taskiq_postgresql.core.sql.catalog import Column
    from taskiq_postgresql.core.sql.identifier import Identifier
    from taskiq_postgresql.core.stores.schema import SchemaStore


class MessageStore(TableStore):
    """
    The messages of one broker.

    Attributes:
        claim_due_statement: The claim of the oldest due message of a channel.
        claim_by_id_statement: The claim of the message a NOTIFY named.
    """

    def __init__(self, schema: SchemaStore, table: Table) -> None:
        """
        Build the statements of the table, once.

        Args:
            schema: The store of the table.
            table: The columns of the broker's table.
        """
        super().__init__(schema)
        self._table = table
        self._listening: Optional[ListenHold] = None
        self._health_check_interval: Optional[float] = None
        identifier = schema.declaration.table
        claim_columns = ClaimColumns(
            channel=table.channel,
            not_before=table.not_before,
        )
        returning = [table.message]
        self.claim_due_statement = ClaimDueQuery(identifier).statement(
            table.primary_key,
            claim_columns,
            returning,
        )
        self.claim_by_id_statement = ClaimByIdQuery(identifier).statement(
            table.primary_key,
            claim_columns,
            returning,
        )
        self._insert_statement = InsertQuery(identifier).statement(
            self._insert_columns(),
            [table.primary_key],
        )

    def configure(
        self,
        query_timeout: float,
        health_check_interval: Optional[float] = None,
    ) -> None:
        """
        Hand the store the broker's recovery settings.

        Args:
            query_timeout: Seconds a claim, a health check and a close may wait.
            health_check_interval: Seconds the ``LISTEN`` connection may stay
                silent before it is checked; ``None`` never checks.
        """
        self.link.query_timeout = query_timeout
        self._health_check_interval = health_check_interval

    async def listen_start(self, channel: Identifier) -> None:
        """
        Connect and ``LISTEN`` on ``channel``; return once it is in effect.

        The connection has a handle of its own, taken from the driver the store
        uses, so the store's pool and the ``LISTEN`` connection are released one
        by one and the last one closes the driver's pool. A connection that
        listens already is closed first.

        Args:
            channel: The channel to listen on.

        Raises:
            DatabaseConnectionError: If the connection string is missing or
                unreadable, or the connection or the ``LISTEN`` failed. Nothing
                is held then.
        """
        self.link.ensure_bound()
        await self.listen_stop()
        listening = ListenHold(self.driver, self.link.dsn)
        await listening.start(channel, self.link.query_timeout)
        self._listening = listening

    async def listen_stop(self) -> None:
        """
        Close the ``LISTEN`` connection; do nothing when there is none.

        It ends once ``query_timeout`` runs out, by force, where the driver can.
        """
        listening, self._listening = self._listening, None
        if listening is not None:
            await listening.stop(self.link.query_timeout)

    async def payloads(self) -> AsyncGenerator[str, None]:
        """
        Yield the payload of each NOTIFY on the channel, unparsed.

        The connection is checked after ``health_check_interval`` seconds of
        silence.

        Raises:
            DatabaseConnectionError: If the connection is not open, was closed
                or lost, or does not answer the health check.
        """
        listening = self._listening
        if listening is None:
            raise DatabaseConnectionError(LISTEN_NOT_OPEN)
        async for payload in listening.payloads(
            interval=self._health_check_interval,
            timeout=self.link.query_timeout,
        ):
            yield payload

    def _insert_columns(self) -> list[Column]:
        """The columns an insert writes, in the order of its values."""
        columns = self._table
        return [
            columns.task_id,
            columns.task_name,
            columns.message,
            columns.labels,
            columns.channel,
            columns.not_before,
        ]

    async def insert(
        self,
        message: BrokerMessage,
        channel: str,
        delay_seconds: float,
    ) -> Any:
        """
        Store a message for ``channel``, due ``delay_seconds`` from now.

        Args:
            message: The message to store.
            channel: The channel name, as configured.
            delay_seconds: Seconds from now until the message is due.

        Returns:
            The id of the new row.
        """
        columns = self._table
        values = [
            message.task_id,
            message.task_name,
            message.message,
            message.labels,
            channel,
            delay_seconds,
        ]
        rows = await fetch_rows(self.link, self._insert_statement, values)
        return rows[0][columns.primary_key.name] if rows else None

    async def notify(self, channel: Identifier, message_id: int) -> None:
        """
        Announce a message on ``channel`` with a NOTIFY.

        Args:
            channel: The channel to notify.
            message_id: The id of the stored message, sent as the payload.
        """
        await execute_statement(
            self.link,
            notify_statement(),
            [channel.name, str(message_id)],
        )

    async def claim_due(self, channel: str) -> Optional[dict[str, Any]]:
        """
        Delete and return the oldest due message of ``channel``.

        The ``DELETE`` commits only once the row is read, see ``claim_first``.

        Args:
            channel: The channel name, as configured.

        Returns:
            The row, or ``None`` when no message is due.
        """
        return await claim_first(self.link, self.claim_due_statement, [channel])

    async def claim_by_id(
        self,
        channel: str,
        message_id: int,
    ) -> Optional[dict[str, Any]]:
        """
        Delete and return the message ``message_id`` if it is due.

        The ``DELETE`` commits only once the row is read, see ``claim_first``.

        Args:
            channel: The channel name, as configured.
            message_id: The id a NOTIFY named.

        Returns:
            The row, or ``None`` when that message is not due or is gone.
        """
        return await claim_first(
            self.link,
            self.claim_by_id_statement,
            [channel, message_id],
        )
