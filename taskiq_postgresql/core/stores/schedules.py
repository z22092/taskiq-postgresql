"""The schedule store: the scheduler source's table, through its query driver."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, NamedTuple

from taskiq_postgresql.core.sql.catalog import DeleteQuery, InsertQuery, SelectQuery
from taskiq_postgresql.core.stores.port_calls import execute_statement, fetch_rows
from taskiq_postgresql.core.stores.schema import TableStore

if TYPE_CHECKING:
    from taskiq_postgresql.core.sql import Statement
    from taskiq_postgresql.core.stores.declaration import TableDeclaration
    from taskiq_postgresql.core.stores.schema import SchemaStore
    from taskiq_postgresql.scheduler_source import Table


class _Statements(NamedTuple):
    """What the store sends on the port, built for one driver's table."""

    rows: Statement
    add: Statement
    delete: Statement


class ScheduleStore(TableStore):
    """The schedules of one scheduler source."""

    def __init__(self, schema: SchemaStore, table: Table) -> None:
        """
        Hold the store of the table and its columns.

        Args:
            schema: The store of the table.
            table: The columns of the scheduler source's table.
        """
        super().__init__(schema)
        self._table = table

    def _build_statements(self, declaration: TableDeclaration) -> _Statements:
        columns = self._table
        table = declaration.table
        return _Statements(
            rows=SelectQuery(table).statement([columns.primary_key, columns.schedule]),
            add=InsertQuery(table).statement(
                [columns.primary_key, columns.task_name, columns.schedule],
            ),
            delete=DeleteQuery(table).statement(columns.primary_key),
        )

    async def rows(self) -> Any:
        """
        Read every schedule.

        Returns:
            The rows, each a dict of the id and the stored schedule by column
            name.
        """
        columns = self._table
        facade = self._facade()
        if facade is not None:
            found = await fetch_rows(
                facade,
                self._prepared(self._build_statements).rows,
                [],
                # As its own ``select`` shapes its values before the lend.
                encode_before_lend=True,
                # The stored schedule as the adapter read it: asyncpg hands
                # JSONB back as text, and the source reads it from there.
                decode=False,
            )
            return [
                {
                    columns.primary_key.name: row[columns.primary_key.name],
                    columns.schedule.name: row[columns.schedule.name],
                }
                for row in found
            ]
        return await self.driver.select([columns.primary_key, columns.schedule])

    async def add(self, schedule_id: Any, task_name: str, schedule_json: str) -> None:
        """
        Store a schedule.

        Args:
            schedule_id: The id of the schedule.
            task_name: The task it runs.
            schedule_json: The schedule as JSON.
        """
        facade = self._facade()
        if facade is not None:
            statements = self._prepared(self._build_statements)
            await execute_statement(
                facade,
                statements.add,
                [schedule_id, task_name, schedule_json],
            )
            return
        columns = self._table
        # Without ``returning``, as the source has always called it and every
        # bundled driver defaults it, though the abstract signature has none.
        await self.driver.insert(  # ty: ignore[missing-argument]
            [columns.primary_key, columns.task_name, columns.schedule],
            [schedule_id, task_name, schedule_json],
        )

    async def delete(self, schedule_id: Any) -> None:
        """
        Delete a schedule.

        Args:
            schedule_id: The id of the schedule.
        """
        facade = self._facade()
        if facade is not None:
            statements = self._prepared(self._build_statements)
            await execute_statement(facade, statements.delete, [schedule_id])
            return
        await self.driver.delete(self._table.primary_key, schedule_id)
