"""The result store: the result backend's table, through its query driver."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, NamedTuple, Optional, Union

from taskiq_postgresql.core.sql.catalog import (
    CLEANUP_LOCK_NAMESPACE,
    CleanupQuery,
    DeleteByDateQuery,
    DeleteQuery,
    ExistsQuery,
    InsertOrUpdateQuery,
    SelectQuery,
)
from taskiq_postgresql.core.stores.port_calls import (
    execute_statement,
    fetch_first,
    fetch_rows,
)
from taskiq_postgresql.core.stores.schema import TableStore
from taskiq_postgresql.exceptions import ResultIsMissingError

if TYPE_CHECKING:
    from datetime import date, datetime

    from taskiq_postgresql.core.port.protocol import Row
    from taskiq_postgresql.core.sql import Statement
    from taskiq_postgresql.core.stores.declaration import TableDeclaration
    from taskiq_postgresql.core.stores.schema import SchemaStore
    from taskiq_postgresql.result_backend import Table


class _Statements(NamedTuple):
    """What the store sends on the port, built for one driver's table."""

    set: Statement
    exists: Statement
    get: Statement
    set_progress: Statement
    get_progress: Statement
    delete: Statement
    delete_by_date: Statement


def _missing(task_id: Any) -> ResultIsMissingError:
    return ResultIsMissingError(
        f"Cannot find record with task_id = {task_id} in PostgreSQL",
    )


class ResultStore(TableStore):
    """
    The serialized results of one result backend.

    Attributes:
        cleanup_statement: The deletion of one batch of the oldest rows.
    """

    def __init__(self, schema: SchemaStore, table: Table) -> None:
        """
        Hold the store of the table and its columns.

        Args:
            schema: The store of the table.
            table: The columns of the result backend's table.
        """
        super().__init__(schema)
        self._table = table
        self._identifier = schema.declaration.table
        self.cleanup_statement = CleanupQuery(self._identifier).statement(
            table.primary_key,
            table.updated_at,
        )

    def _build_statements(self, declaration: TableDeclaration) -> _Statements:
        columns = self._table
        table = declaration.table
        key = columns.primary_key
        upsert = InsertOrUpdateQuery(table)
        select = SelectQuery(table)
        return _Statements(
            # ``updated_at`` is updated but not inserted: see ``set``.
            set=upsert.statement(
                [key, columns.result],
                None,
                [key],
                on_conflict_update_columns=[columns.result, columns.updated_at],
            ),
            # The key of the driver, as its own ``exists`` uses it.
            exists=ExistsQuery(table).statement(
                declaration.primary_key,
                [columns.result],
            ),
            get=select.statement([columns.result], [key], [columns.result]),
            set_progress=upsert.statement(
                [key, columns.progress],
                None,
                [key],
                on_conflict_update_columns=[columns.progress, columns.updated_at],
            ),
            get_progress=select.statement([columns.progress], [key]),
            delete=DeleteQuery(table).statement(key),
            # The creation column of the driver, as its own method uses it.
            delete_by_date=DeleteByDateQuery(table).statement(declaration.created_at),
        )

    async def set(self, task_id: Any, data: bytes) -> None:
        """
        Store the serialized result of a task, replacing an earlier one.

        The write renews the row's ``updated_at``, the clock ``cleanup``
        measures.

        Args:
            task_id: The id of the task.
            data: The serialized result.
        """
        facade = self._facade()
        if facade is not None:
            statements = self._prepared(self._build_statements)
            await execute_statement(facade, statements.set, [task_id, data])
            return
        columns = self._table
        # ``updated_at`` is updated but not inserted, so ``EXCLUDED.updated_at``
        # is the column's ``DEFAULT NOW()`` and that renews the clock. Listing
        # it among the inserted columns would make the renewal a bind.
        # Without ``returning``, as the backend has always called it and every
        # bundled driver defaults it, though the abstract signature has none.
        await self.driver.insert_or_update(  # ty: ignore[missing-argument]
            [columns.primary_key, columns.result],
            [task_id, data],
            [columns.primary_key],
            [columns.result, columns.updated_at],
        )

    async def exists(self, task_id: Any) -> bool:
        """
        Tell whether a result is stored.

        Args:
            task_id: The id of the task.

        Returns:
            Whether there is a row for the task with a result in it: a row that
            holds only progress is not a result yet.
        """
        facade = self._facade()
        if facade is not None:
            statements = self._prepared(self._build_statements)
            return bool(await fetch_rows(facade, statements.exists, [task_id]))
        return await self.driver.exists(task_id, not_null=[self._table.result])

    async def get(self, task_id: Any) -> Any:
        """
        Return the serialized result of a task.

        Args:
            task_id: The id of the task.

        Returns:
            The serialized result.

        Raises:
            ResultIsMissingError: if no result is stored for the task, also
                when its row holds only progress.
        """
        facade = self._facade()
        if facade is not None:
            statements = self._prepared(self._build_statements)
            found = await fetch_rows(
                facade,
                statements.get,
                [task_id],
                # As its own ``select`` shapes the key before the lend.
                encode_before_lend=True,
            )
            if not found:
                raise _missing(task_id)
            return found[0]["result"]
        columns = self._table
        rows = await self.driver.select(
            [columns.result],
            [columns.primary_key],
            [task_id],
            not_null=[columns.result],
        )
        if len(rows) == 0:
            raise _missing(task_id)
        return next(iter(rows))["result"]

    async def set_progress(self, task_id: Any, data: bytes) -> None:
        """
        Store the serialized progress of a task, replacing an earlier one.

        Only the ``progress`` column is written, so the result of the same
        task, if one is stored, stays as it is; ``set`` leaves the progress
        alone the same way. The write renews the row's ``updated_at``, as
        ``set`` does.

        Args:
            task_id: The id of the task.
            data: The serialized progress.
        """
        facade = self._facade()
        if facade is not None:
            statements = self._prepared(self._build_statements)
            await execute_statement(facade, statements.set_progress, [task_id, data])
            return
        columns = self._table
        # Without ``returning``, as ``set`` calls it: see the comment there.
        await self.driver.insert_or_update(  # ty: ignore[missing-argument]
            [columns.primary_key, columns.progress],
            [task_id, data],
            [columns.primary_key],
            [columns.progress, columns.updated_at],
        )

    async def get_progress(self, task_id: Any) -> Optional[bytes]:
        """
        Return the serialized progress of a task.

        Args:
            task_id: The id of the task.

        Returns:
            The serialized progress, or ``None`` when the task has no row or
            its row holds no progress.
        """
        facade = self._facade()
        if facade is not None:
            statements = self._prepared(self._build_statements)
            found = await fetch_rows(
                facade,
                statements.get_progress,
                [task_id],
                # As its own ``select`` shapes the key before the lend.
                encode_before_lend=True,
            )
            return self._progress_of(found)
        columns = self._table
        rows = await self.driver.select(
            [columns.progress],
            [columns.primary_key],
            [task_id],
        )
        return self._progress_of(rows)

    @staticmethod
    def _progress_of(rows: Sequence[Row]) -> Optional[bytes]:
        if len(rows) == 0:
            return None
        found = next(iter(rows))["progress"]
        # Not every driver returns BYTEA as bytes; the caller parses bytes.
        return None if found is None else bytes(found)

    async def delete(self, task_id: Any) -> None:
        """
        Delete the row of a task: its result and its progress.

        Args:
            task_id: The id of the task.
        """
        facade = self._facade()
        if facade is not None:
            statements = self._prepared(self._build_statements)
            await execute_statement(facade, statements.delete, [task_id])
            return
        await self.driver.delete(self._table.primary_key, task_id)

    async def delete_by_date(
        self,
        from_date: Union[datetime, date],
        to_date: Optional[Union[datetime, date]],
    ) -> None:
        """
        Delete the results created in a span, both bounds inclusive.

        Args:
            from_date: Delete results created at or after it.
            to_date: Delete only results created at or before it; ``None``
                sets no upper bound.
        """
        facade = self._facade()
        if facade is not None:
            statements = self._prepared(self._build_statements)
            await execute_statement(
                facade,
                statements.delete_by_date,
                [from_date, to_date],
            )
            return
        await self.driver.delete_by_date(from_date, to_date)

    async def cleanup(self, seconds: float, batch_size: int) -> int:
        """
        Delete the rows not written for ``seconds``, a batch at a time.

        Each batch is one statement that takes a try-lock first, so only one
        session runs a batch at once; a session that does not get it deletes
        nothing, and the lock is free again between two batches. Rows another
        transaction holds locked are left for the next run. A batch short of
        ``batch_size`` ends the loop.

        Args:
            seconds: The age, in seconds since the last write, from which a
                row is deleted.
            batch_size: The most rows one statement deletes.

        Returns:
            How many rows were deleted.
        """
        total = 0
        while True:
            row = await self._cleanup_batch(seconds, batch_size)
            # The statement is an aggregate and always yields one row; ``None``
            # is only the ``Optional`` of the driver's ``fetch_row`` contract.
            if row is None or not row["taken"]:
                return total
            deleted = int(row["deleted"])
            total += deleted
            if deleted < batch_size:
                return total

    async def _cleanup_batch(self, seconds: float, batch_size: int) -> Optional[Row]:
        """
        Run one batch of the cleanup and return its one row.

        Bounded like the driver's ``fetch_row``: by ``query_timeout`` when the
        driver sets one, so by default not at all. A batch given up may still
        commit on the server; those rows were due for deletion anyway, so only
        the count of this run is lost.

        Args:
            seconds: The age from which a row is deleted.
            batch_size: The most rows the statement deletes.

        Returns:
            ``taken`` and ``deleted``, or ``None`` when no row came back.
        """
        facade = self._facade()
        if facade is not None:
            return await fetch_first(
                facade,
                self.cleanup_statement,
                [
                    CLEANUP_LOCK_NAMESPACE,
                    self._identifier.name,
                    float(seconds),
                    batch_size,
                ],
            )
        return await self.driver.fetch_row(
            self.cleanup_statement.text,
            CLEANUP_LOCK_NAMESPACE,
            self._identifier.name,
            float(seconds),
            batch_size,
        )
