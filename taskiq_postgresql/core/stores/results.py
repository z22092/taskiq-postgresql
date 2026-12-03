"""The result store: the result backend's table, through the driver port."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, NamedTuple, Optional, Union

from taskiq_postgresql.core.sql.catalog import (
    CLEANUP_LOCK_NAMESPACE,
    CleanupCountQuery,
    CleanupQuery,
    DeleteByDateQuery,
    DeleteQuery,
    ExistsQuery,
    InsertOrUpdateQuery,
    SelectQuery,
    cleanup_cron_script,
)
from taskiq_postgresql.core.stores.port_calls import (
    execute_statement,
    fetch_first,
    fetch_rows,
    select_rows,
)
from taskiq_postgresql.core.stores.schema import TableStore
from taskiq_postgresql.exceptions import ResultIsMissingError

if TYPE_CHECKING:
    from datetime import date, datetime

    from taskiq_postgresql.core.port.protocol import Row
    from taskiq_postgresql.core.sql import Script, Statement
    from taskiq_postgresql.core.stores.declaration import TableDeclaration
    from taskiq_postgresql.core.stores.schema import SchemaStore
    from taskiq_postgresql.result_backend import PostgresqlResultBackend, Table


class _Statements(NamedTuple):
    """What the store sends on the port, built for the component's table."""

    set: Statement
    exists: Statement
    get: Statement
    set_progress: Statement
    get_progress: Statement
    delete: Statement
    delete_by_date: Statement


class CleanupRun(NamedTuple):
    """
    What one run of the cleanup did.

    Attributes:
        deleted: How many rows the run deleted, the batches before a lost lock
            included.
        lock_held: Whether the run stopped because another session held the
            cleanup lock; ``False`` when it ended on a short batch.
    """

    deleted: int
    lock_held: bool


def _missing(task_id: Any) -> ResultIsMissingError:
    return ResultIsMissingError(
        f"Cannot find record with task_id = {task_id} in PostgreSQL",
    )


class ResultStore(TableStore):
    """
    The serialized results of one result backend.

    Attributes:
        cleanup_statement: The deletion of one batch of the oldest rows.
        count_statement: The count of the rows older than an age.
    """

    def __init__(self, schema: SchemaStore, table: Table) -> None:
        """
        Hold the store of the table and its columns, and build its statements.

        Args:
            schema: The store of the table.
            table: The columns of the result backend's table.
        """
        super().__init__(schema)
        self._table = table
        self._identifier = schema.declaration.table
        self._statements = self._build_statements(schema.declaration)
        self.cleanup_statement = CleanupQuery(self._identifier).statement(
            table.primary_key,
            table.updated_at,
        )
        self.count_statement = CleanupCountQuery(self._identifier).statement(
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
        await execute_statement(self.link, self._statements.set, [task_id, data])

    async def exists(self, task_id: Any) -> bool:
        """
        Tell whether a result is stored.

        Args:
            task_id: The id of the task.

        Returns:
            Whether there is a row for the task with a result in it: a row that
            holds only progress is not a result yet.
        """
        return bool(await fetch_rows(self.link, self._statements.exists, [task_id]))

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
        found = await select_rows(self.link, self._statements.get, [task_id])
        if not found:
            raise _missing(task_id)
        return found[0]["result"]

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
        await execute_statement(
            self.link,
            self._statements.set_progress,
            [task_id, data],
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
        found = await select_rows(self.link, self._statements.get_progress, [task_id])
        return self._progress_of(found)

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
        await execute_statement(self.link, self._statements.delete, [task_id])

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
        await execute_statement(
            self.link,
            self._statements.delete_by_date,
            [from_date, to_date],
        )

    async def cleanup(self, seconds: float, batch_size: int) -> int:
        """
        Delete the rows not written for ``seconds``, a batch at a time.

        Args:
            seconds: The age, in seconds since the last write, from which a
                row is deleted.
            batch_size: The most rows one statement deletes.

        Returns:
            How many rows were deleted; see ``cleanup_run``.
        """
        return (await self.cleanup_run(seconds, batch_size)).deleted

    async def cleanup_run(self, seconds: float, batch_size: int) -> CleanupRun:
        """
        Delete the rows not written for ``seconds``, and tell how the run ended.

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
            How many rows were deleted, and whether the run stopped on a lock
            another session held. A batch that returns no row ends the run as
            a short batch does, with the lock not held.
        """
        total = 0
        while True:
            row = await self._cleanup_batch(seconds, batch_size)
            # The statement is an aggregate and always yields one row; ``None``
            # is only the ``Optional`` of ``fetch_first``.
            if row is None:
                return CleanupRun(total, lock_held=False)
            if not row["taken"]:
                return CleanupRun(total, lock_held=True)
            deleted = int(row["deleted"])
            total += deleted
            if deleted < batch_size:
                return CleanupRun(total, lock_held=False)

    async def count_older(self, seconds: float) -> int:
        """
        Count the rows a cleanup of that age would delete, and delete none.

        Takes no lock, so it is a count at one instant and a cleanup that runs
        after it may delete other rows.

        Args:
            seconds: The age, in seconds since the last write, from which a
                row is due.

        Returns:
            How many rows are older than the age.
        """
        row = await fetch_first(
            self.link,
            self.count_statement,
            [float(seconds)],
        )
        return 0 if row is None else int(row["due"])

    def cron_script(
        self,
        seconds: float,
        batch_size: int,
        schedule: str,
        *,
        job_name: Optional[str] = None,
        database: Optional[str] = None,
    ) -> Script:
        """
        Render the ``pg_cron`` call that runs the cleanup of this table.

        Args:
            seconds: The age, in seconds since the last write, from which a
                row is deleted.
            batch_size: The most rows one run deletes.
            schedule: The ``pg_cron`` schedule.
            job_name: The name of the job; the table's default when ``None``.
            database: The database the job runs in, through
                ``cron.schedule_in_database``; ``None`` for ``cron.schedule``.

        Returns:
            The script; it opens no connection.
        """
        return cleanup_cron_script(
            self._identifier,
            self._table.primary_key,
            self._table.updated_at,
            seconds=seconds,
            batch_size=batch_size,
            schedule=schedule,
            job_name=job_name,
            database=database,
        )

    async def _cleanup_batch(self, seconds: float, batch_size: int) -> Optional[Row]:
        """
        Run one batch of the cleanup and return its one row.

        Bounded by ``query_timeout`` when the store has one, so by default not
        at all. A batch given up may still
        commit on the server; those rows were due for deletion anyway, so only
        the count of this run is lost.

        Args:
            seconds: The age from which a row is deleted.
            batch_size: The most rows the statement deletes.

        Returns:
            ``taken`` and ``deleted``, or ``None`` when no row came back.
        """
        return await fetch_first(
            self.link,
            self.cleanup_statement,
            [
                CLEANUP_LOCK_NAMESPACE,
                self._identifier.name,
                float(seconds),
                batch_size,
            ],
        )


def result_store(backend: PostgresqlResultBackend[Any]) -> ResultStore:
    """
    Return the result store of a result backend.

    Args:
        backend: A result backend.

    Returns:
        Its store.
    """
    # The store is internal to the components; only the core reaches it, for
    # the CLI.
    return backend._store  # noqa: SLF001
