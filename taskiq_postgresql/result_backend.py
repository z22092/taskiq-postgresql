import random
from asyncio import Task, create_task, sleep, wait
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from logging import getLogger
from typing import Any, Final, Literal, Optional, TypeVar, Union

from taskiq import AsyncResultBackend, TaskiqResult
from taskiq.abc.serializer import TaskiqSerializer
from taskiq.depends.progress_tracker import TaskProgress, TaskState
from taskiq.serializers.pickle import PickleSerializer

from taskiq_postgresql.core.port.protocol import Driver
from taskiq_postgresql.core.sql.catalog import (
    AddedIndex,
    Column,
    CreatedAtColumn,
    DeclaredStep,
    PrimaryKeyColumn,
    UpdatedAtColumn,
    index_name,
)
from taskiq_postgresql.core.sql.identifier import Identifier
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.core.stores.results import ResultStore
from taskiq_postgresql.core.stores.schema import (
    SchemaStore,
    check_driver_choice,
    resolve_driver,
)
from taskiq_postgresql.utils import (
    Dsn,
    dsn_before_startup,
    parse_seconds,
    require_dsn,
    resolve_dsn,
)

_ReturnType = TypeVar("_ReturnType")

logger = getLogger(__name__)

# 100 years (36525 days): NOW() minus a longer age leaves the range of
# timestamptz, and the statement would fail on every run.
_MAX_RESULT_TTL: Final = 36525 * 86400
# The server reads the batch size as a bigint and LIMIT takes no more; a
# 32-bit ceiling keeps one statement's work and locks bounded.
_MAX_BATCH_SIZE: Final = 2**31 - 1
_SQLSTATE_LENGTH: Final = 5


@dataclass
class Table:
    """Columns for the result backend."""

    primary_key: PrimaryKeyColumn
    result: Column = Column(  # noqa: RUF009
        name="result",
        type_="BYTEA",
    )
    progress: Column = Column(  # noqa: RUF009
        name="progress",
        type_="BYTEA",
        nullable=True,
    )
    # Added by step 3, never by CREATE TABLE. Every write renews it, so it
    # is the time since the last write that ``result_ttl`` measures.
    updated_at: Column = UpdatedAtColumn()  # noqa: RUF009


def results_steps(table: str, columns: Table) -> tuple[DeclaredStep, ...]:
    """
    Return the steps after ``CREATE TABLE`` of the results table.

    The one definition: the backend declares it, and ``migrations`` describes
    the same step for a kind. Step 2: ``progress`` is added and ``result``
    stops being NOT NULL, so that a row can hold progress before it holds a
    result. Step 3: ``updated_at`` and its index, for ``result_ttl``.

    Args:
        table: The table name, as configured.
        columns: The result backend's columns.

    Returns:
        The steps, in the order they run.
    """
    return (
        DeclaredStep(
            added_columns=[columns.progress],
            nullable_columns=(columns.result.name,),
        ),
        DeclaredStep(
            added_columns=[columns.updated_at],
            added_indexes=[
                AddedIndex(
                    name=index_name(table, columns.updated_at),
                    columns=[columns.updated_at],
                ),
            ],
        ),
    )


def _cleanup_options(
    result_ttl: Optional[Union[float, timedelta]],
    cleanup_interval: Optional[Union[float, timedelta]],
    cleanup_batch_size: int,
) -> tuple[Optional[float], Optional[float], int]:
    """
    Check the options that delete old results.

    Args:
        result_ttl: The age from which a result goes, in seconds or as a
            ``timedelta``; ``None`` deletes nothing.
        cleanup_interval: The time between two runs of the timer, in seconds
            or as a ``timedelta``; ``None`` starts no timer.
        cleanup_batch_size: The most rows one statement deletes.

    Returns:
        The ttl and the interval in seconds (``None`` when not set), and the
        batch size.

    Raises:
        ValueError: if a duration is not a finite number of seconds above zero,
            the ttl is more than 100 years, or the batch size is not an int
            from 1 to 2147483647.
    """
    ttl = None if result_ttl is None else parse_seconds(result_ttl, "result_ttl")
    if ttl is not None and ttl > _MAX_RESULT_TTL:
        msg = f"result_ttl must be at most 100 years, got {result_ttl!r:.50}"
        raise ValueError(msg)
    interval = (
        None
        if cleanup_interval is None
        else parse_seconds(cleanup_interval, "cleanup_interval")
    )
    # bool is an int subclass, so True would silently mean a batch of 1.
    if (
        not isinstance(cleanup_batch_size, int)
        or isinstance(cleanup_batch_size, bool)
        or not 1 <= cleanup_batch_size <= _MAX_BATCH_SIZE
    ):
        msg = (
            "cleanup_batch_size must be an int from 1 to "
            f"{_MAX_BATCH_SIZE}, got {cleanup_batch_size!r:.50}"
        )
        raise ValueError(msg)
    return ttl, interval, cleanup_batch_size


def _describe_failure(error: Exception) -> str:
    """
    Name a failed cleanup by types and SQLSTATE, never by message.

    psycopg and psqlpy re-raise every failure as their own wrapper, so the
    wrapper's type alone does not tell a missing privilege from a lost
    connection. The cause is one level deep: ``__cause__``, else
    ``__context__`` unless it was suppressed. A SQLSTATE is read from the
    error, else from the cause, when it is a 5-character string: asyncpg puts
    it on its error, psycopg on the cause, and psqlpy has none. The message
    and the arguments can carry a DSN or a row, so they are never read.

    Args:
        error: The error one cleanup run raised.

    Returns:
        The error's type, the cause's type if there is a cause, and the
        SQLSTATE if there is one.
    """
    cause = error.__cause__
    if cause is None and not error.__suppress_context__:
        cause = error.__context__
    detail = type(error).__name__
    if cause is not None:
        detail += f", caused by {type(cause).__name__}"
    for source in (error, cause):
        state = getattr(source, "sqlstate", None)
        if isinstance(state, str) and len(state) == _SQLSTATE_LENGTH:
            return f"{detail} (SQLSTATE {state})"
    return detail


class PostgresqlResultBackend(AsyncResultBackend[_ReturnType]):
    """Result backend for TaskIQ based on Asyncpg."""

    def __init__(
        self,
        dsn: Dsn,
        keep_results: bool = True,
        table_name: str = "taskiq_results",
        field_for_task_id: Literal["VarChar", "Text", "Uuid"] = "Uuid",
        serializer: Optional[TaskiqSerializer] = None,
        driver: Union[str, Driver] = "asyncpg",
        run_migrations: bool = False,
        store_progress: bool = True,
        result_ttl: Optional[Union[float, timedelta]] = None,
        cleanup_interval: Optional[Union[float, timedelta]] = 3600.0,
        cleanup_batch_size: int = 1000,
        **connect_kwargs: Any,
    ) -> None:
        """
        Construct new result backend.

        Args:
            dsn: connection string to PostgreSQL, or callable returning one.
                A callable is resolved once, by startup().
            keep_results: flag to not remove results from Redis after reading.
            table_name: name of the table that stores the results.
            field_for_task_id: SQL type of the ``task_id`` column.
            serializer: serializer of the results; ``PickleSerializer`` when
                ``None``.
            driver: name of the driver ("asyncpg", "psqlpy", "psycopg", or one
                an installed package registers), or a driver instance, which is
                used as it is: pass its connection options to its constructor.
            run_migrations: create the table and its index on startup; without
                it, startup() only checks that they exist.
            store_progress: whether ``set_progress`` writes the progress of a
                task, as JSON, in the ``progress`` column of its result row.
                ``False`` makes it do nothing; ``get_progress`` and the table
                do not depend on it. Pass ``False`` while a process that reads
                results still runs a release without progress: it would
                take a row that holds only progress for a result.
            result_ttl: delete the results not written for this long, as
                seconds or a ``timedelta``; ``None`` deletes nothing. It
                counts from the last write of the row (its result or its
                progress) and applies to every row of the table, so give the
                backend its own table. Needs the ``DELETE`` privilege.
            cleanup_interval: time between two cleanups of the timer that
                startup() starts when ``result_ttl`` is set, as seconds or a
                ``timedelta``; ``None`` starts no timer and leaves
                ``cleanup()`` to the caller. The first run waits a random part
                of it, so processes started together do not all clean at once.
            cleanup_batch_size: the most rows one cleanup statement deletes,
                from 1 to 2147483647; a cleanup repeats it while batches are
                full.
            connect_kwargs: additional arguments for the connection pool of a
                driver given by name; with an instance, pass them to its
                constructor.

        Raises:
            TypeError: if ``dsn`` is ``None``, empty or blank, ``driver`` is
                neither a name nor a driver instance, or it is an instance and
                ``connect_kwargs`` is not empty.
            ValueError: if ``result_ttl`` or ``cleanup_interval`` is not a
                finite number of seconds above zero, ``result_ttl`` is more
                than 100 years, or ``cleanup_batch_size`` is not an int from
                1 to 2147483647.
        """
        # stacklevel 3: the warning points at the line that built the backend.
        table = Identifier.parse(table_name, what="table name", stacklevel=3)
        dsn = require_dsn(dsn, type(self).__name__)
        ttl_seconds, interval_seconds, batch_size = _cleanup_options(
            result_ttl,
            cleanup_interval,
            cleanup_batch_size,
        )
        self._dsn: Final[Dsn] = dsn
        self.result_ttl: Final = ttl_seconds
        self.cleanup_interval: Final = interval_seconds
        self.cleanup_batch_size: Final = batch_size
        self._table_label: Final = table.name
        self._cleanup_task: Optional[Task[None]] = None
        self.keep_results: Final = keep_results
        self.store_progress: Final = store_progress
        self.table_name: Final = table_name
        self.field_for_task_id: Final = field_for_task_id
        self.serializer: Final = serializer or PickleSerializer()
        self.connect_kwargs: Final = connect_kwargs

        self.columns = Table(
            primary_key=PrimaryKeyColumn(
                name="task_id",
                type_=field_for_task_id,
            ),
        )

        declaration = TableDeclaration(
            table=table,
            primary_key=self.columns.primary_key,
            columns=[
                self.columns.result,
            ],
            created_at=CreatedAtColumn(),
            index_columns=[self.columns.primary_key],
            steps=results_steps(table.configured, self.columns),
        )
        check_driver_choice(
            driver,
            type(self).__name__,
            has_options=bool(connect_kwargs),
        )
        self.driver = resolve_driver(driver, **connect_kwargs)
        self._store = ResultStore(
            SchemaStore(
                "result_backend",
                declaration,
                lambda: self.driver,
                dsn=dsn_before_startup(dsn),
                run_migrations=run_migrations,
            ),
            self.columns,
        )

    @property
    def dsn(self) -> str:
        """
        Get the DSN string, calling the DSN callable if one was given.

        Raises:
            TypeError: if the DSN callable returns ``None`` or an empty
                string.
        """
        return resolve_dsn(self._dsn, type(self).__name__)

    async def startup(self) -> None:
        """
        Initialize the result backend.

        Construct new connection pool
        and create new table for results if not exists.

        A failed startup closes what it opened, then raises the original error.

        Raises:
            TypeError: if the DSN callable returns ``None`` or an empty
                string.
            SchemaNotReadyError: with ``run_migrations=False``, if the table
                or one of its columns is missing.
        """
        # Binds again here, for a driver swapped in after the constructor.
        self._store.bind(self.dsn)
        await self._store.start()
        if (
            self.result_ttl is not None
            and self.cleanup_interval is not None
            and self._cleanup_task is None
        ):
            self._cleanup_task = create_task(
                self._cleanup_forever(self.cleanup_interval)
            )

    async def shutdown(self) -> None:
        """
        Stop the cleanup timer, then close the connection pool.

        startup() opens it to read the catalog, so a backend that never reads
        a result holds one too. Nothing to close before startup(), or after a
        previous shutdown().
        """
        task, self._cleanup_task = self._cleanup_task, None
        try:
            if task is not None:
                task.cancel()
                # Waited for, so no cleanup is running on a pool being closed.
                # wait() does not raise the task's CancelledError, and needs
                # no Task.cancelling(), which Python 3.10 lacks.
                await wait({task})
        finally:
            # Closed even when the wait raises (a timer of a loop that is
            # already closed) or shutdown() is cancelled: the pool must not
            # leak.
            await self._store.close()

    async def cleanup(self) -> int:
        """
        Delete the results not written for ``result_ttl``.

        Call it after startup(). The timer startup() starts calls it too.
        Only one process at a time runs a batch: one that finds another batch
        running deletes nothing, and the batches of two runs can interleave.
        Rows are deleted in batches of ``cleanup_batch_size``, oldest first,
        and a row another transaction holds locked is left for the next run.

        Returns:
            How many results were deleted.

        Raises:
            ValueError: if ``result_ttl`` is ``None``.
        """
        if self.result_ttl is None:
            msg = "cleanup() needs result_ttl: it says how old a result must be"
            raise ValueError(msg)
        deleted = await self._store.cleanup(self.result_ttl, self.cleanup_batch_size)
        if deleted:
            logger.info(
                "Deleted %d results older than %s seconds from %s",
                deleted,
                self.result_ttl,
                self._table_label,
            )
        return deleted

    async def _cleanup_forever(self, interval: float) -> None:
        """
        Run ``cleanup()`` every ``interval`` seconds until cancelled.

        A failed run is logged at WARNING by the error's type, the type of its
        cause when it has one, and a SQLSTATE when the error or the cause has
        one (see ``_describe_failure``), never by its message, which can carry
        a DSN or a row. The next run is tried.
        """
        # Not for security: it only spreads the first runs of processes that
        # started together.
        await sleep(random.uniform(0, interval))  # noqa: S311
        while True:
            try:
                await self.cleanup()
            except Exception as error:
                logger.warning(
                    "Cleaning up old results failed: %s",
                    _describe_failure(error),
                )
            await sleep(interval)

    async def set_result(
        self,
        task_id: Any,
        result: TaskiqResult[_ReturnType],
    ) -> None:
        """
        Set result to the PostgreSQL table.

        Args:
            task_id (Any): ID of the task.
            result (TaskiqResult[_ReturnType]):  result of the task.

        """
        await self._store.set(task_id, self.serializer.dumpb(result))

    async def set_progress(
        self,
        task_id: Any,
        progress: TaskProgress[Any],
    ) -> None:
        """
        Store the progress of a task in its result row.

        The progress is JSON, whatever ``serializer`` is: the column is read
        back by this backend only, and JSON needs no ``pickle.loads`` of what
        a database holds. A row that has no result yet is created. It does
        nothing when ``store_progress`` is ``False``.

        Args:
            task_id: ID of the task.
            progress: The progress; its ``meta`` must be JSON serializable.

        Raises:
            ValueError: if ``progress`` cannot be written as JSON. Nothing is
                written.
        """
        if not self.store_progress:
            return
        await self._store.set_progress(
            task_id,
            progress.model_dump_json().encode("utf-8"),
        )

    async def get_progress(self, task_id: Any) -> Optional[TaskProgress[Any]]:
        """
        Return the progress of a task.

        Args:
            task_id: ID of the task.

        Returns:
            The progress, or ``None`` when the task has no row or its row
            holds no progress.

        Raises:
            ValueError: if the column holds something that is not progress
                written as JSON.
        """
        data = await self._store.get_progress(task_id)
        if data is None:
            return None
        progress = TaskProgress[Any].model_validate_json(data)
        # A known state is read back as `TaskState` with the oldest pydantic
        # this package allows and as `str` with later ones; return `str` on
        # every supported version. It still equals the `TaskState` member.
        if isinstance(progress.state, TaskState):
            return progress.model_copy(update={"state": progress.state.value})
        return progress

    async def is_result_ready(self, task_id: Any) -> bool:
        """
        Returns whether the result is ready.

        A task whose row holds only progress is not ready.

        Args:
            task_id (Any): ID of the task.

        Returns:
            bool: True if the result is ready else False.

        """
        return await self._store.exists(task_id)

    async def get_result(
        self,
        task_id: Any,
        with_logs: bool = False,
    ) -> TaskiqResult[_ReturnType]:
        """
        Retrieve result from the task.

        Args:
            task_id: task's id.
            with_logs: if True it will download task's logs.

        Returns:
            TaskiqResult.

        Raises:
            ResultIsMissingError: if there is no result when trying to get it,
                also when the task's row holds only progress. That row is not
                deleted, even with ``keep_results=False``.
        """
        result_in_bytes = await self._store.get(task_id)

        if not self.keep_results:
            await self._store.delete(task_id)

        taskiq_result: TaskiqResult[_ReturnType] = self.serializer.loadb(
            result_in_bytes,
        )

        if not with_logs:
            taskiq_result.log = None

        return taskiq_result

    async def delete_by_date(
        self,
        from_date: Union[datetime, date],
        to_date: Optional[Union[datetime, date]] = None,
    ) -> None:
        """
        Delete results by date.

        Both bounds are inclusive. Prefer time-zone-aware datetimes: a ``date``
        counts as midnight at the start of that day, in a time zone that depends
        on the driver, so ``to_date`` as a ``date`` keeps that day's results.

        Args:
            from_date (datetime | date): Delete results created at or after it.
            to_date (datetime | date | None): Delete only results created at or
                before it. Left out, every result from ``from_date`` on goes.
        """
        await self._store.delete_by_date(from_date, to_date)
