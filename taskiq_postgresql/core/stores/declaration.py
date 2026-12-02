"""The declaration of a table: what a component hands its driver."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional

from taskiq_postgresql.core.sql.catalog import AddedIndex, Column, DeclaredStep

if TYPE_CHECKING:
    from taskiq_postgresql.core.sql.identifier import Identifier


@dataclass(frozen=True)
class TableDeclaration:
    """
    One table, as a component declares it.

    The values are kept as given: nothing is converted or checked here, so a
    description built from a declaration is the one built from the same
    arguments before. The name check stays with the schema store.

    Attributes:
        table: The table name.
        primary_key: The primary-key column.
        columns: The columns between the key and ``created_at``, in the order
            of ``CREATE TABLE``.
        created_at: The ``created_at`` column.
        index_columns: The columns with a hash index; ``None`` creates none.
        steps: The migration steps after ``CREATE TABLE``, in the order they
            run: step 2 is the first of them. What a step adds goes in after
            the ``CREATE``s, so a table an older release created gets it too.
    """

    table: Identifier
    primary_key: Column
    columns: Sequence[Column]
    created_at: Column
    index_columns: Optional[Sequence[Column]]
    steps: Sequence[DeclaredStep] = ()

    @property
    def added_columns(self) -> tuple[Column, ...]:
        """The columns every step adds, in the order the steps run."""
        return tuple(column for step in self.steps for column in step.added_columns)

    @property
    def added_indexes(self) -> tuple[AddedIndex, ...]:
        """The indexes every step adds, in the order the steps run."""
        return tuple(index for step in self.steps for index in step.added_indexes)

    @property
    def table_columns(self) -> tuple[Column, ...]:
        """The columns of ``CREATE TABLE``, in order."""
        return (self.primary_key, *self.columns, self.created_at)
