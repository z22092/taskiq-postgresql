"""
The SQL catalog: every statement and script the package sends (ADR 0007).

Each builder's ``make_query`` returns its SQL text untyped, so a third-party
driver that passes a column no ``ParamType`` covers keeps working; ``statement``
(or ``script`` for DDL) wraps the same text with the types the server infers
for it. The modules split the catalog by what the SQL does; this package
re-exports every name, so ``taskiq_postgresql.core.sql.catalog`` is the one
place to import them from.
"""

from taskiq_postgresql.core.sql.catalog.base import QueryBase
from taskiq_postgresql.core.sql.catalog.columns import (
    ClaimColumns,
    Column,
    CreatedAtColumn,
    NotBeforeColumn,
    PrimaryKeyColumn,
    UpdatedAtColumn,
)
from taskiq_postgresql.core.sql.catalog.ddl import (
    AddColumnsQuery,
    AddedIndex,
    CreateIndexQuery,
    CreateTableQuery,
    DeclaredStep,
    DropNotNullQuery,
    RelationsExistQuery,
    check_table_objects,
    declared_step_script,
    declared_step_statements,
    declared_step_typed_script,
    drop_table_script,
    index_name,
    index_names,
    table_object_names,
)
from taskiq_postgresql.core.sql.catalog.introspection import (
    CatalogTable,
    catalog_read,
    database_read,
)
from taskiq_postgresql.core.sql.catalog.locks import (
    CLEANUP_LOCK_NAMESPACE,
    MAX_LOCK_TIMEOUT,
    MIGRATION_LOCK_NAMESPACE,
    SAVED_LOCK_TIMEOUT,
    LockTimeoutScripts,
    MigrationLockQuery,
    check_lock_timeout,
    in_transaction,
    lock_timeout_scripts,
    migration_lock_script,
)
from taskiq_postgresql.core.sql.catalog.rows import (
    MAX_CLEANUP_BATCH_SIZE,
    MAX_CLEANUP_SECONDS,
    ClaimByIdQuery,
    ClaimDueQuery,
    CleanupCountQuery,
    CleanupQuery,
    DeleteByDateQuery,
    DeleteQuery,
    ExistsQuery,
    InsertOrUpdateQuery,
    InsertQuery,
    SelectQuery,
    check_cleanup_batch_size,
    check_cleanup_seconds,
    cleanup_script,
    listen_script,
    notify_statement,
)

__all__ = [
    "CLEANUP_LOCK_NAMESPACE",
    "MAX_CLEANUP_BATCH_SIZE",
    "MAX_CLEANUP_SECONDS",
    "MAX_LOCK_TIMEOUT",
    "MIGRATION_LOCK_NAMESPACE",
    "SAVED_LOCK_TIMEOUT",
    "AddColumnsQuery",
    "AddedIndex",
    "CatalogTable",
    "ClaimByIdQuery",
    "ClaimColumns",
    "ClaimDueQuery",
    "CleanupCountQuery",
    "CleanupQuery",
    "Column",
    "CreateIndexQuery",
    "CreateTableQuery",
    "CreatedAtColumn",
    "DeclaredStep",
    "DeleteByDateQuery",
    "DeleteQuery",
    "DropNotNullQuery",
    "ExistsQuery",
    "InsertOrUpdateQuery",
    "InsertQuery",
    "LockTimeoutScripts",
    "MigrationLockQuery",
    "NotBeforeColumn",
    "PrimaryKeyColumn",
    "QueryBase",
    "RelationsExistQuery",
    "SelectQuery",
    "UpdatedAtColumn",
    "catalog_read",
    "check_cleanup_batch_size",
    "check_cleanup_seconds",
    "check_lock_timeout",
    "check_table_objects",
    "cleanup_script",
    "database_read",
    "declared_step_script",
    "declared_step_statements",
    "declared_step_typed_script",
    "drop_table_script",
    "in_transaction",
    "index_name",
    "index_names",
    "listen_script",
    "lock_timeout_scripts",
    "migration_lock_script",
    "notify_statement",
    "table_object_names",
]
