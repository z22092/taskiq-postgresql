# Architecture

How `taskiq-postgresql` is put together. Decisions and their reasons are in
[`adr/`](adr/); commands and conventions are in [`../AGENTS.md`](../AGENTS.md).

## Planned for 1.0

This page describes the code as it is; the data layer proposed for 1.0 is in
ADRs [0007](adr/0007-driver-port-and-core-owned-sql.md),
[0008](adr/0008-identifiers.md), [0009](adr/0009-delivery-modes.md) and
[0010](adr/0010-plugin-registry-and-codec-interface.md), with the plan in
[`spikes/2026-11-25-v1-data-layer.md`](spikes/2026-11-25-v1-data-layer.md).
Payload encryption is proposed in
[ADR 0012](adr/0012-payload-encryption-codec.md) and the result serializer
without pickle in
[ADR 0013](adr/0013-result-serializer-without-pickle.md).

## Components

Three classes implement taskiq's extension points. Each takes its driver at
construction, by name or as an instance, so creating one never opens a
connection.

| Component | Module | taskiq base | Table (default name) |
|---|---|---|---|
| `PostgresqlBroker` | `taskiq_postgresql/broker.py` | `AsyncBroker` | `taskiq_messages` |
| `PostgresqlResultBackend` | `taskiq_postgresql/result_backend.py` | `AsyncResultBackend` | `taskiq_results` |
| `PostgresqlSchedulerSource` | `taskiq_postgresql/scheduler_source.py` | `ScheduleSource` | `taskiq_schedulers` |

A component does not call its driver directly: it holds a store from
`taskiq_postgresql/core/stores/` (`MessageStore`, `ResultStore`,
`ScheduleStore`), which sends each statement through the driver port. The
layers are component, store, driver. Each component has its own `SchemaStore`,
which keeps the component's `TableDeclaration` and starts, migrates and closes
its driver; `resolve_driver` makes or returns the driver. The CLI and
`migrations.py` reach the component's `SchemaStore` through `schema_store`, so
they too never read `component.driver`. A test that reads the source keeps the
boundary.

Every component takes a `dsn` (a string, or a callable returning one) and a
`driver`: a name, or an instance of a driver class. The DSN helpers live in
`utils/dsn.py`: `require_dsn` rejects `None`, an empty or blank string, or a
value that is neither a string nor a callable with `TypeError` at construction.
A callable is resolved once, by `startup()` (`resolve_dsn`), which hands the
string to the store; until then the store holds an empty connection string
(`dsn_before_startup`) and refuses to connect. The broker's store also holds a
second handle of the same driver for `LISTEN`.

## Drivers

`driver=` takes a name or an instance. `resolve_driver`
(`core/stores/schema.py`) sends a name to the registry and calls the factory it
returns with the component's options: the result backend and the scheduler
source pass their `**connect_kwargs`; the broker passes `connection_kwargs` as
the pool options and as `listen_options`, the options of the `LISTEN`
connection, and, to the bundled psqlpy and psycopg only, its `query_timeout` as
`listen_probe_timeout`, the deadline of the first `LISTEN`. An instance is
used as it is, with no copy, so it carries its own options (and its own
`listen_probe_timeout`, 30 seconds by default for psqlpy and psycopg). Its
`LISTEN` connection takes the connection options of its pool (every option but
the ones that exist for the pool alone) unless it was given `listen_options`,
which replace them whole. Two components given one instance and one connection
string share its handle.
The same function refuses an instance given together with connection
options, a class where an instance belongs, any other type, and a plugin
whose factory returns something that is not a driver, each with a `TypeError`
that names the component (and the plugin) and quotes no option. The broker
refuses a `connection_kwargs` key it sets itself (`listen_options`, and
`listen_probe_timeout` for psqlpy and psycopg), naming the key.

The registry (`core/registry.py`) finds a driver by exact name. A bundled name
(`asyncpg`, `psqlpy`, `psycopg`) resolves from a table inside the package
(`BUNDLED`, which a test keeps equal to the entry points of `pyproject.toml`)
before any entry point is read, so no installed package can replace it. Any
other name loads only the entry point with that name from the
`taskiq_postgresql.drivers` group, and a name two installed packages register
raises `AmbiguousDriverError`; a name nobody registers raises
`UnknownDriverError`, a `LookupError` and a `ValueError` that lists the names
available. A name that differs from a bundled one only by case is refused the
same way, with the bundled spelling in the message and no entry point loaded;
a value that looks like a connection string is refused without being quoted
anywhere in the error. A bundled driver whose extra is missing raises `ImportError`
naming `taskiq-postgresql[<driver>]`. `drivers/__init__.py` exports
`AsyncpgDriver`, `PsqlpyDriver` and `PsycopgDriver`, which a module
`__getattr__` loads through the registry on first use, so importing the
package imports no driver. The migration formats use the same `Registry`, with
the group `taskiq_postgresql.migration_formats`. A plugin runs in the worker
with its full rights: the registry narrows which code a name loads and does
not isolate it.

A driver is the port's `Driver` and nothing else: it holds no table, no
columns and no SQL. Each store sends the statements of the catalog through
it, with the values to bind.

A store holds its handle through `HandleHold` (`core/port/hold.py`), and the
broker's `LISTEN` connection through `ListenHold`, which takes a handle of its
own from the same driver, so the store's pool and the `LISTEN` connection are
released one by one and the last release closes the pool. `MessageStore`
owns the `LISTEN` connection: `listen_start` connects and subscribes, and
returns once the subscription is in effect; `payloads()` yields the payload of
each `NOTIFY` unparsed, as the `str` the server sent, and raises
`DatabaseConnectionError` when the connection is lost; `listen_stop` closes
it. The broker reopens a lost connection by calling `listen_stop()` and then
`listen_start()`, so both must work any number of times. The bundled adapters
check a connection that stayed silent for `health_check_interval` seconds
(psycopg: every `health_check_interval` seconds) by sending the same `LISTEN`
again (`check_listen` in `core/port/health.py`); with no answer within
`query_timeout`, they close the connection and `payloads()` raises
`DatabaseConnectionError`.

The broker sets `query_timeout` on its store (seconds; the other components
use none and wait for as long as it takes). A claim is bounded by it on asyncpg
and psycopg, which can abort one connection: it raises `asyncio.TimeoutError`
when it runs out, at most `ABORT_WAIT` (1 second, `core/port/deadlines.py`)
after `query_timeout`. psqlpy can neither cancel a query on the server nor drop
one pooled connection, so the core rebuilds its pool instead
(`_rebuild_bound` in `core/stores/port_calls.py`). The lend, the query and the
giving back run in a task of their own (`_lend_watched`). The deadline starts
once the connection is lent and ends once the work does, before the
connection is given back, so an answer read in time (a claim's `COMMIT`) is
always delivered. When it runs out, `HandleBase.drop_pool` closes the pool
that lent the connection (`pooled_connection` names it) at once, before the
task is cancelled: a lend that waits on that pool fails, and the stuck
connection is dropped when it comes back, never lent again. The task is left
to end on its own, held in a set until it does, `restore_pool` builds a new
pool, and the call raises `asyncio.TimeoutError`. Two calls that expire
together on one pool rebuild once: the second finds its pool gone already. A
caller cancelled while its query runs drops the pool as well, and the next
lend builds a new one. psqlpy's pool connects only when it lends, so building
it proves nothing about the server: a rebuilt pool stays unproven until it
lends a connection. A failed rebuild, or a failed lend from an unproven pool,
is kept redacted and with no traceback in `HandleBase.pool_failure`, and the
`LISTEN` health check fails while it stands (`notifications(failure=...)`); a
lend that works clears it. On psqlpy, opening a connection is part of the
lend's wait, outside `query_timeout`; its `connect_timeout_sec` bounds it.
Every expiry counts in `PortLink.deadline_expiries`. A third-party driver that
cannot abort and whose handle is not a `HandleBase` keeps no deadline. Only
`fetch_first` and `claim_first` have a deadline; `fetch_rows`, `select_rows`
and `execute_statement` have none on any driver. psqlpy's close returns at
once.

### The driver port

`taskiq_postgresql/core/port/` is what the core needs from a driver, kept
apart from the three drivers. `protocol.py` holds the protocols: a `Driver`
encodes and decodes values by `ParamType` and hands out a `Handle` per
connection source, a `Handle` lends `Connection` objects and builds
`Listener` objects, and `Capabilities` declares what a driver can do (`abort`:
drop one connection without waiting for the server). `handle.py` is the base
every adapter builds on: it counts its holders, resolves the connection source
once, builds the native pool on first use, closes it when the last holder
lets go, and drops and rebuilds it after a query deadline on a driver that
cannot abort (`drop_pool`, `restore_pool`; such an adapter closes a pool at
once in `_terminate_pool`). `deadlines.py` bounds one answer (`bounded` wakes a stuck wait up
with the adapter's `abort`, then gives it `ABORT_WAIT` to end), `health.py`
holds the `LISTEN` health check (`notifications` probes a listener that fell
idle), `errors.py` builds a connection error with neither the connection
string nor its password in it and raises it outside the `except` block that
caught the driver's error (`guarded` for one call, `redacting` for a block),
`codec.py` applies a driver's `encode` and
`decode` by the types of a `Statement`, and `hold.py` holds a handle for a
store and for a listener.

`Listener.receive(*, idle)` yields each payload, and `None` after `idle`
seconds without one, so the health loop lives in the core and not in each
driver. The port is the public contract of a third-party driver:
`core/port/__init__.py` publishes `Driver`, `Handle`, `Connection`, `Listener`,
`Capabilities` and `Row`, with the SQL types they mention, in `__all__`;
`HandleBase`, `DriverBase` and `hold.py` are internal. A driver implements the
protocols, never builds SQL, and registers a factory under the
`taskiq_postgresql.drivers` entry-point group.

The three bundled drivers are adapters of the port: `AsyncpgDriver`
(`drivers/_asyncpg_port.py`), `PsycopgDriver` (`drivers/_psycopg_port.py`) and
`PsqlpyDriver` (`drivers/_psqlpy_port.py`). Their constructors take the options
of the pool, `listen_options` for the connection of a listener (the
pool's connection options when it is not given) and, for psqlpy and psycopg,
`listen_probe_timeout`. The stores send each statement
through `core/stores/port_calls.py` (`fetch_first`, `fetch_rows`,
`execute_statement`, and `claim_first` for the broker's two claims) and run startup through `start_store`. A failed startup
closes what it opened before it raises.

### The three drivers

| | asyncpg (`drivers/_asyncpg_port.py`) | psqlpy (`drivers/_psqlpy_port.py`) | psycopg (`drivers/_psycopg_port.py`) |
|---|---|---|---|
| Pool | `asyncpg.create_pool` | `psqlpy.ConnectionPool` | `psycopg_pool.AsyncConnectionPool` with `AsyncRawCursor`, so `$n` placeholders work |
| JSONB values | dict -> JSON text (`pydantic_core.to_json`) | wrapped in `psqlpy.extra_types.JSONB` (JSON text is parsed first) | dict -> JSON text (`pydantic_core.to_json`) |
| UUID values | `UUID` -> hex text | text -> `uuid.UUID` | `UUID` -> hex text |
| Listen | `asyncpg.connect` + `add_listener` callback into a queue; a termination listener ends the iteration when the connection closes | pool `listener()`; `add_callback` with a no-op registers the channel, `LISTEN <channel>` on the listener's connection subscribes before the listener's `start()` returns (psqlpy sends its own only on the first read), and a task iterates the listener into a queue, then queues the error that ended it | autocommit connection, `LISTEN <channel>`, then `notifies(timeout=health_check_interval)` in rounds, with no notify handler |
| Bounded waits (`query_timeout`) | `pool.acquire(timeout=...)`; `bounded` terminates the connection when a query runs out; a close that runs out aborts the connections (`terminate()`) | the startup `LISTEN`, the LISTEN health check and its close; a query that runs out closes the pool (`_terminate_pool`) and the core builds a new one | `bounded` shuts the connection's socket down, through a duplicate of its descriptor, when a query runs out, and the connection is closed afterwards; `pool.close(timeout=...)` |

The broker is the only place a payload is parsed: `_read_notified_ids` in
`broker.py` reads the message id with `_parse_message_id`. A payload that is
not an integer from 1 to 2147483647, the range of the broker's `id` column,
is logged, cut to its first 64 characters (`_payload_excerpt`) because any
role that can connect can notify the channel, and skipped.

Each adapter shapes a bind by its `ParamType` (`encode_value` and
`decode_value` in `drivers/_params.py` for asyncpg and psycopg,
`encode_psqlpy_value` in `drivers/_psqlpy_port.py`), and `binds` in
`core/port/codec.py` pairs the values with the statement's parameters, so a
count mismatch raises `ValueError` before anything reaches the server.

## SQL

`taskiq_postgresql/core/sql/catalog/` is the one owner of SQL: it builds
every DDL statement, row query, the `pg_notify` call, the `LISTEN` script and
the catalog read, each as a `Statement` or `Script` that declares the type of
its binds and result columns (`statement.py`). `abc/query.py` re-exports the
builders for code that imports them from there. No other module formats SQL,
and a test that reads the source keeps it so. A driver never builds SQL either:
the core hands it a `Statement` or a `Script` and the values to bind.

Values are always bind parameters (`$1`, `$2`, ...). A table or channel name
is checked by `Identifier` (`core/sql/identifier.py`, ADR 0008) when a
component is built, so only a plain, unreserved ASCII name of at most 63 bytes
reaches the SQL, unquoted; PostgreSQL folds it to lower case, and a name with
upper case letters warns. The broker sends its notification as
`SELECT FROM pg_notify($1, $2)` with the channel and the id as binds. The
channel in `LISTEN` is the one name written into a runtime statement besides
the table name, and all three drivers write it folded, so each one receives the
notification, a mixed-case channel included.

### Tables

Created at startup only when the component gets `run_migrations=True`,
with `CREATE TABLE IF NOT EXISTS` and hash indexes. The broker's table then
gets its `channel` and `not_before` columns and a btree index on them from
`AddColumnsQuery` (`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, then `CREATE
INDEX IF NOT EXISTS`), and the result backend's table its `progress` column
and a `result` that accepts `NULL` (`ADD COLUMN IF NOT EXISTS`, then
`DropNotNullQuery`), so a table created by 0.4.x ends up with the same columns
as a new one. The DDL is additive, or relaxes `NOT NULL`
([ADR 0011](adr/0011-steps-may-relax-not-null.md)): nothing is removed or
renamed. The result backend's step 2 is the first step that relaxes a column of
a real table, which is why a reader that does not know about progress breaks on
it; the changelog's upgrade notes give the order (readers first, then
workers). `tests/unit/test_components.py::test_default_schema`
pins the `CREATE TABLE` and hash index DDL below, and
`tests/test_migrations.py::test_add_claim_columns_query_is_the_upgrade_sql` the
added columns and their index.

The startup of a table is one flow, `start_store` in `core/stores/startup.py`
(a component starts it through its store), on one connection its handle lends:
the catalog read, and with `run_migrations` the lock and the DDL in one
transaction. With `run_migrations` it first reads the catalog with the
comparison engine described below (`read_catalog`, then `plan_migration`); if
no migration step is pending, it returns without a lock or DDL, so a role with
only DML privileges can start. Otherwise it takes
`pg_advisory_xact_lock(hashtext('taskiq_postgresql'), hashtext(<table name>))`
(`MigrationLockQuery`) and runs the DDL in that transaction: `CREATE TABLE`,
the hash indexes, then each later step's statements as one script (the added
columns and their index, the `progress` column and the relaxed `result`),
before the commit.
A concurrent startup waits for the commit, and its `IF NOT EXISTS` then finds
the objects. The lock key stays the same across releases, so two versions in a
rolling deploy also wait for each other. Then it logs a warning for each
problem no step fixes, which `IF NOT EXISTS` skipped.

Without `run_migrations`, startup runs the same catalog query on a lent
connection, and no DDL. A missing table or column,
or a problem the components cannot work with, raises `SchemaNotReadyError`,
which names the table, the steps, the missing columns and indexes, and, when
a step is what is missing, the commands that run it (`HOW_TO_MIGRATE`); a
missing index, or an index no step can fix, is logged as a warning. The flow
describes the table from the component's own declaration and its kind
(`table_schema(component)`).

`taskiq_postgresql/migrations.py` describes each table twice, from the same
builders: as columns and indexes (`TableSchema`), and as the ordered
statements startup runs (`MigrationStep`: step 1 is `CREATE TABLE` and
its indexes; step 2 and later come from the declaration's ordered list of
`DeclaredStep`: on the broker's table the added columns and their index, on the
result backend's two steps (the `progress` column and the relaxed `result`,
then the `updated_at` column and its index), and none on the scheduler's). One
catalog function, `declared_step_statements`, builds each step's statements for
both. `taskiq postgresql generate` (`cli.py`) renders the steps as a script for
another migration tool, with the same advisory lock and, by default, a `SET
LOCAL lock_timeout` first, so that a run against a live database fails instead
of queueing behind open transactions. `taskiq postgresql migrate` runs the
migration of `run_migrations=True` once. `taskiq postgresql plan` and `check`
read one database's catalog, in one `SELECT` that also returns
`current_database()` and `current_schemas(false)`, through the schema store of
a component (or a throwaway catalog driver with `--component`;
`read_database`): `plan` prints `MigrationPlan.render_sql` with a comment
naming that database, or hands the tables cut down to their
pending steps (`MigrationPlan.pending_schemas`) to another format, and the same
comment, as the file's first line, to any format that declares a keyword-only
`comments` parameter (`inspect.signature`), whichever package registers it;
`check` reports, exits with 3 for a missing table or column and 4 for a
problem, and prints JSON with `--json`. The database name and `search_path`
come from the server, so the comment writes them escaped (`repr`) when they
hold a line break or an encoding declaration (PEP 263, which Python reads on
the first two lines of a file), with `:` and `=` escaped in the latter. `plan`
lets the format refuse its options before it connects, by rendering no table,
and refuses the alembic format's `downgrade=drop` when a pending step's table
already exists, since the revision would drop a table it did not create. It
tells the alembic format by the callable `load_format` returns, not by the
name given to `--format`.

`taskiq postgresql cleanup` (`cli_cleanup.py`) deletes the results a result
backend has not written for `result_ttl`. It reaches each result backend's `ResultStore`
through `result_store`, not through `backend.cleanup()`, because it prints a
stderr line when another session held the cleanup lock (the exit status is 0
either way) and `backend.cleanup()` returns only a count: `ResultStore.cleanup_run`
returns a `CleanupRun` (the count and whether the lock was held), and `ResultStore.cleanup` returns its count, as
before. It does not start the backend, so it starts no timer and runs no DDL.
`--dry-run` counts the due rows with `CleanupCountQuery`, with no lock.
`--pg-cron SCHEDULE` connects to nothing: it prints the `cron.schedule` call
that `cleanup_cron_script` builds (`cron.schedule_in_database` with
`--database`), and refuses a backend whose built-in timer would run. The
`pg_cron` extension is never required, created or probed.

A format that writes a migration file of another tool starts from one
pipeline in `migrations.py`: `render_steps` refuses a comment `check_comment`
refuses (a line break, a NUL, an encoding declaration), an option the format
does not take, and a table name `check_plain_identifier` refuses, then lays out
each step of each table as a `RenderedStep`, whose own checks refuse an
unknown kind and a step number that is not a positive `int`. A `RenderedStep`
holds the step's comment lines and its statements, from `step_statements`: the
advisory lock and the step's SQL inside `scoped_lock_timeout`, which keeps the
transaction's `lock_timeout`, sets its own with `SET LOCAL`, and restores the
kept value in its last statement. The `alembic` and `django` formats keep only
their file template and how they write a statement.
An error raised while a driver reads or connects with a connection string
reaches `_fail` tagged with that string: the message leaves out the string and
its password, and when the driver could not read the string at all (asyncpg's
`ValueError`, psqlpy's `ConnectionPoolBuildError`), the driver's message too,
since it can quote any part of the string.
`tests/test_migration_script.py` checks that the
steps are the statements the stores run at startup and that the
script builds the catalog startup builds.

The same module compares a database with that description. Each step also names
what it creates (`MigrationStep.objects`, a `StepObjects`: whether it creates
the table, its columns, its indexes). `catalog_query` is one read-only `SELECT`
with the names written in as literals, so every driver runs it as it is; it
resolves each table and index name with `to_regclass` and returns, as one JSON
text value, the relation's kind and columns (`pg_attribute`, with
`format_type`) and, per index name, whether it is an index of that table,
`indisvalid`, its access method, columns, uniqueness and predicate, and, beside
the columns, which of them are `NOT NULL` (`attnotnull`).
`CatalogState.from_json` reads it, and `plan_migration` compares it with the
steps: a step whose table, column or index is absent is pending (`required`
when the table or a column is missing, `advisory` when only an index is), and
since every statement is `IF NOT EXISTS`, running the whole step again
completes it. A step that makes columns nullable names them in
`StepObjects.nullable_columns`; it is pending, and `required`, while one of
them exists and is still `NOT NULL` (`PendingStep.not_null_columns`). A column
the table lacks is reported by the earlier step that adds it, and the step that
relaxes it is pending in the same run; when `CREATE TABLE` created the column,
the report is a `missing_column` problem instead. `TableSchema` refuses a step
that makes nullable a column its final description lacks or has `NOT NULL`, or
that no earlier step adds. What `IF NOT EXISTS` would skip becomes a
`SchemaProblem` instead, never DDL: a name another relation took, an index on
another table, an invalid index, an index of another shape, a column of another
type, or a missing column that only a step's `CREATE TABLE` creates, which
skips a table that exists. A released step never changes;
`tests/golden/migration_steps.sql` pins them.

`contrib/alembic.py` puts that engine into Alembic's autogenerate. Importing it
registers `compare_taskiq_steps` as a schema comparator that runs after
Alembic's own. It finds the descriptions `taskiq_metadata` and
`add_taskiq_tables` (`contrib/sqlalchemy.py`) leave in `MetaData.info`, runs
`catalog_query` on autogenerate's connection, and calls `plan_migration`. It
removes the `create_table`, `add_column` and `create_index` operations Alembic
proposed for objects of the pending steps, keeps every other operation (a type
change still shows), and adds one `TaskiqStepOp` per pending step; problems
become warnings in the log. A `TaskiqStepOp` renders as `op.execute(...)` calls
holding the step's SQL, so a revision runs the statements `run_migrations=True`
runs without importing the package; its downgrade does nothing, since no step
removes or renames anything and putting `NOT NULL` back would fail on a row
that holds a `NULL` (`downgrade=drop` drops the tables in `generate`, and
`plan` refuses it when a step is pending on an existing table; nothing puts
`NOT NULL` back). When autogenerate also proposes an `alter_column` whose only
change makes a column of a pending step nullable, it removes that one too: the
step runs the statement. Unless configured to `0`, each step keeps the
transaction's `lock_timeout`, sets its own (`SET LOCAL`) before it takes the
same advisory lock, and ends by giving Alembic's transaction back the kept
value, so the user's own migrations in that transaction keep theirs; the step
is laid out as a `RenderedStep`, as the `alembic` format lays out its steps.
`upgrade_taskiq_tables` runs the same steps, up to a given step number, from a
hand-written revision (`step_statements(..., through=N)`), and `alembic check`
fails while a step is missing because `TaskiqStepOp` is an upgrade operation.

`contrib/django/` is a Django app (label `taskiq_postgresql`) with
migrations and no models. Migration `0001` holds `RunTaskiqStep(1)` and each
later one a `RunTaskiqStep(N, kind=...)` (`operations.py`): `0002` the broker's
step 2, `0003` the result backend's step 2 and `0004` its step 3. When
`migrate` applies one, the operation reads `TASKIQ_POSTGRESQL_TARGETS`
(`conf.py`: `module:object` paths and dicts given to `table_schema`, all
resolved by `collect_schemas`, which describes each table once) and
`TASKIQ_POSTGRESQL_LOCK_TIMEOUT`, and runs `step_statements(..., step=N,
kind=kind)` for the configured tables of its kind (every table for step 1)
through the schema editor, one statement at a time and without parameters, in
the migration's transaction: the advisory locks in name order and the steps'
statements, bounded as the Alembic steps are. So `sqlmigrate` shows the SQL, a
router's `allow_migrate` decides as for any operation, a database that is not
PostgreSQL raises `NotSupportedError`, and the reverse runs nothing. Missing or
empty targets, and a table name that is not a plain SQL identifier, raise
`ImproperlyConfigured` before any statement runs; the app's `ready()` registers
a system check (`taskiq_postgresql.E001`, `E002`) that reads the settings, and
the names of the dicts, without importing the paths (`parse_target` only checks
their form). Because the migrations are static and read the settings when they
run, a step added by a release needs a new migration file, one per step and
kind of table, because step 2 of the broker's table and step 2 of the result
backend's are two steps (`RunTaskiqStep(number, kind=...)` runs one of them
through `step_statements(..., kind=...)`); `tests/test_contrib_django.py` pins
one migration per step and kind.
`contrib/django_format.py` is the `django` migration format: one
`migrations.RunSQL` per step and table with the SQL written out, so the file
imports only Django, `RunSQL.noop` as reverse, and the option `dependencies`
checked against `app_label.migration_name` before it is written. It imports no
Django itself, so `generate --format django` works without the extra.

| Table | Columns | Indexes |
|---|---|---|
| `taskiq_messages` | `id SERIAL` (PK), `task_id` (type from `field_for_task_id`), `task_name VARCHAR`, `message BYTEA`, `labels JSONB`, `created_at`; added: `channel VARCHAR`, `not_before TIMESTAMP WITH TIME ZONE` | hash on `id`; added: btree `taskiq_messages_not_before_idx` on `(channel, not_before, id)` |
| `taskiq_results` | `task_id` (PK, type from `field_for_task_id`), `result BYTEA` (nullable), `created_at`; added: `progress BYTEA` (nullable), `updated_at TIMESTAMP WITH TIME ZONE` | hash on `task_id`; added: btree `taskiq_results_updated_at_idx` on `(updated_at)` |
| `taskiq_schedulers` | `id UUID` (PK), `task_name VARCHAR(100)`, `schedule JSONB`, `updated_at`, `created_at` | hash on `id` and on `task_name` |

All columns but the broker's `channel` and the result backend's `result` and
`progress` are `NOT NULL`; `created_at`, `updated_at` and `not_before` default
to `NOW()`. The results table's `updated_at` is renewed by every upsert (the
`SET` of both lists it), so it is the time of the last write; `result_ttl` and
`cleanup()` delete by it, and the btree index on it serves the cleanup.
`register_cleanup` schedules `cleanup()` as a taskiq task that
`LabelScheduleSource` reads. A row that existed before step 3 got the time the
step ran. A row stored by 0.4.x has
no `channel`. A row of the results table holds a result, a progress report or
both, each written by its own upsert; only a row with `result IS NOT NULL` is a
ready result. `progress` is UTF-8 JSON (`TaskProgress.model_dump_json()`),
whatever the backend's `serializer` is, and `keep_results=False` deletes the
row, progress included, when a result is read.

### Queries by operation

| Operation | Builder | SQL shape |
|---|---|---|
| `PostgresqlBroker.kick` | `InsertQuery` | `INSERT ... (..., channel, not_before) VALUES ($1, ..., $5, NOW() + make_interval(secs => $6::double precision)) RETURNING id`, then `NOTIFY` when the message is due at once |
| `PostgresqlBroker.listen`, sweep | `ClaimDueQuery`, run by `claim_first` | `DELETE FROM ... WHERE id = (SELECT id ... WHERE channel = $1 AND not_before <= NOW() ORDER BY not_before, id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING message` |
| `PostgresqlBroker.listen`, notified id | `ClaimByIdQuery`, run by `claim_first` | `DELETE FROM ... WHERE id = $2 AND not_before <= NOW() AND (channel = $1 OR channel IS NULL) RETURNING message` |
| `PostgresqlResultBackend.set_result` | `InsertOrUpdateQuery` | `INSERT ... ON CONFLICT (task_id) DO UPDATE SET result = EXCLUDED.result, updated_at = EXCLUDED.updated_at` |
| `is_result_ready` | `ExistsQuery` | `SELECT 1 FROM ... WHERE task_id = $1 AND result IS NOT NULL` |
| `get_result` | `SelectQuery`, then `DeleteQuery` unless `keep_results` | `SELECT result ... WHERE task_id = $1 AND result IS NOT NULL`; a row without a result raises `ResultIsMissingError` before any `DELETE` |
| `set_progress` (nothing when `store_progress` is `False`) | `InsertOrUpdateQuery` | `INSERT (task_id, progress) ... ON CONFLICT (task_id) DO UPDATE SET progress = EXCLUDED.progress, updated_at = EXCLUDED.updated_at` |
| `PostgresqlResultBackend.cleanup`, the timer `startup()` starts with `result_ttl`, the task `register_cleanup` registers, and `taskiq postgresql cleanup` | `CleanupQuery`, run by `fetch_first`, repeated while a batch is full | `WITH gate AS (SELECT pg_try_advisory_xact_lock(hashtext($1), hashtext($2)) AS taken), doomed AS (SELECT task_id ... WHERE (SELECT taken FROM gate) AND updated_at < NOW() - make_interval(secs => $3) ORDER BY updated_at LIMIT $4 FOR UPDATE SKIP LOCKED), deleted AS (DELETE ... WHERE task_id IN (SELECT task_id FROM doomed) RETURNING 1) SELECT taken, count(deleted)`; `$1` is the namespace `taskiq_postgresql.cleanup` and `$2` the folded table name, so one process at a time runs a batch against a table; the same template renders `cleanup_script` for `--pg-cron`, with the same values as literals and one batch per `pg_cron` run |
| `taskiq postgresql cleanup --dry-run` | `CleanupCountQuery`, run by `fetch_first` | `SELECT count(*) AS due ... WHERE updated_at < NOW() - make_interval(secs => $1::double precision)`; no lock, no `DELETE` |
| `get_progress` | `SelectQuery` | `SELECT progress ... WHERE task_id = $1`; `None` without a row or with a `NULL` |
| `delete_by_date` | `DeleteByDateQuery` | `DELETE ... WHERE created_at >= $1 AND ($2::... IS NULL OR created_at <= $2)`, so a `NULL` `to_date` means no upper bound |
| `PostgresqlSchedulerSource.get_schedules` | `SelectQuery` | `SELECT id, schedule FROM ...` |
| `add_schedule` | `InsertQuery` | `INSERT (id, task_name, schedule) ...` |
| `delete_schedule`, `post_send` (one-off schedules) | `DeleteQuery` | `DELETE ... WHERE id = $1` |

## LISTEN/NOTIFY flow

```mermaid
sequenceDiagram
    participant P as Producer (kick)
    participant DB as PostgreSQL
    participant W1 as Worker 1 (listen)
    participant W2 as Worker 2 (listen)
    P->>DB: INSERT row with channel and not_before, RETURNING id
    P->>DB: NOTIFY channel, 'id' (only when due at once)
    DB-->>W1: notification('id')
    DB-->>W2: notification('id')
    W1->>DB: DELETE ... WHERE id = $2 AND due RETURNING message
    DB-->>W1: row (claimed)
    W2->>DB: DELETE ... WHERE id = $2 AND due RETURNING message
    DB-->>W2: no row (skip)
    loop on start, then every poll_interval
        W1->>DB: DELETE the oldest due row of the channel, SKIP LOCKED
    end
```

1. `kick` inserts the message with the broker's channel and `not_before`, which
   the server computes as `NOW()` plus the `delay` label. Only a message due at
   once gets a `NOTIFY` with the new row id; a delayed one waits in the table
   for a sweep, so its delivery does not depend on the producer's process. A
   failed `NOTIFY` is logged as a warning, and the sweep delivers the message.
2. `listen()` starts two tasks: one reads the store's `LISTEN` connection
   (`payloads`), queues the id the
   broker parses from each payload and reopens the connection when it is lost
   (`_queue_notified_ids`); the other waits for `shutdown()` and then wakes
   the loop up (`_end_on_shutdown`). The loop of `listen()` itself claims a
   notified id at once (`ClaimByIdQuery`), and sweeps the channel for due
   messages (`ClaimDueQuery`) when it starts and then every `poll_interval`
   seconds, however many notifications arrive in between.
3. Each claim is one `DELETE ... RETURNING`; PostgreSQL gives the row to one
   worker, and the others get no row and move on. The `DELETE` runs in a
   transaction that commits once the row is read (`claim_first`); the whole
   transaction is bounded by `query_timeout`, so a claim given up before its
   `COMMIT` aborts the connection (asyncpg, psycopg) or closes the pool that
   lent it (psqlpy), the server rolls the `DELETE` back, and the row stays for
   the next claim. The message is yielded
   as an `AckableMessage` whose `ack` is a no-op, because the row is already
   gone.
4. When reading `LISTEN` ends or fails (the connection was lost, or failed
   its health check), `listen()` logs a warning, keeps delivering by the sweep
   and reopens the connection through the store's `listen_stop()` and
   `listen_start()` (`_reopen_listen`). The wait before an attempt is drawn
   between half and all of a ceiling that starts at 0.5 s and doubles after
   each failed attempt, up to 30 s (`_ReopenWaits`); a reopened connection
   that drops within 30 s counts as one more failure. Each failed attempt logs
   a warning, a reopened connection an INFO line.
5. `shutdown()` sets an `Event` that ends `listen()` and cancels the tasks
   that read `LISTEN`, so neither the sweep nor a reopen brings back what it
   closes. It closes the store's pool and the `LISTEN` connection side by side, each bounded by twice
   `query_timeout`, so a silent pool and a silent `LISTEN` connection cost one
   wait, not two.

## Error handling

`taskiq_postgresql/exceptions.py` defines `DatabaseConnectionError`,
`ResultIsMissingError` and `SchemaNotReadyError`, all subclasses of
`BaseTaskiqAsyncpgError`, and `UnknownDriverError` and `AmbiguousDriverError`,
two `LookupError` of the registry.

- `SchemaNotReadyError`: `startup()` without `run_migrations` found the table,
  or a column a migration step adds, missing, or a problem the component
  cannot work with; it carries `table`, `pending` and `problems`. The startup
  raises it after leaving its connection block, so psqlpy and psycopg do not
  wrap it in `DatabaseConnectionError`.

- `DatabaseConnectionError`:
  - `MessageStore.listen_start` raises it when the `LISTEN` connection
    cannot start, so `PostgresqlBroker.startup()` fails with it;
  - asyncpg raises it when the pool cannot be created;
  - psqlpy and psycopg raise it for any error while a pooled connection is
    held, query errors included, because their `connection()` context wraps
    the whole block (psycopg lets `asyncio.TimeoutError` through);
  - `payloads()` raises it when its connection fails the health check, and
    psqlpy's when the server ends the connection;
  - a component built with a callable DSN raises it when used before
    `startup()`, since its store has no connection string yet.
- `ResultIsMissingError`: `get_result` finds no result for the task id: no
  row, or a row that holds only progress.
- `asyncio.TimeoutError`: a claim got no answer within `query_timeout`, on
  any bundled driver; asyncpg's `connection()` found no free pooled
  connection within it, so `kick()` raises it when the pool stays exhausted.
- `TypeError`: a component is built without a usable DSN, or its DSN
  callable returns no usable DSN at `startup()`, or `driver=` is a driver
  instance given together with connection options, a class or another type.
- `UnknownDriverError` (also a `ValueError`): `driver=` is a name no installed
  package registers. `AmbiguousDriverError`: several packages register it.
- `ValueError`: a column/value count mismatch, an
  upsert without update columns, a `delay` label that is not a finite number
  of seconds, or a `poll_interval`, `health_check_interval` or
  `query_timeout` that is not one above zero.
- `PostgresqlBroker.listen` logs a failed claim, a claim with no answer within
  `query_timeout` as one error line without a traceback, and tries again at
  the next sweep; when reading `LISTEN` fails, it logs a warning, keeps
  delivering by the sweep and reopens the connection.
