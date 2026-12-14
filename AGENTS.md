# AGENTS.md

Guide for coding agents (and humans) working on this repository. `CLAUDE.md`
imports this file, so every tool reads the same rules. Contributor-facing
detail lives in [`.github/CONTRIBUTING.md`](.github/CONTRIBUTING.md); design
lives in [`docs/architecture.md`](docs/architecture.md) and
[`docs/adr/`](docs/adr/).

## What this is

`taskiq-postgresql` is a PostgreSQL integration for
[taskiq](https://github.com/taskiq-python/taskiq), published on PyPI. It ships
three components: a broker (`PostgresqlBroker`), a result backend
(`PostgresqlResultBackend`) and a schedule source
(`PostgresqlSchedulerSource`). Each one runs on any of three drivers, installed
as extras (`AsyncpgDriver`, `PsqlpyDriver` and `PsycopgDriver`), and takes its driver by name or as an instance.

## Layout

| Path | What it holds |
|---|---|
| `taskiq_postgresql/broker.py` | Broker: INSERT, plus `NOTIFY` when due at once, on kick; `LISTEN` and a periodic sweep, each claiming with `DELETE ... RETURNING`, on listen; reopens a lost `LISTEN` connection |
| `taskiq_postgresql/result_backend.py` | Result backend: upsert, select, delete of serialized results (pickle by default), set and get of task progress (JSON, in its own column of the result row), and deletion of the results older than `result_ttl`, by a timer `startup()` starts or by `cleanup()` |
| `taskiq_postgresql/cleanup.py` | `register_cleanup`: the result cleanup as a taskiq task with a `schedule` label for `LabelScheduleSource`; refuses a backend without `result_ttl` or with `cleanup_interval` set, and a `cron` or `cron_offset` the scheduler cannot use. Its tests are `tests/unit/test_register_cleanup.py` and `tests/test_register_cleanup.py` |
| `taskiq_postgresql/scheduler_source.py` | Schedule source: schedules stored as JSONB |
| `taskiq_postgresql/core/sql/` | The SQL core. `identifier.py`: `Identifier` (the rule for a table or channel name, with its fold and its warning), `derived_names` and `check_table_names` (the derived names of a table, and the refusal of a clash) and `RESERVED_WORDS`; `statement.py`: `Statement` and `Script` (SQL text with the `ParamType` of each bind and result column); `catalog/` (a package: `base.py`, `columns.py`, `ddl.py` (with `DeclaredStep`, one migration step after `CREATE TABLE`, and the one function that turns it into statements), `rows.py`, `locks.py`, `introspection.py`, `cron.py`): every DDL statement, row query, the `pg_notify` statement, the `LISTEN` script and the catalog read, as builders over checked names; the result cleanup's `Script` (`cleanup_script`, from the template `CleanupQuery` binds) and its `cron.schedule`, `cron.schedule_in_database` and `cron.unschedule` scripts in `cron.py`, with `script_lines`, the one place a script gets its `;` terminator for a file; `check_table_objects` is the derived-name check callers use (it reads a table's declaration into `check_table_names`) |
| `taskiq_postgresql/abc/query.py` | Re-exports the catalog's builders, for code that imports them from there |
| `taskiq_postgresql/migrations.py` | The tables described as columns and indexes (`TableSchema`) and as the ordered statements startup runs (`MigrationStep`, whose `objects` name what each step creates), built from a `TableDeclaration` by `declared_schema` and the catalog's builders; `render_sql`, `migration_statements`, `step_statements` (steps inside a tool's own transaction, their lock waits bounded by `scoped_lock_timeout`) and the migration formats registered under the `taskiq_postgresql.migration_formats` entry-point group, with the pipeline the file formats share (`render_steps` lays out each step as a `RenderedStep` after `check_comment`, `check_plain_identifier` and the option check) and `collect_schemas` and `parse_target` for targets; the comparison engine: `catalog_query` (one read-only catalog query, which `read_catalog` runs and reads), `CatalogState`, `plan_migration` (a `MigrationPlan` of `PendingStep` and `SchemaProblem`) |
| `taskiq_postgresql/contrib/sqlalchemy.py`, `contrib/sqlmodel.py` | Extras `sqlalchemy` and `sqlmodel`: `add_taskiq_tables` and `taskiq_metadata` build SQLAlchemy `Table` objects from `TableSchema` and record the descriptions under `MetaData.info[METADATA_INFO_KEY]` |
| `taskiq_postgresql/contrib/alembic.py` | Extra `alembic`: the autogenerate comparator `compare_taskiq_steps` (registered on import) and its `TaskiqStepOp`/`TaskiqStepNoopOp`, `upgrade_taskiq_tables` for hand-written revisions, `exclude_taskiq_tables` and the `alembic` migration format (`alembic_format`); each step bounds its own lock waits (`LOCK_TIMEOUT_OPTION`) |
| `taskiq_postgresql/contrib/django/` | Extra `django`: the app `taskiq_postgresql.contrib.django` (label `taskiq_postgresql`, no models) whose `migrations/` hold one `RunTaskiqStep` per migration step (`operations.py`), the settings `TASKIQ_POSTGRESQL_TARGETS` and `TASKIQ_POSTGRESQL_LOCK_TIMEOUT` and their system check (`conf.py`); a new step needs a new migration file, one per step and kind (`RunTaskiqStep(number, kind=...)`: step 2 of the broker and step 2 of the result backend are two steps) |
| `taskiq_postgresql/contrib/django_format.py` | The `django` migration format (`django_format`), which imports no Django, so `generate --format django` needs no extra |
| `taskiq_postgresql/cli.py` | `taskiq postgresql generate` (prints a migration script), `migrate` (creates the tables once), `plan` (prints the SQL one database still lacks) and `check` (reports it, exit 3 or 4), a `taskiq_cli` entry point; it also holds the dispatch and the helpers every command shares, and loads `cli_cleanup.py` when it builds its parser |
| `taskiq_postgresql/cli_cleanup.py` | `taskiq postgresql cleanup`: deletes the results older than `result_ttl` of each result backend the TARGETs bring, through its `ResultStore` (`bound` binds the store to the connection string and closes it, also on an error); `--dry-run` counts; `--pg-cron SCHEDULE [--job-name NAME] [--database NAME]` prints one `cron.schedule` call per result backend, or `cron.schedule_in_database` with `--database`, connects nowhere, refuses a backend whose built-in timer would run, and refuses `--job-name` and `--database` for more than one backend; it warns when `--older-than` is below `result_ttl`, and names on stderr a result backend left out because its table repeats with another connection string; exit 0 also when another session holds the cleanup lock. Its module-level imports are the standard library and `cli.py`, as `cli.py`'s are |
| `taskiq_postgresql/core/registry.py` | The plugin registry: `Registry` loads a driver or a migration format by exact name (`load`) and lists the names (`names`) without loading any; `BUNDLED` maps the bundled names of each entry-point group (`taskiq_postgresql.drivers`: `asyncpg`, `psqlpy`, `psycopg`; `taskiq_postgresql.migration_formats`: `sql`, `alembic`, `django`) to `module:attribute`, and a bundled name resolves from it before any entry point is read; any other name loads only the entry point of that exact name, and a name two packages register is an `AmbiguousDriverError` for a driver and an `AmbiguousMigrationFormatError` for a migration format; `driver_registry()` builds the drivers' registry. Imports no driver and no `migrations` at module level. Its tests are `tests/unit/test_registry.py` and `tests/test_migration_formats.py` |
| `taskiq_postgresql/core/port/` | The driver port, the public contract of a third-party driver (`__init__.py` publishes the protocols and the SQL types they mention in `__all__`): what the core needs from a driver. `protocol.py`: `Driver` (encodes and decodes values by `ParamType`, makes handles), `Handle` (lends `Connection` objects, builds `Listener` objects), `Connection`, `Listener` (`receive(*, idle)` yields a payload, or `None` when idle) and `Capabilities` (`abort`); `handle.py`: `HandleBase` and `DriverBase`, the internal base every bundled adapter builds on (counts holders, resolves the connection source once, builds the native pool on first use, closes it when the last holder lets go, drops it at once and builds it again after a query deadline on a driver that cannot abort: `pooled_connection`, `drop_pool`, `restore_pool`, `generation`, `pool_failure`), and `LoopLock`, the lock of the running loop; `hold.py`: `HandleHold` (the handle a store holds) and `ListenHold` (the handle and the listener of a `LISTEN` connection, each holding a handle of its own), internal; `deadlines.py`: `bounded` (wakes a stuck wait up with the adapter's `abort`, then gives it `ABORT_WAIT`, 1 s) and the `_give_up` it runs; `health.py`: the `LISTEN` health check (`check_listen`, `notifications`, which also fails while a rebuild of the pool has failed); `errors.py`: `connection_error`, a connection error with neither the DSN nor its password, raised by `guarded` (one call of the driver) or `redacting` (a block), and the messages the adapters share; `codec.py`: `binds` and `rows` apply a driver's `encode` and `decode` by the types of a `Statement`. Nothing there imports a driver at module level |
| `taskiq_postgresql/drivers/` | The bundled drivers, one adapter of the port per module: `_asyncpg_port.py`, `_psycopg_port.py` and `_psqlpy_port.py` define `AsyncpgDriver`, `PsycopgDriver` and `PsqlpyDriver`, whose constructors take the options of the pool and of the `LISTEN` connection (`listen_options`, which defaults to the pool's connection options: every option but the ones that exist for the pool alone, named in a constant of each adapter) and, for psqlpy and psycopg, `listen_probe_timeout` (30 s by default); `__init__.py` exports the three classes, loaded through the registry when first asked for (`__getattr__`, so importing one without its extra raises the `ImportError` that names the extra); `_params.py` (bind parameters, and `DefaultCodec` of asyncpg and psycopg), `_asyncpg.py` (the two asyncpg functions the adapter calls to reach a server, which tests replace) and `_json.py` are shared |
| `taskiq_postgresql/core/stores/` | The layer between a component and its driver: a component calls only its store, and the store sends statements through the port. `declaration.py`: `TableDeclaration` (what a component declares of its table, with the steps after `CREATE TABLE` as an ordered list, `steps`); `schema.py`: `resolve_driver` (a name goes to the registry and its factory gets the component's options; an instance is used as it is, and the same function refuses an instance given with connection options, a class, any other type and a plugin factory that returns no driver), `SchemaStore` (binds, starts, migrates and closes the driver; `TableStore` is the base the three data stores share, and its `bound` binds a store to a connection string for a block and closes it after, also on an error; `schema_store` is how the CLI and `migrations.py` reach it) and `read_database`; `startup.py`: `start_store` (the one startup flow, on the port); `port_calls.py`: `PortLink` (the driver, the connection string and the handle a component holds, and `deadline_expiries`), `fetch_first` (one statement on the port: lend a connection, encode, run, decode, bounded by `query_timeout`: with `bounded` and the adapter's `abort`, or, for a driver that cannot abort, by `_rebuild_bound`, which closes the pool at once and builds a new one), `fetch_rows`, `select_rows` and `execute_statement` (the same, with no deadline on any driver), and `claim_first` (a claim in a transaction that commits only once its row is read, the whole transaction bounded as `fetch_first` is, so a claim given up before `COMMIT` is rolled back); `messages.py`: `MessageStore` (insert, NOTIFY, the two claims, and the `LISTEN` connection: `listen_start`, `listen_stop`, `payloads`); `results.py`: `ResultStore` (set, exists, get, set and get progress, delete, delete by date, the cleanup: `cleanup_run` returns a `CleanupRun`, `cleanup` its count, `count_older` counts the due rows, `cron_script` renders the `pg_cron` call) and `result_store`, how the CLI reaches it; `schedules.py`: `ScheduleStore` (rows, add, delete). The store and the broker's listener each hold a handle of the one driver, and the last one to let go closes its pool. A failed `SchemaStore.start` closes the driver before it raises. No module there imports a driver or `migrations` at module level |
| `taskiq_postgresql/utils/` | DSN helpers (`dsn.py`), duration helpers and optional-import checks (`libs_available.py`, which the CLI uses to pick the driver that reads a catalog) |
| `tests/` | Integration tests against a real PostgreSQL |
| `tests/conftest.py`, `tests/helpers.py` | Fixtures (`postgresql_dsn`, drivers, teardown, `django_configured` and `django_db`, which import Django only when a test asks) and shared helpers: teardown, scratch databases, DSN and port utilities, the 0.4.x broker table, the expected bounded statements, catalogs and plans |
| `tests/django_support.py` | Django for the tests: `settings.configure()` without pytest-django, the default database pointed at a test's own, `migrate` and the app's recorded migrations |
| `tests/test_readme_examples.py` | Runs the README's examples (the quickstart on each driver, with the instance swapped for the driver's class) and checks its tables and its sentences about the drivers; the cleanup section's `taskiq postgresql cleanup` lines are read by the real parser, and its `pg_cron` SQL blocks are compared with what the command prints |
| `tests/test_port_conformance.py`, `tests/test_port_listener.py` | What every adapter of the port must do, on a real PostgreSQL and once per driver: lend, bind and decode, abort, deadlines, the redaction of connection errors, and, in the second module, the listener; a test skips only for a declared capability (`capabilities.abort`), never for a driver's name |
| `tests/test_path_characterization.py`, `tests/test_bind_error_types.py`, `tests/test_claim_deadline.py`, `tests/test_claim_rollback.py`, `tests/unit/test_pool_rebuild.py` | Every data operation of the three components with the literal values it returns, on each driver; the type of the error a value no driver can bind raises; a claim that gets no answer ends within `query_timeout` (plus `ABORT_WAIT` on a driver that can abort), on each driver, and a claim given up before its `COMMIT` leaves the row for the next claim, while its stuck connection is not lent again; the rebuild of the pool without a database (one rebuild for two expiries, the lend's wait and the giving back outside the deadline, the pool that lent is the one dropped, a cancelled caller, the tasks left to end, a failed rebuild or lend from an unproven pool and the health check) |
| `tests/test_startup_cleanup.py` | A failed startup leaves no pool, no `LISTEN` connection and no task, and a process whose startup fails still exits, once per driver |
| `tests/test_listen_recovery.py`, `tests/silent_proxy.py` | Lost and silent connections (reopening `LISTEN`, bounded waits), through a TCP proxy that makes a connection go silent, refuse or drop |
| `tests/unit/` | Tests that need no database (SQL text, parameter shaping, wiring); `test_identifier.py`, `test_statement.py` and `test_catalog.py` cover the core/sql modules, `test_sql_source.py` fails on a `Statement` or `Script` built, or a string that starts with an upper-case SQL command word (`SELECT`, `CREATE`, `SET` ...), outside `core/sql/`, and a `# noqa: S608` written outside `core/sql/catalog/`; lower-case DML is ruff's S608, not that test's; `test_component_driver_calls.py` pins the driver calls each component makes (a recording driver), and `test_store_layering.py` fails when a component, `cli.py` or `migrations.py` reaches `.driver` outside the components' `driver` property, and when a module of a removed driver base is importable |
| `tests/test_sql_catalog.py`, `tests/test_components_names.py` | The catalog's declared types and names against a real server; the name rule, the warning and the NOTIFY of a mixed-case channel through each component |
| `tests/test_migration_plan.py`, `tests/golden/migration_steps.sql` | The comparison engine against real catalogs, and the released steps, which must never change |
| `tests/relax_schema.py`, `tests/unit/test_migration_relax.py`, `tests/unit/test_alembic_relax.py` | Test-only tables whose steps relax `NOT NULL` (the result backend's step 2 is the one real step that does), and the engine's and the Alembic comparator's handling of them without a database |
| `tests/test_result_progress.py`, `tests/test_result_progress_migration.py` | Task progress in the result row on each driver (round trip, per-column upserts, a progress-only row, `keep_results`, JSON on disk), and step 2 of the results table on a table made by step 1 (startup, the step run twice, the check without `run_migrations`) |
| `tests/test_result_ttl.py`, `tests/unit/test_result_ttl.py` | Deleting results older than `result_ttl` on each driver (the clock every write renews, the batches, the lock held by another session or on another table, the timer and `shutdown`), and the constructor checks without a database |
| `tests/unit/test_cleanup_script.py`, `tests/unit/test_cleanup_cron.py`, `tests/unit/test_cli_cleanup.py` | The cleanup without a database: the script and the statement from one template and the checks of the values it writes, the `pg_cron` wrappers (the job name, the schedule, the database, the quoting of the command), and `taskiq postgresql cleanup` in process, with its usage errors, its exit status and a `--pg-cron` that connects nowhere |
| `tests/test_cleanup_script.py`, `tests/test_cli_cleanup.py` | The cleanup on a real PostgreSQL, once per driver: the script deletes what the statement does, and a test `cron.schedule` and `cron.schedule_in_database` receive exactly the script (this is not `pg_cron`, which no test runs); the command deletes, counts with `--dry-run`, warns, stops on a held lock with exit 0, closes its pool and fails with 1 before step 3 |
| `tests/unit/test_port_handle.py`, `test_port_codec.py`, `test_port_deadlines.py`, `test_port_errors.py`, `test_port_health.py`, `test_port_imports.py`, `test_psycopg_port.py`, `test_psqlpy_port.py` (all under `tests/unit/`) | The core port without a database: the handle's holders, sources and closing, the codec, the deadlines, the errors, the health check, and that `core/port/` imports no driver; the two adapters' own options |
| `tests/unit/test_port_hold.py`, `test_listen_hold.py`, `test_psycopg_listen_hold.py`, `test_psqlpy_listen_hold.py`, `port_stands.py`, `test_port_public.py` | The handle a store holds and the `LISTEN` hold, on a stand-in of each driver's pool and connection (`port_stands.py`; the two `*_listen_hold` modules hold what only that adapter does); that the bundled classes are drivers, what the port publishes in `__all__`, and that a minimal third-party driver is a driver |
| `tests/unit/test_driver_instances.py`, `tests/unit/test_listen_probe_default.py`, `tests/unit/test_broker_handle.py` | `driver=` takes a name or an instance, with no database: an instance is used as it is, shared by two components with one connection string, and refused with connection options, in an error that quotes none of them; the first-`LISTEN` deadline (30 s for an instance, the broker's `query_timeout` for psqlpy and psycopg by name); the store and the listener of one broker share one driver, one handle each |
| `tests/unit/fake_port.py`, `tests/unit/test_store_port_paths.py`, `tests/unit/test_start_port.py`, `tests/unit/test_step_executor.py`, `tests/unit/test_read_database_port.py` | A stand-in of the port (`FakePort`, `FakeHandle`) and the tests that tell what a store operation, the startup flow, the step executor and `read_database` send through it, and that the text sent is the text of earlier releases; `test_port_calls.py` covers `fetch_first` (same folder) |
| `tests/unit/test_connection_error_source.py` | Fails when a module raises a connection error from the text of the driver's own error instead of `connection_error` |
| `tests/unit/test_step_statements_kind.py` | `step_statements(kind=...)`, which the Django migrations use to run step 2 of one kind of table |
| `tests/test_startup_check.py`, `tests/test_cli_plan.py` | The table check of `startup()` without `run_migrations`, and `taskiq postgresql plan` and `check`, against real catalogs |
| `tests/test_contrib_*.py` | The SQLAlchemy, SQLModel, Alembic and Django integrations; the Alembic ones carry the `alembic` mark (`pytest -m alembic`), which CI also runs on the oldest Alembic the extra allows; the Django ones configure Django once per session with `settings.configure()` (no pytest-django) and point its default database at a database of their own |
| `scripts/check_pins.py` | Checks that pins declared in several places agree |
| `cliff.toml` | The git-cliff rules that turn the squash titles on `main` into a changelog section: which types make an entry, the Keep a Changelog groups, `!` and `BREAKING CHANGE:` as breaking, and the 0.x bump (breaking bumps the minor, anything else the patch); the `release` dependency group pins git-cliff |
| `scripts/release.py`, `tests/unit/test_release.py` | `make release` (`prepare`: adds the `## [X.Y.Z]` section of `CHANGELOG.md` and its compare links, from git-cliff or from the hand-written `[Unreleased]`), `notes` and `check`; no git write; the tests replace its one `run` function and need no repository |
| `docs/` | Architecture, ADRs; `docs/spikes/` holds dated planning notes |

## Commands

Run `make sync` once, then use the targets. Each wraps the command its CI job
runs; `make help` lists them, and the `Makefile` holds the exact commands.

| Target | Purpose | CI job |
|---|---|---|
| `make sync` | Install the project, the three driver extras and every dependency group from `uv.lock` | - |
| `make lint` | Run every pre-commit hook on every file | `lint` |
| `make typecheck` | Type-check `taskiq_postgresql/` with `ty` | part of `lint` |
| `make test` | Run the full suite with the coverage gate | `test` |
| `make test-lowest` | Run the suite on Python 3.10 with the lowest version of every direct dependency, in a throwaway environment; `uv.lock` is put back however the run ends | `test-lowest` |
| `make build` | Build the sdist and wheel into `dist/` | CD `build` |
| `make audit` | Audit every locked dependency with `pip-audit`, hashes required (needs network) | `pip-audit` |
| `make pins` | Check that pins declared in more than one place agree | part of `lint` |
| `make changelog` | Preview the next `CHANGELOG.md` section from the commits since the last tag (git-cliff); writes nothing | - |
| `make release VERSION=X.Y.Z [SOURCE=unreleased] [DATE=YYYY-MM-DD] [ALLOW_MISMATCH=1]` | Add the `## [X.Y.Z]` section and its compare links to `CHANGELOG.md`; refuses an existing section or tag, a version not above the newest tag and one other than git-cliff's bump (unless `ALLOW_MISMATCH=1`); no git write | - |
| `make release-notes VERSION=X.Y.Z` | Print the body of that section, for the GitHub Release | - |

Narrower runs while iterating:

```bash
uv run --no-sync pytest tests/unit          # no database, under a second
uv run --no-sync pytest tests/test_broker.py
uv run --no-sync pytest -k psycopg          # one driver: its name is in the test id
```

The coverage gate (`[tool.coverage.report] fail_under` in `pyproject.toml`)
applies whenever pytest runs with `--cov`, so use `--cov` only on the full
suite. Raise `fail_under` when coverage rises; never lower it to pass.

## PostgreSQL for the tests

- By default the `postgresql_dsn` fixture in `tests/conftest.py` starts one
  throwaway container per session with testcontainers, from an image pinned by
  digest. Nothing else is needed but a container engine.
- `POSTGRESQL_URL` points the suite at a server you already have instead. The
  DSN comes from your environment, never from the repository.
- `TEST_POSTGRES_MAJOR` picks the PostgreSQL major the container runs. The
  supported majors are the keys of the image map in `tests/conftest.py`;
  unset or empty means the newest of them, and any other value stops pytest
  before the first test with one usage error that lists them (exit code 4).
  `POSTGRESQL_URL` wins over it.
- Docker works as is. With rootless Podman, export these in your shell (they
  are machine specific; never commit them):

  ```bash
  export DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock
  export TESTCONTAINERS_RYUK_DISABLED=true
  ```

- `docker-compose.yml` is for manual work only; the tests never use it.

## Conventions

- **Driver parity.** A change to one driver lands in all three. Tests take the
  `driver` fixture (or the `broker`, `result_backend` and `scheduler_source`
  fixtures built on it) so they run once per driver.
- **Port.** A change to an adapter of `core/port/` lands in all three, and the
  conformance tests (`tests/test_port_conformance.py` and
  `tests/test_port_listener.py`) run it on each. The deadline of a query on a
  connection that may never answer is the core's (`bounded`, with the
  adapter's `abort`), never an adapter's own timer; an adapter that cannot
  abort declares `Capabilities(abort=False)`, and the tests that need an abort
  skip on that capability, not on the driver's name. On such an adapter the
  core keeps the deadline by rebuilding the pool (`_rebuild_bound`,
  `HandleBase.drop_pool` and `restore_pool`), so the adapter closes a pool at
  once in `_terminate_pool`. psqlpy declares it, so
  its own `wait_for` is the declared exception: the wait for a free
  connection, and the first `LISTEN` and the `ping` of a listener, which end by
  closing the pool the listener owns. A listener's `stop` also bounds its close
  by its own `timeout`, and closes by force once that runs out. A connection
  error is raised by `guarded` or `redacting` (`core/port/errors.py`), outside
  the `except` block that caught the driver's error.
- **SQL.** All SQL text comes from the catalog in `core/sql/catalog/`
  (`abc/query.py` only re-exports it); nothing else builds SQL with an
  f-string, `+`, `%` or `.format`. Table and channel names are checked by the
  `Identifier` rule when a component is built (ADR 0008), and values travel as
  bind parameters (`$1`, `$2`, ...), never formatted into the SQL text. The
  broker's NOTIFY is `SELECT FROM pg_notify($1, $2)` with the channel and the
  id as binds. The only names written into runtime SQL text are the checked
  table name, as configured, and the channel in `LISTEN`, folded to lower case
  so all three drivers subscribe to the channel `pg_notify` sends to. Column
  names come from configuration and are emitted unquoted. The result
  cleanup's script (`cleanup_script`, from the template `CleanupQuery` binds)
  and its `cron.schedule` and `cron.schedule_in_database` wrappers
  (`cleanup_cron_script`, one template for both) write every value through
  `_sql_literal`, with the casts of the statement: the builder checks the
  age, the batch size, the schedule, the job name and the database name
  again, and the wrapper quotes the script whole, never with `$$`.
- **Schema.** Tables are created with `CREATE TABLE IF NOT EXISTS` when
  `run_migrations=True`, so existing deployments keep their tables. Columns
  added later (the broker's `channel` and `not_before` and their index) come
  from `AddColumnsQuery` with `ADD COLUMN IF NOT EXISTS`, so a table created
  by an older release gets them too; DDL is additive, or relaxes `NOT NULL`
  (`DropNotNullQuery`, a step's `StepObjects.nullable_columns`, ADR 0011: the
  result backend's step 2 adds `progress` and relaxes `result`); nothing is
  removed or renamed. A table's steps after `CREATE TABLE` are an ordered
  list, `TableDeclaration.steps` of `DeclaredStep`, which each component
  declares once (`added_columns` and `added_indexes` are read from it),
  so a later release adds one item to it. Each component defines its step once
  (`result_backend.results_steps`, `broker.claim_step`), and one function in
  `core/sql/catalog/` (`declared_step_statements`) builds each step's
  statements for both `run_migrations=True` and `migrations.py`, which cannot
  then differ. Changing a column is a schema change for existing deployments;
  `tests/unit/test_components.py` and
  `tests/test_migrations.py::test_add_claim_columns_query_is_the_upgrade_sql`
  pin the current DDL. `migrations.py` builds its steps from the same
  builders, and
  `tests/test_migration_script.py::test_the_steps_are_the_sql_run_migrations_executes`
  and
  `tests/unit/test_schema_store.py::test_a_table_is_migrated_with_the_statements_of_every_step`
  check that they are the statements the stores run at startup. That startup
  is one flow (`start_store` in `core/stores/startup.py`, reached through the
  component's store) that starts with the engine's one read-only catalog query: with `run_migrations=True` it
  skips the lock and the DDL when no step is pending; without it, it runs no
  DDL and raises `SchemaNotReadyError` when a table or column is missing, or a
  column a step relaxes is still `NOT NULL`. Both log what no step fixes. The
  migration's advisory lock key (`MigrationLockQuery` in
  `core/sql/catalog/`) is a contract between releases;
  `tests/test_migrations.py::test_migration_lock_key_is_pinned` pins it.
- **Types.** `ty` checks `taskiq_postgresql/` at the Python 3.10 floor and must
  stay clean. Fix the code; a `# ty: ignore[<rule>]` is allowed only with a
  comment saying why, and never as a blanket ignore.
- **Comments** explain why, not what. Docstrings follow the Google style.
  Ruff is the only formatter and linter.
- **Dependencies.** Runtime dependencies are closed ranges `>=floor,<next-minor`
  (next major for `pydantic` and `typing-extensions`). Tooling, the build
  backend and every dependency group are exact `==` pins.
  `scripts/check_pins.py` enforces both. `[tool.uv] exclude-newer = "14 days"`
  keeps releases younger than 14 days out of the lock; Dependabot waits the
  same 14 days.
- **Lock.** Change `uv.lock` only through `uv lock` or `uv add`, then check it
  with `uv lock --check`.
- **Pins outside Python.** GitHub Actions are pinned by full commit SHA with a
  version comment; container images by digest; pre-commit hooks by SHA with a
  `# frozen: vX` comment.
- **Commits** follow Conventional Commits: `feat`, `fix`, `docs`, `test`,
  `refactor`, `style`, `build`, `ci` or `chore`, an optional scope
  (`fix(psycopg): ...`) and `!` for a breaking change (`feat!: ...`); subject
  under 72 characters, body says why.
- **CHANGELOG.md**: from 0.5.1 a PR does not edit it; the PR title (a
  Conventional Commit, `!` if breaking) is the entry and git-cliff generates
  the list at release. Rules: "Changelog" in
  [`.github/CONTRIBUTING.md`](.github/CONTRIBUTING.md).
- **Tests prove changes.** A behaviour change comes with a test that fails
  without it and passes with it.

## Gates a pull request must pass

- `CI / lint`: every pre-commit hook on every file: ruff check and format,
  `ty`, `check_pins.py`, gitleaks (staged changes and full history),
  detect-secrets against `.secrets.baseline`, typos, zizmor (workflow audit)
  and the standard file checks.
- `CI / test (py3.X)`: the full suite with the coverage gate, once per
  supported Python version, all extras installed.
- `CI / test (py3.10, lowest-direct)`: the suite on the lowest version of
  every direct dependency.
- `CD / build` and `CD / smoke`: the wheel is built, installed from hashed
  locked requirements and imported.
- `Supply chain / dependency-review` and `Supply chain / pip-audit`.
- `PR title / conventional-title`: the title is a Conventional Commit under
  72 characters, because the squash commit takes it and, from 0.5.1 on, it is
  the CHANGELOG entry. A Dependabot title is checked for the format only.

`make lint`, `make test`, `make test-lowest`, `make build` and `make audit`
reproduce these locally.

A published release also passes `CD / changelog` before `publish-pypi`:
`CHANGELOG.md` has the version's section and compare link
(`scripts/release.py check`).

## Releases

A release is a GitHub Release with tag `vX.Y.Z` on `main`, created by the
maintainer. The version comes from the tag: there is no version bump commit,
and neither `version` in `pyproject.toml` nor `uv.lock` changes for a release.

1. A pull request adds the version to `CHANGELOG.md` after `git fetch --tags`:
   `make release VERSION=X.Y.Z [SOURCE=unreleased] [DATE=YYYY-MM-DD]
   [ALLOW_MISMATCH=1]` (`SOURCE=unreleased` only for 0.5.0), then the
   hand-written "Upgrade notes"; `make release-notes VERSION=X.Y.Z` prints the
   GitHub Release body. Details: "Release Process" in
   [`.github/CONTRIBUTING.md`](.github/CONTRIBUTING.md).
2. Publishing the release runs `cd.yml`: it sets the version from the tag,
   builds and attests the sdist and wheel, and smoke-tests the wheel.
3. The `publish-pypi` job waits for approval on the `pypi` environment, then
   publishes through PyPI trusted publishing (no stored token).

`workflow_dispatch` on `cd.yml` publishes to TestPyPI only. The
`prepare-release` skill in `.claude/skills/` walks through the checklist.

## Never

- Publish anything: no `uv publish`, `twine`, GitHub Release, `cd.yml` dispatch
  or tag push. Releases are the maintainer's.
- Push to `main` or force-push a shared branch.
- Edit `uv.lock` by hand, or pin a release younger than 14 days.
- Weaken a test to get green: delete or loosen an assertion, add `skip` or
  `xfail`, or lower `fail_under`.
- Commit credentials or a DSN with a password; tests build DSNs at run time
  from fixtures.
- Unpin an action, image or hook, or widen a workflow's `permissions`.
