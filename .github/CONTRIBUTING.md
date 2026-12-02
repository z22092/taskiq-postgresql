# Contributing to TaskIQ PostgreSQL

Thank you for your interest in contributing to TaskIQ PostgreSQL! This document provides guidelines and information about contributing to this project.

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Getting Started](#getting-started)
- [Development Setup](#development-setup)
- [Running Tests](#running-tests)
- [Code Style](#code-style)
- [Dependency Policy](#dependency-policy)
- [Changelog](#changelog)
- [Submitting Changes](#submitting-changes)
- [Reporting Issues](#reporting-issues)
- [Release Process](#release-process)

## Code of Conduct

This project follows the [Contributor Covenant Code of Conduct](https://www.contributor-covenant.org/version/2/1/code_of_conduct/). By participating, you are expected to uphold this code.

## Getting Started

1. Fork the repository on GitHub
2. Clone your fork locally
3. Set up the development environment
4. Make your changes
5. Run tests and linting
6. Submit a pull request

## Development Setup

### Prerequisites

- A supported Python version (see `requires-python` in `pyproject.toml`)
- [UV](https://github.com/astral-sh/uv) within the `required-version` range in `pyproject.toml`
- Docker or Podman (the tests start PostgreSQL through testcontainers)
- Git

### Setup Instructions

```bash
# Clone your fork
git clone https://github.com/YOUR_USERNAME/taskiq-postgresql.git
cd taskiq-postgresql

# Install UV if you haven't already
curl -LsSf https://astral.sh/uv/install.sh | sh

# Install everything (all driver extras and all dependency groups)
uv sync --locked --all-extras --all-groups

# Set up pre-commit hooks (optional but recommended)
uv run pre-commit install
```

### Database Setup

The test suite starts a throwaway PostgreSQL container by itself
(testcontainers, image pinned by digest), so no setup is needed. It runs on
the newest pinned major (18) by default; set `TEST_POSTGRES_MAJOR=17` to run on
17. An empty value means the default. An unsupported value stops the run once,
before any test, with a single usage error (exit code 4) that names the
supported majors. CI also runs a `test (py3.13, pg17)` leg on 17.

To run the tests against a database you already have, set `POSTGRESQL_URL`
(credentials come from your environment, never from the repository):

```bash
export POSTGRESQL_URL="postgresql://<user>@<host>:5432/<database>"
```

For manual work, `docker-compose.yml` starts a local PostgreSQL 18 bound to
`127.0.0.1:5432` with trust authentication (development only), so the DSN has
no password:

```bash
docker compose up -d --wait
export POSTGRESQL_URL="postgresql://postgres@localhost:5432/postgres"
```

`POSTGRES_HOST_AUTH_METHOD` only applies when the data volume is initialized. If
you ran an earlier compose file (password authentication), run
`docker compose down -v` once, or the passwordless DSN fails with
`fe_sendauth: no password supplied`.

The previous major is available behind a compose profile, on `127.0.0.1:5433`
with its own volume:

```bash
docker compose --profile pg17 up -d --wait postgres17
export POSTGRESQL_URL="postgresql://postgres@localhost:5433/postgres"
```

Moving from the PostgreSQL 17 compose file to this one needs the same
`docker compose down -v`: the 18 image keeps its data under
`/var/lib/postgresql/18/` on a volume mounted at `/var/lib/postgresql`, and it
refuses to start over a volume that still holds the 17 data format.

Port 5432 must be free on the host. The tests do not need the compose
database; the `postgresql_dsn` fixture uses `POSTGRESQL_URL` when it is set and
starts a container otherwise.

#### Podman

With rootless Podman, point testcontainers at the Podman socket and disable Ryuk
(these values are machine specific, do not commit them):

```bash
export DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock
export TESTCONTAINERS_RYUK_DISABLED=true
```

## Running Tests

```bash
# Run all tests (all three drivers)
uv run pytest

# Run tests with coverage
uv run pytest --cov=taskiq_postgresql --cov-report=html

# Run one test file
uv run pytest tests/test_broker.py

# Run a single driver (the driver is part of the test id)
uv run pytest -k asyncpg
```

### Lowest supported dependency versions

CI runs `test (py3.10, lowest-direct)` against the floor of every direct
dependency. Run it locally with `make test-lowest`, which uses a throwaway
environment and puts `uv.lock` back however the run ends; see "Commands" in
[`AGENTS.md`](../AGENTS.md).

## Code Style

Ruff is the only formatter and linter. The configuration lives in
`pyproject.toml`.

```bash
# Format code
uv run ruff format

# Check for linting issues
uv run ruff check

# Fix auto-fixable issues
uv run ruff check --fix
```

CI runs the same checks through pre-commit (`pre-commit run --all-files` over
the `lint` group). The ruff hooks are `repo: local` and call
`uv run --no-sync ruff ...`, so the version is the one pinned in `pyproject.toml`
and not a second copy in `.pre-commit-config.yaml`. `scripts/check_pins.py` is
also a local pre-commit hook: it fails when a pinned version is declared
differently in two places or a dependency range has the wrong shape.

### Code Style Guidelines

- Follow [PEP 8](https://pep8.org/) for Python code style
- Use type hints for all public APIs
- Write docstrings for all public functions and classes
- Use Google-style docstrings
- Keep line length to 88 characters (the ruff default)
- Use descriptive variable names
- Comments explain why, not what

### Example Code Style

```python
from typing import Any, Optional


async def process_task(
    task_id: str,
    data: dict[str, Any],
    timeout: Optional[float] = None,
) -> TaskResult:
    """Process a task with the given parameters.

    Args:
        task_id: Unique identifier for the task.
        data: Task data to process.
        timeout: Optional timeout in seconds.

    Returns:
        The result of task processing.

    Raises:
        TaskProcessingError: If task processing fails.
    """
    # Implementation here
    pass
```

## Dependency Policy

- Runtime dependencies use closed ranges, `>=floor,<next-minor`, so a consumer's
  resolver is never blocked by an exact pin and a new upstream minor is never
  picked up untested. The exception is `typing-extensions` and `pydantic`,
  whose projects promise no breaking changes within a major version: their
  ceiling is the next major (`<5`, `<3`), because a next-minor cap would block
  consumers from every compatible release. `NEXT_MAJOR` in
  `scripts/check_pins.py` lists them. Raising a ceiling is a deliberate change
  that needs the suite green on the new version.
- Tooling, GitHub Actions (full commit SHA), container images (digest) and the
  lock are exact.
- Supply-chain scanning has its own `audit` dependency group (pip-audit).
  pip-audit pulls `filelock` through `cachecontrol[filecache]`, and the fixed
  `filelock` needs Python >= 3.11. So the group is limited to 3.11+ and kept out
  of `dev`, which keeps a vulnerable `filelock` out of the 3.10 test
  environment. Known limit: CI runs pip-audit on 3.13 and it skips pins whose
  markers exclude that interpreter, so pins used only on 3.10 are not audited
  there.
- Dependabot waits 14 days before proposing a release, matching
  `exclude-newer = "14 days"` in `[tool.uv]`.
- `tests/conftest.py` pins one Postgres image per supported major
  (`POSTGRES_IMAGES`; the newest key is the default), and `docker-compose.yml`
  declares the same set of images (the 17 one under the `pg17` profile).
  `scripts/check_pins.py` fails when the sets differ, when the compose
  `postgres` service does not run the newest major, or when a workflow names an
  image or a literal major (quoted or not) conftest does not declare. A
  Dependabot docker PR
  needs the matching manual bump in `tests/conftest.py`; Dependabot ignores
  Postgres major bumps, which are added by hand in both files.

### Regenerating the build-constraint hashes

`[tool.uv] build-constraint-dependencies` in `pyproject.toml` pins the build
backend (`hatchling`) and everything it pulls in, each with its sha256 set, so
`uv build` cannot be fed a swapped build dependency. When you bump the
`hatchling` pin under `[build-system]`:

1. List the new build requirements, one exact pin per line, in a scratch
   file outside the repository (`build-pins.in`). Resolve `hatchling==<new>`
   without hashes first (`uv pip compile --universal --python-version 3.10`)
   to see which dependencies it needs, then pin each one exactly. Keep any
   environment marker (for example `tomli==<version>; python_version < "3.11"`).
2. Generate the hashes:

   ```bash
   uv pip compile build-pins.in --generate-hashes --universal \
       --python-version 3.10 --no-header --no-annotate
   ```

   `--python-version 3.10` is required: with the default interpreter, uv
   evaluates the `python_version < "3.11"` marker and drops `tomli` from the output.
3. Copy each `--hash=sha256:...` set into the matching `{ requirement, hashes }`
   entry, and keep the `requirement` strings identical to the pins.
4. Check the result with `uv lock --check` and `uv build`.

The sha256 sets for the pins checked into the repository were reproduced
with this exact command, with an empty diff for all eight entries, including
`hatchling` and `tomli`.

## Changelog

`CHANGELOG.md` follows [Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/).

From 0.5.1 on, git-cliff generates the list of each release from the commit
titles on `main`, so **a PR does not edit `CHANGELOG.md`**. The repository
merges by squash and the squash title is the PR title, so the PR title, a
Conventional Commit, is the changelog entry. `cliff.toml` holds the rules:

- Write the title for the person who installs the package: say what changed.
  What is listed: `feat` under Added, `fix` under Fixed, `fix(security)` under
  Security, and under Changed `refactor`, `perf`, a plain `build:` (it changes
  what users install) and a revert (GitHub's `Revert "..."` titles included).
  What is dropped, unless it is breaking: `build(deps)`, `docs`, `ci`, `test`,
  `style`, `chore`, merge commits and release commits. So type a user-visible
  change `feat` or `fix`, whatever files it touches. The scope
  (`fix(broker): ...`) is printed in bold before the text, and the PR number
  is linked.
- A breaking change marks the title with `!` (`feat(broker)!: ...`), whatever
  its type, and fills the "Breaking change" section of the PR template: what
  breaks, who is affected and how to migrate. The release PR turns those
  sections into an "Upgrade notes" block, the only text of a release written
  by hand.
- A `BREAKING CHANGE:` footer in a commit message is printed under its entry.
  Inside that footer paragraph no line may start with `word: `: the parser
  reads such a line as the next footer and cuts the paragraph there.

`make changelog` previews the next section from the commits and writes
nothing.

The 0.5.0 release is the one exception: it ships the hand-written
`## [Unreleased]` that was kept up to that point, renamed by
`make release VERSION=0.5.0 SOURCE=unreleased`, with nothing dropped.

## Submitting Changes

### Before Submitting

1. **Run all tests**: Ensure all tests pass
2. **Check code style**: Run `pre-commit run --all-files` (or the ruff commands above)
3. **Update documentation**: Update README, docstrings, etc.
4. **Add tests**: For new features or bug fixes
5. **Check typing**: Ensure type hints are correct

### Pull Request Process

1. **Create a branch**: Use a descriptive branch name
   ```bash
   git checkout -b feature/add-connection-pooling
   git checkout -b fix/broker-memory-leak
   ```

2. **Make atomic commits**: One logical change per commit
   ```bash
   git commit -m "feat: add connection pooling for asyncpg driver"
   git commit -m "fix: resolve memory leak in broker cleanup"
   ```

3. **Write good commit messages**: Conventional Commits, with the types,
   scope and breaking-change mark listed under "Conventions" in
   [`AGENTS.md`](../AGENTS.md); keep the first line under 72 characters and
   say why in the body.

4. **Title the PR for the changelog**: From 0.5.1 do not edit `CHANGELOG.md`;
   the PR title, a Conventional Commit, is the entry, and a breaking change
   uses `!` and fills the template's "Breaking change" section (see
   [Changelog](#changelog))

5. **Submit PR**: Use the pull request template

### Commit Message Examples

```
feat(broker): add support for connection pooling

- Implement connection pool configuration
- Add pool size and timeout options
- Update documentation with examples

Closes #123
```

```
fix(result_backend): resolve race condition in result retrieval

The previous implementation had a race condition when multiple
workers tried to retrieve the same result simultaneously.

Fixes #456
```

## Reporting Issues

### Before Reporting

1. **Check existing issues**: Search for similar issues
2. **Use latest version**: Ensure you're using the latest release
3. **Minimal reproduction**: Create a minimal example that reproduces the issue

### Bug Reports

Use the bug report template and include:

- **Environment details**: Python version, PostgreSQL version, driver
- **Expected behavior**: What should happen
- **Actual behavior**: What actually happens
- **Steps to reproduce**: Clear steps to reproduce the issue
- **Code example**: Minimal code that demonstrates the problem
- **Error messages**: Full error messages and stack traces

### Feature Requests

Use the feature request template and include:

- **Problem description**: What problem does this solve?
- **Proposed solution**: How should it work?
- **Use case**: When would this be useful?
- **Alternatives**: What alternatives have you considered?

## Development Guidelines

### Adding New Features

1. **Discuss first**: Open an issue to discuss major features
2. **Start small**: Break large features into smaller PRs
3. **Write tests**: Include comprehensive tests
4. **Update docs**: Update README and docstrings
5. **Consider all drivers**: Ensure compatibility with all supported drivers

### Adding New Drivers

A driver is a class that implements the protocols published by
`taskiq_postgresql.core.port` (`Driver`, `Handle`, `Connection`, `Listener`
and `Capabilities`; `Row`, `Statement`, `Script`, `ParamType` and `Identifier`
are the types they mention). It can live in its own package: the registry
loads it by name, so this repository needs no change.

1. **Implement the protocols**: Structurally, with no base class from this
   package. `HandleBase` and `DriverBase` are internal and may change; the
   bundled drivers in `taskiq_postgresql/drivers/` show one way to build on
   them.
2. **Never build SQL**: The core hands the driver `Statement` and `Script`
   objects and the values to bind. The core calls `Driver.encode` on each value
   before it reaches the `Connection` and `Driver.decode` on each column of
   the rows that come back that the statement declares (`Statement.columns`;
   any other key is kept as received), so a `Connection` receives values that are already
   encoded. A driver runs the statements it is given; it does not write,
   format or concatenate SQL text.
3. **Register it by name**: Declare a factory that returns a `Driver` under
   the `taskiq_postgresql.drivers` entry-point group in your own
   `pyproject.toml`:

   ```toml
   [project.entry-points."taskiq_postgresql.drivers"]
   acme = "acme_postgresql:AcmeDriver"
   ```

   A user selects it with `driver="acme"`. The component calls the factory
   with the connection options it received: the keyword arguments as they
   are, plus `listen_options=` for the broker. Only the components take a
   name; the CLI has no `--driver` and reads the catalog with the first
   bundled driver installed.
4. **Prove it with the conformance tests**: `tests/test_port_conformance.py`
   and `tests/test_port_listener.py` state what every adapter must do (lend a
   connection, bind and decode, abort, deadlines, redacted connection errors,
   and the listener). They run on a real PostgreSQL once per bundled driver and
   are not published as a package, so copy their checks for your driver. A
   driver that cannot drop one connection without waiting for the server
   declares `Capabilities(abort=False)`.
5. **Keep secrets out of errors**: No connection string and no password in an
   exception, a `repr` or a log line.
6. **Document it**: Say in your README which extra and which PostgreSQL
   versions it needs.

A driver that joins this repository also touches the places that spell out the
bundled names, among them:

- `pyproject.toml`: a line in
  `[project.entry-points."taskiq_postgresql.drivers"]` and an extra (run
  `make sync` afterwards).
- `taskiq_postgresql/core/registry.py`: the `BUNDLED` table (a test keeps it
  equal to the entry points).
- `taskiq_postgresql/drivers/__init__.py`: the `_NAMES` table and the
  `TYPE_CHECKING` import and `__all__`, so the class can be imported from
  `taskiq_postgresql.drivers`.
- `taskiq_postgresql/utils/libs_available.py` and `_catalog_driver` in
  `taskiq_postgresql/core/stores/schema.py`: the CLI reads the catalog with the
  first bundled driver installed, and never picks one that is not listed there.
- `PostgresqlBroker` in `taskiq_postgresql/broker.py`: the names that receive
  `listen_probe_timeout` when a driver is chosen by name (`psqlpy` and
  `psycopg` today), if the new driver has that option.
- `tests/conftest.py`: the name in the `driver` fixture, so every test runs on
  it.
- `tests/test_port_conformance.py`: the adapter module
  `taskiq_postgresql/drivers/_<name>_port.py` that its `adapter_class` fixture
  imports, with the class `<Name>Driver`, and an entry in `SMALLEST_POOL` (also
  in `tests/test_migrations.py`) with the smallest pool the driver accepts.
- `tests/helpers.py`: `run_script` picks the driver's own library by name, and
  the conformance fixtures use it.
- The docstrings of `PostgresqlBroker`, `PostgresqlResultBackend` and
  `PostgresqlSchedulerSource`, which list the names `driver=` accepts.
- `README.md`: a section for the driver.

#### Plugins are dangerous functionality

A driver registered by entry point runs in the worker, in the same process and
with the same rights as the application, and it sees every connection string
and every payload. The registry narrows what loads; it does not isolate what
loaded:

- A bundled name (`asyncpg`, `psqlpy`, `psycopg`) resolves inside this package
  before any entry point is read, so no installed package can replace it.
- Any other name loads only the entry point with that exact name; a broken or
  hostile entry point under another name is never imported.
- A name registered by two or more installed packages is an error that names
  them: uninstall all but one.

Install only drivers from packages you trust, from the index you expect, and
pin their versions. Review a pull request that adds or changes a driver as you
would review the worker's own code.

### Performance Considerations

- **Memory usage**: Consider memory implications
- **Connection handling**: Ensure proper connection cleanup
- **Async best practices**: Follow asyncio best practices

## Testing Guidelines

### Test Structure

[`AGENTS.md`](../AGENTS.md) describes the layout under "Layout": `tests/`
holds the integration tests, which run against a real PostgreSQL through
testcontainers or `POSTGRESQL_URL`, and `tests/unit/` the tests that need no
database.

### Writing Tests

1. **Use descriptive names**: Test names should describe what they test
2. **Test edge cases**: Include boundary conditions and error cases
3. **Use fixtures**: Leverage pytest fixtures for setup
4. **Prefer the real database**: Use the `postgresql_dsn` fixture rather than mocking the driver
5. **Test all drivers**: Ensure tests work with all supported drivers

### Test Example

The `driver` fixture is parametrized over `asyncpg`, `psqlpy` and `psycopg`
(it skips a driver whose package is not installed) and feeds `broker`,
`result_backend` and `scheduler_source`, so a test that takes one of them runs
once per driver. Tests are async and use the anyio mark.

```python
import asyncio
import uuid

import pytest
from taskiq import AckableMessage, BrokerMessage

from taskiq_postgresql import PostgresqlBroker

pytestmark = pytest.mark.anyio


async def test_when_message_is_kicked__then_listener_receives_it(
    broker: PostgresqlBroker,
) -> None:
    """The `broker` fixture runs this test once per installed driver."""
    message = BrokerMessage(
        task_id=uuid.uuid4().hex,
        task_name=uuid.uuid4().hex,
        message=b"my_msg",
        labels={},
    )

    async def first_message() -> AckableMessage | None:
        async for received in broker.listen():
            return received
        return None

    listener = asyncio.create_task(first_message())
    await asyncio.sleep(0.2)  # let the listener subscribe before kicking
    await broker.kick(message)

    received = await asyncio.wait_for(listener, timeout=5)
    assert received is not None
    assert received.data == message.message
```

This mirrors `test_when_broker_deliver_message__then_worker_receive_message`
in `tests/test_broker.py`, which is the maintained version.

## Release Process

Releases are the maintainer's. The steps, and the rule that the version
comes from the tag with no version bump commit, are under "Releases" in
[`AGENTS.md`](../AGENTS.md). The changelog step of the release PR:

1. `git fetch --tags`: the script checks local tags only, for an existing tag
   and for the newest one.
2. `make release VERSION=X.Y.Z` adds `## [X.Y.Z] - <date>` under an empty
   `## [Unreleased]` from the commits since the last tag, moves the
   `[unreleased]` link and adds the `[X.Y.Z]` one. Optional variables:
   `SOURCE=unreleased` (only the 0.5.0 release: it renames the hand-written
   `[Unreleased]`), `DATE=YYYY-MM-DD` (default: today) and `ALLOW_MISMATCH=1`.
   The variables reach the script through the environment, and the script is
   what validates them.
3. The script refuses a version that already has a section or a tag, a
   version not above the newest `vA.B.C` tag (a backport is out of scope, and
   `ALLOW_MISMATCH` does not lift this), and a version other than the one
   `git-cliff --bumped-version` derives from the commit types (in 0.x, `!`
   bumps the minor and anything else the patch) unless `ALLOW_MISMATCH=1`; it
   still prints the version git-cliff expects. It runs no git write: you
   commit, push, tag and publish.
4. Write the "Upgrade notes" block by hand under the new heading, from the
   "Breaking change" sections of the PRs.
5. `make release-notes VERSION=X.Y.Z` prints that section, without its
   heading, as the GitHub Release body.

## Getting Help

- **GitHub Issues**: For bugs and feature requests
- **GitHub Discussions**: For questions and general discussion

## Recognition

Contributors will be recognized in the project:

- **Release notes**: Acknowledgment in release notes
- **GitHub**: Contributor graph and statistics

Thank you for contributing to TaskIQ PostgreSQL!
