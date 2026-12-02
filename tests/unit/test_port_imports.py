"""The core port loads no driver and no migration code."""

import subprocess
import sys

import pytest

PORT_MODULES = (
    "taskiq_postgresql.core.port",
    "taskiq_postgresql.core.port.protocol",
    "taskiq_postgresql.core.port.errors",
    "taskiq_postgresql.core.port.deadlines",
    "taskiq_postgresql.core.port.health",
    "taskiq_postgresql.core.port.facade",
    "taskiq_postgresql.core.port.handle",
    "taskiq_postgresql.core.port.codec",
    "taskiq_postgresql.core.port.hold",
    "taskiq_postgresql.core.registry",
)
TIMEOUT = 60


def _loaded_after_importing(module: str, watch_for: str) -> str:
    probe = (
        "import sys\n"
        f"import {module}\n"
        "print(sorted(name for name in sys.modules if "
        f"name == {watch_for!r} or name.split('.')[0] in "
        "('asyncpg', 'psycopg', 'psycopg_pool', 'psqlpy') or "
        "name.startswith('taskiq_postgresql.drivers') or "
        "name == 'taskiq_postgresql.migrations'))\n"
    )
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", probe],
        capture_output=True,
        text=True,
        timeout=TIMEOUT,
        check=True,
    )
    return result.stdout


@pytest.mark.parametrize("module", PORT_MODULES)
def test_importing_a_port_module_loads_no_driver_and_no_migration_code(
    module: str,
) -> None:
    assert _loaded_after_importing(module, "-") == "[]\n"


def test_the_probe_sees_a_port_module_that_is_loaded() -> None:
    loaded = _loaded_after_importing(
        "taskiq_postgresql.core.port.deadlines",
        "taskiq_postgresql.core.port.deadlines",
    )

    assert loaded == "['taskiq_postgresql.core.port.deadlines']\n"
