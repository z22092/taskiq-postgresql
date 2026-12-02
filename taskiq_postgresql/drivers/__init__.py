"""
The drivers ``driver=`` can take, one class per extra.

``AsyncpgDriver``, ``PsqlpyDriver`` and ``PsycopgDriver`` are loaded through the
registry when first asked for, so importing this package imports no driver and
asking for one whose extra is not installed raises the ``ImportError`` that says
what to install.
"""

from typing import TYPE_CHECKING, Any

from taskiq_postgresql.core.registry import driver_registry

if TYPE_CHECKING:
    from taskiq_postgresql.drivers._asyncpg_port import AsyncpgDriver
    from taskiq_postgresql.drivers._psqlpy_port import PsqlpyDriver
    from taskiq_postgresql.drivers._psycopg_port import PsycopgDriver

__all__ = ["AsyncpgDriver", "PsqlpyDriver", "PsycopgDriver"]

# The class names this package exports, to the names the registry knows them by.
_NAMES = {
    "AsyncpgDriver": "asyncpg",
    "PsqlpyDriver": "psqlpy",
    "PsycopgDriver": "psycopg",
}


def __getattr__(name: str) -> Any:
    driver = _NAMES.get(name)
    if driver is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    return driver_registry().load(driver)
