"""
The drivers ``driver=`` can take, one class per extra.

``AsyncpgDriver``, ``PsqlpyDriver`` and ``PsycopgDriver`` are loaded through the
registry when first asked for, so importing this package imports no driver and
asking for one whose extra is not installed raises the ``ImportError`` that says
what to install. ``__all__`` lists the drivers whose package is installed.
"""

from importlib.util import find_spec
from typing import TYPE_CHECKING, Any

from taskiq_postgresql.core.registry import driver_registry

if TYPE_CHECKING:
    # For type checkers, which cannot see the names ``__getattr__`` serves; they
    # are not in the ``__all__`` below, which is made at import.
    from taskiq_postgresql.drivers._asyncpg_port import AsyncpgDriver  # noqa: F401
    from taskiq_postgresql.drivers._psqlpy_port import PsqlpyDriver  # noqa: F401
    from taskiq_postgresql.drivers._psycopg_port import PsycopgDriver  # noqa: F401

# The class names this package exports, to the names the registry knows them by
# (which are also the names of the packages the drivers need).
_NAMES = {
    "AsyncpgDriver": "asyncpg",
    "PsqlpyDriver": "psqlpy",
    "PsycopgDriver": "psycopg",
}

# Only the drivers whose package is installed, as the package listed before the
# registry: a star import must not fail on a driver whose extra is missing.
# Asking for such a driver by name still raises the ImportError that says what
# to install.
__all__ = [
    class_name
    for class_name, library in _NAMES.items()
    if find_spec(library) is not None
]


def __getattr__(name: str) -> Any:
    driver = _NAMES.get(name)
    if driver is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    return driver_registry().load(driver)
