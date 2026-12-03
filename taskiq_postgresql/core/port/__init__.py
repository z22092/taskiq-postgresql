"""
The driver port: what the core needs from a PostgreSQL driver.

This is the public contract of a third-party driver. A driver implements the
protocols published here and nothing else of this package: ``Driver`` (makes
a ``Handle`` for one connection string and encodes and decodes values by
``ParamType``), ``Handle`` (lends ``Connection`` objects and builds
``Listener`` objects), ``Connection``, ``Listener`` and ``Capabilities``.
``Row`` is the shape of a result row, and ``Statement``, ``Script``,
``ParamType`` and ``Identifier`` are the SQL types the protocols mention.

A driver never builds SQL: the core hands it ``Statement`` and ``Script``
objects, and values reach the database only as bind parameters it encoded
through ``Driver.encode``.

A driver package registers a factory that returns a ``Driver`` under the
``taskiq_postgresql.drivers`` entry-point group; a component selects it with
``driver="<name>"``. The registry loads only the entry point with that exact
name, and a bundled name always loads the bundled driver. A registered driver
runs in the worker with its full privileges, so install only packages you
trust and pin their versions.

``HandleBase`` and ``DriverBase`` in ``handle.py`` are the base the bundled
adapters share. They are internal and not part of this contract.
"""

from taskiq_postgresql.core.port.protocol import (
    Capabilities,
    Connection,
    Driver,
    Handle,
    Listener,
    Row,
)
from taskiq_postgresql.core.sql import Identifier, ParamType, Script, Statement

__all__ = [
    "Capabilities",
    "Connection",
    "Driver",
    "Handle",
    "Identifier",
    "Listener",
    "ParamType",
    "Row",
    "Script",
    "Statement",
]
