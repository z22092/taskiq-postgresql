"""
The plugin registry: a name asked for, and the one callable it stands for.

Drivers and migration formats are found by name. A name this package ships
(``BUNDLED``) is resolved from the table below and never reaches the entry
points, so an installed package cannot replace it. Any other name must be
registered by exactly one installed package, and only the entry point with
that exact name is ever loaded: listing names loads none, and a broken
plugin under another name is never imported.

A plugin runs with the process's full rights from the moment it is loaded, so
install only packages you trust and pin their versions.

This module imports no driver and no ``migrations`` code: the callables of
``BUNDLED`` are imported on ``load``, and only the one asked for.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
from importlib.metadata import EntryPoint, entry_points
from typing import Any, Final, Optional

from taskiq_postgresql.exceptions import AmbiguousDriverError, UnknownDriverError

DISTRIBUTION: Final = "taskiq-postgresql"
FORMATS_GROUP: Final = "taskiq_postgresql.migration_formats"
DRIVERS_GROUP: Final = "taskiq_postgresql.drivers"

BUNDLED: Final[Mapping[str, Mapping[str, str]]] = {
    FORMATS_GROUP: {
        "sql": "taskiq_postgresql.migrations:sql_format",
        "alembic": "taskiq_postgresql.contrib.alembic:alembic_format",
        "django": "taskiq_postgresql.contrib.django_format:django_format",
    },
    DRIVERS_GROUP: {
        "asyncpg": "taskiq_postgresql.drivers._asyncpg_port:AsyncpgDriver",
        "psqlpy": "taskiq_postgresql.drivers._psqlpy_port:PsqlpyDriver",
        "psycopg": "taskiq_postgresql.drivers._psycopg_port:PsycopgDriver",
    },
}
"""
What this package registers, group by group: name to ``module:attribute``.

``test_the_bundled_table_is_the_package_s_own_entry_points`` keeps it equal to
the entry points ``pyproject.toml`` declares. The table is not read from the
installed metadata at run time: a distribution can claim this package's name.
"""

ErrorFactory = Callable[[str, Sequence[str]], Exception]
"""Builds the error for a name that several packages register."""

UnknownFactory = Callable[[str, Sequence[str], Optional[str]], Exception]
"""
Builds the error for a name nobody registers.

It gets the name, the names available and, when the name differs from a bundled
one only by case, the bundled spelling.
"""

MissingFactory = Callable[[str], str]
"""Builds the message for a bundled name whose package cannot be imported."""


class Registry:
    """
    The names of one entry-point group and the callables they stand for.

    Args:
        group: The entry-point group.
        noun: What the names stand for, in the messages (``"driver"``).
        bundled: The names this package ships, to ``module:attribute``.
        lookup: Returns the entry points of the group, unloaded; called on
            every use. Defaults to the installed entry points of ``group``.
        bundled_missing: Builds the message of the ``ImportError`` for a
            bundled name whose package is missing; without it the message
            names the entry point's distribution and extra, as for any name.
        unknown_error: Builds the error for an unknown name, from the name,
            the available ones and the bundled spelling of a name that only
            differs from it by case.
        ambiguous_error: Builds the error for a name several packages
            register, from the name and their sorted distribution names.
    """

    def __init__(
        self,
        group: str,
        noun: str,
        bundled: Mapping[str, str],
        unknown_error: UnknownFactory,
        ambiguous_error: ErrorFactory,
        lookup: Optional[Callable[[], Iterable[Any]]] = None,
        bundled_missing: Optional[MissingFactory] = None,
    ) -> None:
        self.group = group
        self.noun = noun
        self._bundled = bundled
        self._unknown_error = unknown_error
        self._ambiguous_error = ambiguous_error
        self._lookup = lookup or (lambda: entry_points(group=group))
        self._bundled_missing = bundled_missing

    def names(self) -> list[str]:
        """
        List the names available, without loading any.

        Returns:
            The bundled names and the names of the installed entry points,
            each once, sorted.
        """
        return sorted({*self._bundled, *(point.name for point in self._lookup())})

    def load(self, name: str) -> Callable[..., Any]:
        """
        Load the callable ``name`` stands for.

        Args:
            name: The exact name, for example ``"asyncpg"``.

        Returns:
            The callable.

        Raises:
            Exception: the registry's ``unknown_error`` if no package registers
                ``name``, with the names available, or if ``name`` differs
                from a bundled name only by case (nothing is loaded then); its
                ``ambiguous_error`` if several installed packages register it,
                with their names.
            ImportError: if the plugin cannot be imported, usually because
                its optional dependency is missing; the message says what to
                install, and the import error is the cause (a bundled
                driver's message has no cause: it is the whole report).
            TypeError: if the entry point does not name a callable.
        """
        entry_point = self._select(name)
        try:
            loaded = entry_point.load()
        except ImportError as error:
            if self._bundled_missing is not None and name in self._bundled:
                # The text is the whole report for a bundled driver: the failed
                # import behind it names a module the user cannot act on.
                raise ImportError(self._bundled_missing(name)) from None
            raise ImportError(self._install_hint(entry_point, error)) from error
        if not callable(loaded):
            raise TypeError(
                f"the {self.noun} {name!r} names {type(loaded).__name__}, "
                "not a callable",
            )
        return loaded

    def _select(self, name: str) -> Any:
        bundled = self._bundled.get(name)
        if bundled is not None:
            return EntryPoint(name, bundled, self.group)
        spelling = self._bundled_spelling(name)
        if spelling is not None:
            # A typo of a bundled name, or a plugin registered under a name
            # that passes for one: refused before any entry point is loaded.
            raise self._unknown_error(name, self.names(), spelling)
        # Filtered by the exact name before anything loads: another entry
        # point of the group is never imported.
        found = [point for point in self._lookup() if point.name == name]
        if not found:
            raise self._unknown_error(name, self.names(), None)
        if len(found) > 1:
            # Otherwise the order of sys.path would choose, and an installed
            # package could replace a plugin without anyone noticing.
            raise self._ambiguous_error(
                name,
                sorted(_distribution_name(point) or "<unknown>" for point in found),
            )
        return found[0]

    def _bundled_spelling(self, name: str) -> Optional[str]:
        folded = name.casefold()
        return next(
            (known for known in self._bundled if known.casefold() == folded), None
        )

    def _install_hint(self, entry_point: Any, error: ImportError) -> str:
        package = _distribution_name(entry_point) or DISTRIBUTION
        # A plugin's optional dependencies go in an extra named after it,
        # unless the entry point names its extras.
        extra = ",".join(getattr(entry_point, "extras", None) or [entry_point.name])
        noun = self.noun[:1].upper() + self.noun[1:]
        return (
            f"{noun} {entry_point.name!r} is not installed ({error}). "
            f"Please install it with `pip install '{package}[{extra}]'`."
        )


def driver_registry(lookup: Optional[Callable[[], Iterable[Any]]] = None) -> Registry:
    """
    Build the registry of drivers.

    Args:
        lookup: Returns the entry points; defaults to the installed ones of
            ``DRIVERS_GROUP``.

    Returns:
        The registry; an unknown name raises ``UnknownDriverError``, a name
        several packages register ``AmbiguousDriverError``.
    """
    return Registry(
        DRIVERS_GROUP,
        "driver",
        BUNDLED[DRIVERS_GROUP],
        UnknownDriverError,
        AmbiguousDriverError,
        lookup,
        _bundled_driver_missing,
    )


def _bundled_driver_missing(name: str) -> str:
    # The text users and the CLI have always seen for a bundled driver; the
    # run of spaces in it is part of what a script that matches it reads.
    return (
        f"{name} is not installed. "
        "               "
        f" Please install it with `pip install taskiq-postgresql[{name}]`."
    )


def _distribution_name(entry_point: Any) -> Optional[str]:
    # An EntryPoint built by hand, rather than read from an installed
    # package, has no distribution.
    distribution = getattr(entry_point, "dist", None)
    return None if distribution is None else distribution.name
