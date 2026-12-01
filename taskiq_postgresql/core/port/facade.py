"""
Telling the exact class that owns the port path from a subclass or a swap.

A component's store runs on the port only when its driver is exactly the class
that was decorated, with every data method the decorator saw. A subclass, or a
method replaced on the class or on the instance (a test double, a wrapper),
keeps the path that calls the driver's own methods.
"""

from inspect import getattr_static
from typing import Any, Final, Optional, Protocol, TypeVar, runtime_checkable

from taskiq_postgresql.core.port.handle import HandleBase
from taskiq_postgresql.core.port.protocol import Driver

DATA_METHODS: Final = (
    "insert",
    "insert_or_update",
    "exists",
    "select",
    "delete",
    "delete_by_date",
    "fetch_row",
    "execute",
)
"""The methods of a driver the port path replaces."""

_ORIGINALS: Final = "_port_originals"


@runtime_checkable
class PortFacade(Protocol):
    """What a facade on the port gives the core: its deadlines and its handle."""

    @property
    def query_timeout(self) -> Optional[float]:
        """Seconds a query may take before it is aborted; ``None`` for no deadline."""
        ...

    @property
    def port_lease_timeout(self) -> Optional[float]:
        """Seconds the lend of a connection may wait; ``None`` for no deadline."""
        ...

    @property
    def port_encodes_before_lend(self) -> bool:
        """
        Whether the driver's own ``select`` shapes its values before the lend.

        When it does, the port path encodes a read's values before it lends a
        connection too, so an error they raise is not the one the lend gives.
        """
        ...

    async def port_handle(self) -> tuple[HandleBase[Any, Any], Driver]:
        """Open the handle, if it is not open, and return it with its codec."""
        ...


C = TypeVar("C", bound=type)


def port_facade(cls: C) -> C:
    """
    Mark ``cls`` as a facade over the port, and remember its data methods.

    Args:
        cls: the driver class, which must satisfy ``PortFacade``; subclasses
            are not facades.

    Returns:
        ``cls`` itself.
    """
    # setattr: the bound type has no such attribute for the type checker.
    setattr(cls, "_port_class", cls)  # noqa: B010
    setattr(
        cls,
        _ORIGINALS,
        {
            name: getattr_static(cls, name)
            for name in DATA_METHODS
            if hasattr(cls, name)
        },
    )
    return cls


def port_of(driver: Any) -> Optional[PortFacade]:
    """
    Return ``driver`` if it may be used through the port, else ``None``.

    What makes a class a facade is ``port_facade``, whose argument must satisfy
    ``PortFacade``; the structure is not checked again here.

    Args:
        driver: what a component holds as its driver.

    Returns:
        ``driver`` when its class is exactly the decorated one, no data
        method is set on the instance, and each data method of the class is
        still the one saved when the class was decorated.
    """
    cls = type(driver)
    if cls.__dict__.get("_port_class") is not cls:
        return None
    instance_dict = getattr(driver, "__dict__", {})
    if any(name in instance_dict for name in DATA_METHODS):
        return None
    originals = cls.__dict__.get(_ORIGINALS, {})
    for name, original in originals.items():
        if getattr_static(cls, name) is not original:
            return None
    return driver
