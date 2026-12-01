import json
from typing import Any, Optional, Sequence
from uuid import UUID

from taskiq_postgresql.core.sql import ParamType
from taskiq_postgresql.core.sql.catalog import Column
from taskiq_postgresql.drivers._json import dumps


def encode_value(value: object, type_: ParamType) -> object:
    """
    Return ``value`` as asyncpg and psycopg bind a parameter of ``type_``.

    A ``dict`` bound as ``JSONB`` becomes JSON text and a ``UUID`` bound as
    ``UUID`` becomes its hex text; every other value passes through.

    Args:
        value: the value to bind.
        type_: the type of the parameter it is bound to.

    Returns:
        The value to send with the query.
    """
    if type_ is ParamType.JSONB and isinstance(value, dict):
        return dumps(value)

    if type_ is ParamType.UUID and isinstance(value, UUID):
        return value.hex

    return value


def decode_value(value: object, type_: ParamType) -> object:
    """
    Return a column of ``type_`` as the core reads it.

    ``BYTEA`` becomes ``bytes`` (a driver may hand back a ``memoryview`` or a
    ``bytearray``) and ``JSONB`` text becomes a ``dict``, since asyncpg
    returns it as ``str``; every other value, and ``None``, is native.

    Args:
        value: the column as the driver returned it.
        type_: the type of the result column.

    Returns:
        The decoded value.
    """
    if type_ is ParamType.BYTEA and value is not None:
        buffer: Any = value  # whatever buffer the driver hands back
        return bytes(buffer)

    if type_ is ParamType.JSONB and isinstance(value, str):
        return json.loads(value)

    return value


class DefaultCodec:
    """
    The codec of the drivers that bind and read values as they are.

    asyncpg and psycopg take a ``dict`` as JSON text and a ``UUID`` as its hex
    text, and return a column as ``encode_value`` and ``decode_value`` say.
    """

    def encode(self, value: object, type_: ParamType) -> object:
        """Return ``value`` as the driver binds a parameter of ``type_``."""
        return encode_value(value, type_)

    def decode(self, value: object, type_: ParamType) -> object:
        """Return a column of ``type_`` as the core reads it."""
        return decode_value(value, type_)


def column_bind_type(column: Column) -> Optional[ParamType]:
    """Return the bind type of ``column``, or ``None`` for a type with none."""
    try:
        return column.bind_type
    except ValueError:
        return None


def encode_params(
    columns: Optional[Sequence[Column]],
    values: Optional[Sequence[Any]],
) -> Sequence[Any]:
    """
    Shape bind parameters for the asyncpg and psycopg drivers.

    A dict bound to a ``JSONB`` column becomes JSON text and a ``UUID`` bound
    to a ``UUID`` column becomes its hex text; every other value is passed
    through unchanged.

    Args:
        columns: the columns the values are bound to, in order, or ``None``
            to pass the values through.
        values: the values to bind, or ``None``.

    Returns:
        The values to send with the query.

    Raises:
        ValueError: if ``columns`` and ``values`` differ in length.
    """
    if not values:
        return []

    if not columns:
        return values

    new_values = [*values]

    for index, (column, value) in enumerate(zip(columns, values, strict=True)):
        type_ = column_bind_type(column)
        if type_ is not None:
            new_values[index] = encode_value(value, type_)

    return new_values
