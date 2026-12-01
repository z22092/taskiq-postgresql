"""
Apply a driver's ``encode`` and ``decode`` by the types of a statement.

The core binds only what ``binds`` returns and reads only what ``rows``
returns, so a value reaches the server as a bind parameter shaped for the
driver and never as part of the SQL text.
"""

from collections.abc import Mapping, Sequence

from taskiq_postgresql.core.port.protocol import Codec, Row
from taskiq_postgresql.core.sql import Statement


def binds(port: Codec, statement: Statement, values: Sequence[object]) -> list[object]:
    """
    Encode ``values`` by position with the bind types of ``statement``.

    Args:
        port: the driver, or anything that encodes by type.
        statement: the statement the values are bound to.
        values: the values to bind, in the order of ``statement.params``.

    Returns:
        The values to send with the statement.

    Raises:
        ValueError: ``values`` and ``statement.params`` differ in length; the
            message holds the counts, never a value.
    """
    if len(values) != len(statement.params):
        msg = (
            f"the statement has {len(statement.params)} bind parameters "
            f"but {len(values)} values were given"
        )
        raise ValueError(msg)

    return [
        port.encode(value, type_)
        for value, type_ in zip(values, statement.params, strict=True)
    ]


def rows(
    port: Codec,
    statement: Statement,
    native_rows: Sequence[Mapping[str, object]],
) -> list[Row]:
    """
    Decode each column of ``native_rows`` with the result types of ``statement``.

    Args:
        port: the driver, or anything that decodes by type.
        statement: the statement that produced the rows.
        native_rows: the rows as the driver returned them.

    Returns:
        One dict per row; a key that ``statement.columns`` does not name is
        kept as received.
    """
    types = dict(statement.columns)
    return [
        {
            name: port.decode(value, types[name]) if name in types else value
            for name, value in row.items()
        }
        for row in native_rows
    ]
