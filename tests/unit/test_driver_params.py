"""
Unit tests for how the psqlpy adapter shapes bind parameters before a query.

asyncpg and psycopg share ``encode_value`` (``test_port_codec.py``); psqlpy's
adapter has its own ``encode_psqlpy_value``. Both are plain functions, so
these tests need no database.
"""

import uuid

import pytest

from taskiq_postgresql.core.sql import ParamType


def test_psqlpy_wraps_json_and_parses_uuid() -> None:
    pytest.importorskip("psqlpy")
    from psqlpy.extra_types import JSONB  # noqa: PLC0415

    from taskiq_postgresql.drivers._psqlpy_port import (  # noqa: PLC0415
        encode_psqlpy_value,
    )

    task_id = uuid.uuid4()

    labels = encode_psqlpy_value('{"a": 1}', ParamType.JSONB)
    parsed = encode_psqlpy_value(str(task_id), ParamType.UUID)

    assert isinstance(labels, JSONB)
    assert parsed == task_id


def test_psqlpy_parses_each_uuid_of_a_uuid_array() -> None:
    pytest.importorskip("psqlpy")
    from taskiq_postgresql.drivers._psqlpy_port import (  # noqa: PLC0415
        encode_psqlpy_value,
    )

    first, second = uuid.uuid4(), uuid.uuid4()

    # A str element would bind as varchar, which a uuid[] refuses.
    encoded = encode_psqlpy_value([str(first), second], ParamType.UUID_ARRAY)

    assert isinstance(encoded, list)
    assert encoded == [first, second]
    assert all(type(item) is uuid.UUID for item in encoded)
    # Integers and text lists pass through as they are.
    assert encode_psqlpy_value([1, 2], ParamType.INT4_ARRAY) == [1, 2]
    assert encode_psqlpy_value(["a"], ParamType.TEXT_ARRAY) == ["a"]
