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
